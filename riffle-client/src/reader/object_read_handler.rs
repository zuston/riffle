//! The worker lists immutable objects. Each holds block data followed by its
//! index, so the client can read just the index and selected byte ranges.

use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use opendal::layers::RetryLayer;
use opendal::Operator;
use riffle_proto::uniffle::{ListRemoteFileSetRequest, RemoteFile, StatusCode};
use riffle_server::store::index_codec::{IndexBlock, IndexCodec, INDEX_BLOCK_SIZE};
use riffle_server::store::object::{create_operator, ObjectUri};

use super::buffer::ReadBatch;
use super::read_handler::{PartitionReadContext, ReadHandler, READ_BATCH_BYTES};
use crate::rpc_client::{call, ensure_attempt_success, request, retry};
use crate::MAX_MESSAGE_BYTES;

pub(super) struct ObjectReadHandler<'a> {
    context: PartitionReadContext<'a>,
    block_ids: HashSet<i64>,
    files: Option<std::vec::IntoIter<RemoteFile>>,
    operator: Option<Operator>,
    current: Option<IndexedObject>,
}

struct IndexedObject {
    key: String,
    blocks: VecDeque<IndexBlock>,
}

impl<'a> ObjectReadHandler<'a> {
    pub fn new(context: PartitionReadContext<'a>, block_ids: HashSet<i64>) -> Self {
        Self {
            context,
            block_ids,
            files: None,
            operator: None,
            current: None,
        }
    }

    async fn list_files(&self) -> Result<Vec<RemoteFile>> {
        let message = ListRemoteFileSetRequest {
            app_id: self.context.shuffle.app_id.clone(),
            shuffle_id: self.context.shuffle.shuffle_id as i32,
            partition_id: self.context.partition as i32,
        };
        retry(&self.context.endpoint, "listRemoteFileSet", || {
            let mut client = self.context.client.clone();
            let message = message.clone();
            async move {
                let response = call(client.list_remote_file_set(request(message))).await?;
                if response.status == StatusCode::InvalidStorage as i32 {
                    // This worker has no object store. HybridReadHandler checks for missing blocks.
                    return Ok(Vec::new());
                }
                ensure_attempt_success("listRemoteFileSet", response.status, &response.ret_msg)?;
                Ok(response.files)
            }
        })
        .await
    }

    fn init_files(
        &mut self,
        mut files: Vec<RemoteFile>,
        create: impl FnOnce(&ObjectUri) -> Result<Operator>,
    ) -> Result<()> {
        let Some((first, rest)) = files.split_first_mut() else {
            self.files = Some(files.into_iter());
            return Ok(());
        };
        let mut uri = first.path.parse::<ObjectUri>()?;
        ensure!(!uri.path.is_empty(), "missing object key");
        // A worker lists objects in one bucket. Keep only their OpenDAL keys.
        let origin = &first.path[..first.path.len() - uri.path.len()];
        for file in rest {
            ensure!(
                file.path.starts_with(origin),
                "object storage scheme or bucket differs from the first file: {}",
                file.path
            );
            file.path.drain(..origin.len());
        }
        // Keep the first key with its file and root the shared operator at the bucket.
        first.path = std::mem::take(&mut uri.path);
        self.operator = Some(create(&uri)?);
        self.files = Some(files.into_iter());
        Ok(())
    }

    async fn read_index(&mut self, file: &RemoteFile) -> Result<VecDeque<IndexBlock>> {
        let key = file.path.as_str();
        ensure!(!key.is_empty() && !key.ends_with('/'), "invalid object key");
        ensure!(
            file.data_length > 0
                && file.index_length > 0
                && file.index_length <= MAX_MESSAGE_BYTES as i64
                && file.index_length % INDEX_BLOCK_SIZE as i64 == 0,
            "invalid object data or index length"
        );
        let end = file
            .data_length
            .checked_add(file.index_length)
            .context("object index range overflow")?;

        let operator = self.operator.as_ref().context("missing object operator")?;
        let mut index = operator
            .read_with(key)
            .range(file.data_length as u64..end as u64)
            .await?
            .to_bytes();
        ensure!(
            index.len() == file.index_length as usize,
            "truncated object index"
        );

        // ObjectStore writes a complete index starting at offset zero for each spill.
        let mut offset = 0;
        let mut blocks = VecDeque::new();
        while !index.is_empty() {
            let entry = IndexCodec::decode(index.split_to(INDEX_BLOCK_SIZE))?;
            ensure!(
                entry.offset == offset
                    && entry.length > 0
                    && i64::from(entry.length) <= file.data_length - offset,
                "invalid object range for block {}",
                entry.block_id
            );
            offset += i64::from(entry.length);
            if self.block_ids.remove(&entry.block_id) {
                self.context.validate_block(
                    entry.block_id,
                    entry.task_attempt_id,
                    entry.length,
                    entry.uncompress_length,
                )?;
                blocks.push_back(entry);
            }
        }
        ensure!(
            offset == file.data_length,
            "object index does not cover data"
        );
        Ok(blocks)
    }
}

impl IndexedObject {
    async fn read(
        &mut self,
        context: &PartitionReadContext<'_>,
        operator: &Operator,
    ) -> Result<Option<ReadBatch>> {
        let Some(first) = self.blocks.front() else {
            return Ok(None);
        };
        // Read a single oversized block intact. Never fetch gaps between selected blocks.
        let start = first.offset;
        let mut end = start + i64::from(first.length);
        let mut count = 1;
        for block in self.blocks.iter().skip(1) {
            let length = i64::from(block.length);
            if block.offset != end || end - start + length > i64::from(READ_BATCH_BYTES) {
                break;
            }
            end += length;
            count += 1;
        }
        let mut data = operator
            .read_with(&self.key)
            .range(start as u64..end as u64)
            .await
            .with_context(|| format!("failed to read {} at {start}..{end}", self.key))?
            .to_bytes();
        ensure!(
            data.len() == (end - start) as usize,
            "truncated object data"
        );
        let mut batch = ReadBatch::new(context.partition, context.compression_codec);
        for block in self.blocks.drain(..count) {
            batch.push(
                block.block_id,
                data.split_to(block.length as usize),
                block.crc,
                block.uncompress_length as usize,
            );
        }
        Ok(Some(batch))
    }
}

#[tonic::async_trait]
impl ReadHandler for ObjectReadHandler<'_> {
    async fn read(&mut self) -> Result<Option<ReadBatch>> {
        loop {
            if let Some(object) = &mut self.current {
                let operator = self.operator.as_ref().context("missing object operator")?;
                if let Some(batch) = object.read(&self.context, operator).await? {
                    return Ok(Some(batch));
                }
                self.current = None;
            }
            if self.block_ids.is_empty() {
                return Ok(None);
            }
            if self.files.is_none() {
                let files = self.list_files().await?;
                self.init_files(files, |uri| {
                    let operator = create_operator(uri, Duration::from_secs(120))?;
                    Ok(operator.layer(RetryLayer::new().with_jitter()))
                })?;
            }
            let Some(file) = self.files.as_mut().unwrap().next() else {
                return Ok(None);
            };
            let blocks = self
                .read_index(&file)
                .await
                .with_context(|| format!("failed to read index of {}", file.path))?;
            self.current = Some(IndexedObject {
                key: file.path,
                blocks,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};
    use opendal::services;
    use riffle_server::util::get_crc;

    use crate::rpc_client::ServerCoonPool;
    use crate::{CompressionCodec, Endpoint, ShuffleAssignment, ShuffleHandle};

    const SCHEME: &str = if cfg!(feature = "s3") { "s3" } else { "gs" };

    fn shuffle() -> ShuffleHandle {
        ShuffleHandle {
            app_id: "app".into(),
            shuffle_id: 1,
            partition_count: 1,
            assignment: ShuffleAssignment::new(1, Default::default()),
            configs: Default::default(),
        }
    }

    fn reader<'a>(
        shuffle: &'a ShuffleHandle,
        operator: Operator,
        files: Vec<RemoteFile>,
        ids: &[i64],
    ) -> Result<ObjectReadHandler<'a>> {
        let endpoint: Endpoint = "127.0.0.1:1".parse()?;
        let context = PartitionReadContext {
            shuffle,
            partition: 0,
            client: ServerCoonPool::new().get_or_create_client(endpoint.clone().into())?,
            endpoint,
            compression_codec: CompressionCodec::Lz4,
        };
        let mut handler = ObjectReadHandler::new(context, ids.iter().copied().collect());
        handler.init_files(files, |uri| {
            assert_eq!(uri.bucket, "test-bucket");
            assert!(uri.path.is_empty());
            Ok(operator)
        })?;
        Ok(handler)
    }

    fn object(key: &str, ids: &[u8]) -> Result<(RemoteFile, BytesMut)> {
        let mut data = BytesMut::new();
        let mut index = BytesMut::new();
        for &id in ids {
            let block = Bytes::from(lz4_flex::block::compress(&[0, 0, 0, 1, id]));
            IndexCodec::encode(
                &IndexBlock {
                    offset: data.len() as i64,
                    length: block.len() as i32,
                    uncompress_length: 5,
                    crc: get_crc(&block),
                    block_id: id.into(),
                    task_attempt_id: id.into(),
                },
                &mut index,
            )?;
            data.extend_from_slice(&block);
        }
        let file = RemoteFile {
            path: format!("{SCHEME}://test-bucket/{key}"),
            data_length: data.len() as i64,
            index_length: index.len() as i64,
        };
        data.extend_from_slice(&index);
        Ok((file, data))
    }

    #[tokio::test]
    async fn reads_selected_ranges_across_spills_once() -> Result<()> {
        let shuffle = shuffle();
        let operator = Operator::new(services::Memory::default())?.finish();
        let mut files = Vec::new();
        for (n, ids) in [&[9][..], &[1, 2, 9, 3], &[3, 4, 9, 5]]
            .into_iter()
            .enumerate()
        {
            let key = format!("prefix/app #1?/1/0-0/worker_{n}.rfl");
            let (file, data) = object(&key, ids)?;
            operator.write(&key, data.freeze()).await?;
            files.push(file);
        }
        // Reading must stop as soon as the last requested block has been returned.
        files.push(RemoteFile {
            path: format!("{SCHEME}://test-bucket/unused.rfl"),
            ..Default::default()
        });
        let mut reader = reader(&shuffle, operator, files, &[1, 2, 3, 4, 5])?;
        for ids in [&[1, 2][..], &[3], &[4], &[5]] {
            let mut batch = reader.read().await?.context("missing batch")?;
            assert_eq!(batch.block_ids().collect::<Vec<_>>(), ids);
            for &id in ids {
                let record = batch.next_record().await?.context("missing record")?;
                assert_eq!(record.data.as_ref(), &[id as u8]);
            }
            assert!(batch.next_record().await?.is_none());
        }
        assert!(reader.read().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn validates_object_locations_when_listing_files() -> Result<()> {
        let shuffle = shuffle();
        let operator = Operator::new(services::Memory::default())?.finish();
        let mut empty = reader(&shuffle, operator.clone(), vec![], &[1])?;
        assert!(empty.operator.is_none());
        assert!(empty.read().await?.is_none());

        let (file, _) = object("a.rfl", &[1])?;
        for (path, message) in [
            ("unsupported://test-bucket/a.rfl", "unsupported"),
            ("gs://test-bucket", "missing object key"),
            ("s3://test-bucket/", "missing object key"),
        ] {
            let invalid = RemoteFile {
                path: path.into(),
                ..file.clone()
            };
            let err = reader(&shuffle, operator.clone(), vec![invalid], &[1])
                .err()
                .context("accepted invalid object URI")?;
            assert!(err.to_string().contains(message));
        }

        let other_scheme = if SCHEME == "s3" { "gs" } else { "s3" };
        for path in [
            format!("{other_scheme}://test-bucket/a.rfl"),
            format!("{SCHEME}://test-bucket-other/a.rfl"),
        ] {
            let other = RemoteFile {
                path,
                ..file.clone()
            };
            let err = reader(&shuffle, operator.clone(), vec![file.clone(), other], &[1])
                .err()
                .context("accepted a different object store")?;
            assert!(err.to_string().contains("scheme or bucket"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejects_invalid_object_metadata_and_corrupt_data() -> Result<()> {
        let shuffle = shuffle();
        let operator = Operator::new(services::Memory::default())?.finish();
        let (file, mut data) = object("a.rfl", &[1])?;
        let mut invalid = file.clone();
        invalid.index_length -= 1;
        let err = reader(&shuffle, operator.clone(), vec![invalid], &[1])?
            .read()
            .await
            .err()
            .context("accepted partial index")?;
        assert!(format!("{err:#}").contains("invalid object data or index length"));
        let mut invalid = file.clone();
        invalid.data_length = i64::MAX;
        let err = reader(&shuffle, operator.clone(), vec![invalid], &[1])?
            .read()
            .await
            .err()
            .context("accepted overflow")?;
        assert!(format!("{err:#}").contains("object index range overflow"));

        let mut bad_index = data.clone();
        let start = file.data_length as usize;
        bad_index[start..start + 8].copy_from_slice(&1_i64.to_be_bytes());
        operator.write("a.rfl", bad_index.freeze()).await?;
        let err = reader(&shuffle, operator.clone(), vec![file.clone()], &[1])?
            .read()
            .await
            .err()
            .context("accepted bad offset")?;
        assert!(format!("{err:#}").contains("invalid object range"));

        data[0] ^= 1;
        operator.write("a.rfl", data.freeze()).await?;
        let mut handler = reader(&shuffle, operator, vec![file], &[1])?;
        let mut batch = handler.read().await?.context("missing batch")?;
        let err = batch
            .next_record()
            .await
            .err()
            .context("accepted bad CRC")?;
        assert!(format!("{err:#}").contains("block CRC mismatch"));
        Ok(())
    }
}

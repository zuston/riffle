//! The worker lists immutable objects. Each holds block data followed by its
//! index, so the client can read just the index and selected byte ranges.

use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use opendal::layers::RetryLayer;
use opendal::Operator;
use riffle_proto::uniffle::{
    ListRemoteFileSetRequest, ListRemoteFileSetResponse, RemoteFile, StatusCode,
};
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

    async fn list_files(&self) -> Result<ListRemoteFileSetResponse> {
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
                    return Ok(ListRemoteFileSetResponse::default());
                }
                ensure_attempt_success("listRemoteFileSet", response.status, &response.ret_msg)?;
                Ok(response)
            }
        })
        .await
    }

    fn init(
        &mut self,
        listing: ListRemoteFileSetResponse,
        create: impl FnOnce(&ObjectUri) -> Result<Operator>,
    ) -> Result<()> {
        if !listing.files.is_empty() {
            ensure!(
                !listing.root.is_empty(),
                "missing object storage root in listRemoteFileSet"
            );
            let uri = listing.root.parse::<ObjectUri>()?;
            self.operator = Some(create(&uri)?);
        }
        self.files = Some(listing.files.into_iter());
        Ok(())
    }

    async fn read_index(&mut self, file: &RemoteFile) -> Result<VecDeque<IndexBlock>> {
        let key = file.path.as_str();
        ensure!(
            !key.is_empty()
                && !key.starts_with('/')
                && !key.ends_with('/')
                && !key.contains("://")
                && !key.split('/').any(|part| matches!(part, "." | "..")),
            "expected a relative object key"
        );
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
                let listing = self.list_files().await?;
                self.init(listing, |uri| {
                    // todo: dedicated timeout option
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
    use bytes::{BufMut, Bytes, BytesMut};
    use opendal::services::Memory;
    use riffle_server::util::get_crc;

    use crate::rpc_client::ServerCoonPool;
    use crate::{CompressionCodec, Endpoint, ShuffleAssignment, ShuffleHandle};

    #[tokio::test]
    async fn write_read_test() -> Result<()> {
        let shuffle = ShuffleHandle {
            app_id: "application_xxx".into(),
            shuffle_id: 1,
            partition_count: 1,
            assignment: ShuffleAssignment::new(1, Default::default()),
            configs: Default::default(),
        };

        let payload = b"hello";
        let mut record = BytesMut::new();
        record.put_u32(payload.len() as u32);
        record.extend_from_slice(payload);
        let block = Bytes::from(lz4_flex::block::compress(&record));
        let index = IndexBlock {
            offset: 0,
            length: block.len() as i32,
            uncompress_length: record.len() as i32,
            crc: get_crc(&block),
            block_id: 1,
            task_attempt_id: 1,
        };
        let mut object = BytesMut::from(block.as_ref());
        IndexCodec::encode(&index, &mut object)?;

        let file = RemoteFile {
            path: format!("{}/{}/0-0/worker_0.rfl", shuffle.app_id, shuffle.shuffle_id),
            data_length: block.len() as i64,
            index_length: INDEX_BLOCK_SIZE as i64,
        };
        let operator = Operator::new(Memory::default().root("shuffle"))?.finish();
        operator.write(&file.path, object.freeze()).await?;

        let endpoint: Endpoint = "127.0.0.1:1".parse()?;
        let context = PartitionReadContext {
            shuffle: &shuffle,
            partition: 0,
            client: ServerCoonPool::new().get_or_create_client(endpoint.clone().into())?,
            endpoint,
            compression_codec: CompressionCodec::Lz4,
        };
        let mut reader = ObjectReadHandler::new(context, HashSet::from([index.block_id]));
        let listing = ListRemoteFileSetResponse {
            root: "s3://test-bucket/shuffle".into(),
            files: vec![file],
            ..Default::default()
        };
        reader.init(listing, |_| Ok(operator))?;

        let mut batch = reader.read().await?.context("missing batch")?;
        let record = batch.next_record().await?.context("missing record")?;
        assert_eq!(record.data.as_ref(), payload);
        assert!(batch.next_record().await?.is_none());
        assert!(reader.read().await?.is_none());
        Ok(())
    }
}

use std::collections::HashSet;

use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use riffle_proto::uniffle::{
    GetLocalShuffleDataRequest, GetLocalShuffleIndexRequest, GetLocalShuffleIndexResponse,
};
use riffle_server::store::index_codec::{IndexBlock, IndexCodec, INDEX_BLOCK_SIZE};
use riffle_server::util::now_timestamp_as_millis;

use super::buffer::ReadBatch;
use super::read_handler::{PartitionReadContext, ReadHandler, READ_BATCH_BYTES};
use crate::rpc_client::{call, ensure_attempt_success, request, retry};

type StorageId = i32;
struct FileIndex(StorageId, IndexBlock);

pub(super) struct LocalfileReadHandler<'a> {
    context: PartitionReadContext<'a>,
    expected_block_ids: HashSet<i64>,
    file_indexes: Vec<FileIndex>,
    index_read_pointer: usize,
}

impl<'a> LocalfileReadHandler<'a> {
    pub fn new(context: PartitionReadContext<'a>, block_ids: HashSet<i64>) -> Self {
        Self {
            context,
            expected_block_ids: block_ids,
            file_indexes: Default::default(),
            index_read_pointer: 0,
        }
    }

    async fn read_index(&mut self) -> Result<Vec<FileIndex>> {
        let message = GetLocalShuffleIndexRequest {
            app_id: self.context.shuffle.app_id.clone(),
            shuffle_id: self.context.shuffle.shuffle_id as i32,
            partition_id: self.context.partition as i32,
            partition_num_per_range: 1,
            partition_num: self.context.shuffle.partition_count as i32,
        };
        let response = retry(&self.context.endpoint, "getLocalShuffleIndex", || {
            let mut client = self.context.client.clone();
            let message = message.clone();
            async move {
                let response = call(client.get_local_shuffle_index(request(message))).await?;
                ensure_attempt_success("getLocalShuffleIndex", response.status, &response.ret_msg)?;
                Ok(response)
            }
        })
        .await?;
        Self::to_indexes(response, &self.expected_block_ids)
    }

    async fn read_range(&self, storage_id: StorageId, offset: i64, length: i32) -> Result<Bytes> {
        let message = GetLocalShuffleDataRequest {
            app_id: self.context.shuffle.app_id.clone(),
            shuffle_id: self.context.shuffle.shuffle_id as i32,
            partition_id: self.context.partition as i32,
            partition_num_per_range: 1,
            partition_num: self.context.shuffle.partition_count as i32,
            offset,
            length,
            timestamp: 0,
            storage_id,
        };
        let response = retry(&self.context.endpoint, "getLocalShuffleData", || {
            let mut client = self.context.client.clone();
            let mut message = message.clone();
            message.timestamp = now_timestamp_as_millis() as i64;
            async move {
                let response = call(client.get_local_shuffle_data(request(message))).await?;
                ensure_attempt_success("getLocalShuffleData", response.status, &response.ret_msg)?;
                Ok(response)
            }
        })
        .await?;
        ensure!(
            response.data.len() == length as usize,
            "truncated localfile range"
        );
        Ok(response.data)
    }

    // todo: add index data validation
    fn to_indexes(
        mut index: GetLocalShuffleIndexResponse,
        expected_block_ids: &HashSet<i64>,
    ) -> Result<Vec<FileIndex>> {
        let mut file_indexes = Vec::new();
        let mut storage_ids = index.storage_ids.into_iter();
        let mut storage_id = -1;
        while index.index_data.len() >= INDEX_BLOCK_SIZE {
            let block = IndexCodec::decode(index.index_data.split_to(INDEX_BLOCK_SIZE))?;
            // to next file
            if block.offset == 0 {
                storage_id = storage_ids.next().context("missing localfile storage ID")?;
            }
            if expected_block_ids.contains(&block.block_id) {
                file_indexes.push(FileIndex(storage_id, block));
            }
        }
        Ok(file_indexes)
    }
}

fn next_range(indexes: &[FileIndex]) -> Option<(StorageId, i64, i32, usize)> {
    let (FileIndex(storage_id, first), rest) = indexes.split_first()?;

    // Always read the first block in full, even if it exceeds the batch limit.
    let mut length = first.length;
    let mut block_count = 1;
    for FileIndex(id, block) in rest {
        let expected_offset = first.offset.checked_add(i64::from(length));
        if id != storage_id || expected_offset != Some(block.offset) {
            break;
        }

        length = match length.checked_add(block.length) {
            Some(total) if total <= READ_BATCH_BYTES => total,
            _ => break,
        };
        block_count += 1;
    }

    Some((*storage_id, first.offset, length, block_count))
}

#[tonic::async_trait]
impl ReadHandler for LocalfileReadHandler<'_> {
    async fn read(&mut self) -> Result<Option<ReadBatch>> {
        if !self.expected_block_ids.is_empty() {
            self.file_indexes = self.read_index().await?;
            // The local index is a single snapshot, even if no blocks matched.
            self.expected_block_ids.clear();
        }
        let remaining = &self.file_indexes[self.index_read_pointer..];
        let Some((storage_id, offset, length, count)) = next_range(remaining) else {
            return Ok(None);
        };
        let indexes = &remaining[..count];
        for FileIndex(_, entry) in indexes {
            self.context.validate_block(
                entry.block_id,
                entry.task_attempt_id,
                entry.length,
                entry.uncompress_length,
            )?;
        }
        let mut data = self.read_range(storage_id, offset, length).await?;
        let mut batch = ReadBatch::new(self.context.partition, self.context.compression_codec);
        for FileIndex(_, entry) in indexes {
            batch.push(
                entry.block_id,
                data.split_to(entry.length as usize),
                entry.crc,
                entry.uncompress_length as usize,
            );
        }
        self.index_read_pointer += count;
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn localfile_index_to_read_ranges() -> Result<()> {
        let limit = READ_BATCH_BYTES;
        let mut index_data = BytesMut::new();
        let mut data_file_len = 0;
        // (block_id, offset, length). Each zero offset starts a new file.
        for (block_id, offset, length) in [
            (1, 0, 4),
            (2, 0, 4), // Filtered out, but still starts file 20.
            (3, 4, 2),
            (4, 6, 2), // Filtering this block leaves a gap.
            (5, 8, 3),
            (6, 0, 4),
            (7, 4, limit - 4),
            (8, i64::from(limit), 1),
            (9, 0, limit + 1),
        ] {
            let block = IndexBlock {
                block_id,
                offset,
                length,
                uncompress_length: length,
                crc: 0,
                task_attempt_id: block_id,
            };
            IndexCodec::encode(&block, &mut index_data)?;
            data_file_len += i64::from(length);
        }

        let response = GetLocalShuffleIndexResponse {
            index_data: index_data.freeze(),
            storage_ids: vec![10, 20, 30, 40],
            data_file_len,
            ..Default::default()
        };
        let expected_ids = [1, 3, 5, 6, 7, 8, 9];
        let indexes = LocalfileReadHandler::to_indexes(response, &HashSet::from(expected_ids))?;
        let block_ids: Vec<_> = indexes
            .iter()
            .map(|FileIndex(_, block)| block.block_id)
            .collect();
        assert_eq!(block_ids, expected_ids);

        let mut remaining = indexes.as_slice();
        for (storage_id, offset, length, count) in [
            (10, 0, 4, 1),
            (20, 4, 2, 1),
            (20, 8, 3, 1),
            (30, 0, limit, 2),
            (30, i64::from(limit), 1, 1),
            (40, 0, limit + 1, 1),
        ] {
            assert_eq!(
                next_range(remaining),
                Some((storage_id, offset, length, count))
            );
            remaining = &remaining[count..];
        }
        assert_eq!(next_range(remaining), None);
        Ok(())
    }
}

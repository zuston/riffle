use std::collections::{HashSet, VecDeque};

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

struct ReadRange {
    storage_id: StorageId,
    offset: i64,
    length: i32,
    blocks: Vec<IndexBlock>,
}

impl ReadRange {
    fn new(storage_id: StorageId, block: IndexBlock) -> Self {
        Self {
            storage_id,
            offset: block.offset,
            length: block.length,
            blocks: vec![block],
        }
    }

    fn can_merge(&self, storage_id: StorageId, block: &IndexBlock) -> bool {
        // The batch limit only applies when adding to an existing range.
        self.storage_id == storage_id
            && self.offset + i64::from(self.length) == block.offset
            && block.length <= READ_BATCH_BYTES - self.length
    }

    fn append(&mut self, block: IndexBlock) {
        self.length += block.length;
        self.blocks.push(block);
    }

    fn build_batch(
        &self,
        context: &PartitionReadContext<'_>,
        mut data: Bytes,
    ) -> Result<ReadBatch> {
        ensure!(
            data.len() == self.length as usize,
            "truncated localfile range"
        );
        let mut batch = ReadBatch::new(context.partition, context.compression_codec);
        for block in &self.blocks {
            batch.push(
                block.block_id,
                data.split_to(block.length as usize),
                block.crc,
                block.uncompress_length as usize,
            );
        }
        Ok(batch)
    }
}

pub(super) struct LocalFileReadHandler<'a> {
    context: PartitionReadContext<'a>,
    expected_block_ids: HashSet<i64>,
    ranges: Option<VecDeque<ReadRange>>,
}

impl<'a> LocalFileReadHandler<'a> {
    pub fn new(context: PartitionReadContext<'a>, block_ids: HashSet<i64>) -> Self {
        Self {
            context,
            ranges: block_ids.is_empty().then(VecDeque::new),
            expected_block_ids: block_ids,
        }
    }

    async fn read_index(&self) -> Result<GetLocalShuffleIndexResponse> {
        let message = GetLocalShuffleIndexRequest {
            app_id: self.context.shuffle.app_id.clone(),
            shuffle_id: self.context.shuffle.shuffle_id as i32,
            partition_id: self.context.partition as i32,
            partition_num_per_range: 1,
            partition_num: self.context.shuffle.partition_count as i32,
        };
        retry(&self.context.endpoint, "getLocalShuffleIndex", || {
            let mut client = self.context.client.clone();
            let message = message.clone();
            async move {
                let response = call(client.get_local_shuffle_index(request(message))).await?;
                ensure_attempt_success("getLocalShuffleIndex", response.status, &response.ret_msg)?;
                Ok(response)
            }
        })
        .await
    }

    fn build_read_ranges(
        mut index: GetLocalShuffleIndexResponse,
        expected_block_ids: &HashSet<i64>,
    ) -> Result<VecDeque<ReadRange>> {
        ensure!(
            index.index_data.len().is_multiple_of(INDEX_BLOCK_SIZE),
            "incomplete localfile index entry"
        );
        let mut ranges = VecDeque::<ReadRange>::new();
        let mut storage_ids = index.storage_ids.into_iter();
        let mut storage_id = None;
        let mut next_offset = 0;
        let mut remaining = index.data_file_len;
        while !index.index_data.is_empty() {
            let block = IndexCodec::decode(index.index_data.split_to(INDEX_BLOCK_SIZE))?;
            // Even a filtered-out block at offset zero starts a new file.
            if block.offset == 0 {
                storage_id = storage_ids.next();
                next_offset = 0;
            }
            let id = storage_id.context("missing localfile storage ID")?;
            let length = i64::from(block.length);
            ensure!(
                block.offset == next_offset && length > 0 && length <= remaining,
                "invalid localfile index for block {} in file {id}",
                block.block_id
            );
            next_offset += length;
            remaining -= length;

            if !expected_block_ids.contains(&block.block_id) {
                continue;
            }
            match ranges.back_mut() {
                Some(range) if range.can_merge(id, &block) => range.append(block),
                _ => ranges.push_back(ReadRange::new(id, block)),
            }
        }
        ensure!(storage_ids.next().is_none(), "unused localfile storage ID");
        ensure!(remaining == 0, "localfile index does not cover data");
        Ok(ranges)
    }

    async fn read_range(context: &PartitionReadContext<'_>, range: &ReadRange) -> Result<Bytes> {
        for block in &range.blocks {
            context.validate_block(
                block.block_id,
                block.task_attempt_id,
                block.length,
                block.uncompress_length,
            )?;
        }
        let message = GetLocalShuffleDataRequest {
            app_id: context.shuffle.app_id.clone(),
            shuffle_id: context.shuffle.shuffle_id as i32,
            partition_id: context.partition as i32,
            partition_num_per_range: 1,
            partition_num: context.shuffle.partition_count as i32,
            offset: range.offset,
            length: range.length,
            timestamp: 0,
            storage_id: range.storage_id,
        };
        retry(&context.endpoint, "getLocalShuffleData", || {
            let mut client = context.client.clone();
            let mut message = message.clone();
            message.timestamp = now_timestamp_as_millis() as i64;
            async move {
                let response = call(client.get_local_shuffle_data(request(message))).await?;
                ensure_attempt_success("getLocalShuffleData", response.status, &response.ret_msg)?;
                Ok(response.data)
            }
        })
        .await
    }
}

#[tonic::async_trait]
impl ReadHandler for LocalFileReadHandler<'_> {
    async fn read(&mut self) -> Result<Option<ReadBatch>> {
        let ranges = match &mut self.ranges {
            Some(ranges) => ranges,
            None => {
                // read index
                let index = self.read_index().await?;
                let ranges = Self::build_read_ranges(index, &self.expected_block_ids)?;
                self.ranges.insert(ranges)
            }
        };

        let Some(range) = ranges.front() else {
            return Ok(None);
        };
        let data = Self::read_range(&self.context, range).await?;
        let batch = range.build_batch(&self.context, data)?;
        ranges.pop_front();
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn localfile_index_to_read_ranges() -> Result<()> {
        // Each file starts at offset 0. Blocks marked * are filtered out.
        //
        // File 10  [ Block 1 ]
        // File 20  [ Block 2* ][ Block 3 ][ Block 4* ][ Block 5 ]
        // File 30  [ Block 6 ][       Block 7       ][ Block 8 ]
        //          |<----------- 14 MiB ----------->|
        // File 40  [            Block 9             ]
        //          |<--------- 14 MiB + 1 B ------->|
        let limit = READ_BATCH_BYTES;
        let mut index_data = BytesMut::new();
        let mut data_file_len = 0;
        // (block_id, offset, length)
        for (block_id, offset, length) in [
            (1, 0, 4),
            (2, 0, 4), // Filtered out, but still starts file 20.
            (3, 4, 4), // Adjacent to block 1 by offset only.
            (4, 8, 4), // Filtering this block leaves a gap.
            (5, 12, 4),
            (6, 0, 4),
            (7, 4, limit - 4),
            (8, i64::from(limit), 4),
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
        let expected = HashSet::from([1, 3, 5, 6, 7, 8, 9]);
        let ranges = LocalFileReadHandler::build_read_ranges(response, &expected)?;
        let actual: Vec<_> = ranges
            .iter()
            .map(|range| {
                let ids: Vec<_> = range.blocks.iter().map(|block| block.block_id).collect();
                (range.storage_id, range.offset, range.length, ids)
            })
            .collect();
        assert_eq!(
            actual,
            [
                (10, 0, 4, vec![1]),
                (20, 4, 4, vec![3]),
                (20, 12, 4, vec![5]),
                (30, 0, limit, vec![6, 7]),
                (30, i64::from(limit), 4, vec![8]),
                (40, 0, limit + 1, vec![9]),
            ]
        );
        Ok(())
    }
}

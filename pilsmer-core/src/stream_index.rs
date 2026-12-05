use std::sync::Arc;

use smallvec::SmallVec;

use crate::codec::varint_len;
use crate::error::{PiLsmError, Result};
use crate::plan::{StreamFingerprint, StreamId};
use crate::stream::ByteStream;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexedChunk {
    pub offset: u64,
    pub len: u16,
    pub encoded_cost: u16,
    pub read_cost_hint: u16,
}

#[derive(Clone, Debug)]
pub struct StreamIndexOptions {
    pub max_prefix_len: u64,
    pub max_k: usize,
    /// Combined budget for the prefix, retained tables, and construction buffers.
    pub max_index_memory_bytes: u64,
    pub max_offsets_per_kgram: u16,
}

impl Default for StreamIndexOptions {
    fn default() -> Self {
        Self {
            max_prefix_len: 16 * 1024 * 1024,
            max_k: 3,
            max_index_memory_bytes: 256 * 1024 * 1024,
            max_offsets_per_kgram: 4,
        }
    }
}

#[derive(Clone, Debug)]
pub struct StreamIndex {
    stream_id: StreamId,
    stream_fingerprint: StreamFingerprint,
    prefix_len: u64,
    max_k: usize,
    memory_budget_bytes: u64,
    by_len: Vec<PackedKGramTable>,
}

#[derive(Clone, Debug)]
struct PackedKGramTable {
    k: u8,
    entries: Vec<PackedKGramEntry>,
    offsets: Vec<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PackedKGramEntry {
    packed_key: u64,
    offsets_start: u32,
    offsets_len: u16,
}

impl StreamIndex {
    pub async fn build(stream: Arc<dyn ByteStream>, options: StreamIndexOptions) -> Result<Self> {
        if options.max_prefix_len > options.max_index_memory_bytes {
            return Err(PiLsmError::IndexLimitExceeded("index memory budget"));
        }
        let prefix_len = usize::try_from(options.max_prefix_len)
            .map_err(|_| PiLsmError::IndexLimitExceeded("prefix_len"))?;
        let prefix = stream.read_at(0, prefix_len).await?;
        Self::from_prefix(stream.id(), stream.fingerprint(), &prefix, options)
    }

    pub fn from_prefix(
        stream_id: StreamId,
        stream_fingerprint: StreamFingerprint,
        prefix: &[u8],
        options: StreamIndexOptions,
    ) -> Result<Self> {
        if options.max_k == 0 || options.max_k > 8 {
            return Err(PiLsmError::IndexLimitExceeded("max_k"));
        }
        if options.max_offsets_per_kgram == 0 {
            return Err(PiLsmError::IndexLimitExceeded("max_offsets_per_kgram"));
        }

        let prefix_len = u64::try_from(prefix.len())
            .map_err(|_| PiLsmError::IndexLimitExceeded("prefix_len"))?;
        let mut remaining_bytes = options
            .max_index_memory_bytes
            .checked_sub(prefix_len)
            .and_then(|remaining| {
                remaining
                    .checked_sub((options.max_k * std::mem::size_of::<PackedKGramTable>()) as u64)
            })
            .ok_or(PiLsmError::IndexLimitExceeded("index memory budget"))?;
        let mut by_len = Vec::with_capacity(options.max_k);

        for k in 1..=options.max_k {
            if prefix.len() < k {
                break;
            }
            let Some(table) =
                PackedKGramTable::build(prefix, k, options.max_offsets_per_kgram, remaining_bytes)?
            else {
                if by_len.is_empty() {
                    return Err(PiLsmError::IndexLimitExceeded("index memory budget"));
                }
                break;
            };
            remaining_bytes -= table.estimated_bytes();
            by_len.push(table);
        }

        let max_k = by_len.len();
        Ok(Self {
            stream_id,
            stream_fingerprint,
            prefix_len,
            max_k,
            memory_budget_bytes: options.max_index_memory_bytes,
            by_len,
        })
    }

    pub fn stream_id(&self) -> &StreamId {
        &self.stream_id
    }

    pub fn stream_fingerprint(&self) -> StreamFingerprint {
        self.stream_fingerprint
    }

    pub fn prefix_len(&self) -> u64 {
        self.prefix_len
    }

    pub fn max_k(&self) -> usize {
        self.max_k
    }

    pub fn memory_budget_bytes(&self) -> u64 {
        self.memory_budget_bytes
    }

    pub fn find_candidates(&self, needle: &[u8]) -> SmallVec<[IndexedChunk; 4]> {
        if needle.is_empty() || needle.len() > self.max_k || needle.len() > self.by_len.len() {
            return SmallVec::new();
        }

        self.by_len[needle.len() - 1].find_candidates(needle)
    }
}

impl PackedKGramTable {
    fn build(
        prefix: &[u8],
        k: usize,
        max_offsets_per_kgram: u16,
        budget: u64,
    ) -> Result<Option<Self>> {
        let window_count = prefix.len() - k + 1;
        let scratch_bytes = window_count as u128 * std::mem::size_of::<u64>() as u128;
        if scratch_bytes > budget as u128 {
            return Ok(None);
        }
        let offset_bits = (window_count - 1)
            .checked_ilog2()
            .map_or(0, |bits| bits + 1);
        let packed = k as u32 * 8 + offset_bits <= u64::BITS;
        let mut windows = Vec::with_capacity(window_count);
        let gram = |offset: u64| &prefix[offset as usize..offset as usize + k];
        if packed {
            // Sorting these integers orders each gram by key and then by offset.
            let mask = u64::MAX >> (u64::BITS - k as u32 * 8);
            let mut key = 0_u64;
            for (index, &byte) in prefix.iter().enumerate() {
                key = ((key << 8) | u64::from(byte)) & mask;
                if index >= k - 1 {
                    windows.push((key << offset_bits) | (index + 1 - k) as u64);
                }
            }
            windows.sort_unstable();
        } else {
            windows.extend(0..window_count as u64);
            windows.sort_unstable_by(|&a, &b| gram(a).cmp(gram(b)).then_with(|| a.cmp(&b)));
        }
        let key_at = |window: u64| {
            if packed {
                window >> offset_bits
            } else {
                pack_kgram(gram(window)).expect("gram width was validated")
            }
        };
        let offset_mask = if packed {
            (1_u64 << offset_bits) - 1
        } else {
            u64::MAX
        };
        let groups = windows.chunk_by(|&a, &b| key_at(a) == key_at(b));
        let limit = usize::from(max_offsets_per_kgram);
        let mut entry_count = 0;
        let mut offset_count = 0;
        for group in groups.clone() {
            entry_count += 1;
            offset_count += group.len().min(limit);
        }
        let table_bytes = entry_count as u128 * std::mem::size_of::<PackedKGramEntry>() as u128
            + offset_count as u128 * std::mem::size_of::<u64>() as u128;
        if scratch_bytes + table_bytes > budget as u128 {
            return Ok(None);
        }
        let mut entries = Vec::with_capacity(entry_count);
        let mut offsets = Vec::with_capacity(offset_count);
        for group in groups {
            let offsets_start = offsets.len();
            let retained = group.len().min(limit);
            offsets.extend(group[..retained].iter().map(|&window| window & offset_mask));
            entries.push(PackedKGramEntry {
                packed_key: key_at(group[0]),
                offsets_start: u32::try_from(offsets_start)
                    .map_err(|_| PiLsmError::IndexLimitExceeded("offset table"))?,
                offsets_len: retained as u16,
            });
        }

        Ok(Some(Self {
            k: u8::try_from(k).map_err(|_| PiLsmError::IndexLimitExceeded("k"))?,
            entries,
            offsets,
        }))
    }

    fn estimated_bytes(&self) -> u64 {
        ((self.entries.len() * std::mem::size_of::<PackedKGramEntry>())
            + (self.offsets.len() * std::mem::size_of::<u64>())) as u64
    }

    fn find_candidates(&self, needle: &[u8]) -> SmallVec<[IndexedChunk; 4]> {
        let Ok(key) = pack_kgram(needle) else {
            return SmallVec::new();
        };

        let Ok(ix) = self
            .entries
            .binary_search_by_key(&key, |entry| entry.packed_key)
        else {
            return SmallVec::new();
        };

        let entry = self.entries[ix];
        let mut out = SmallVec::new();
        let start = entry.offsets_start as usize;
        let end = start + entry.offsets_len as usize;
        for offset in &self.offsets[start..end] {
            out.push(IndexedChunk {
                offset: *offset,
                len: u16::from(self.k),
                encoded_cost: located_chunk_encoded_cost(*offset, u64::from(self.k)),
                read_cost_hint: u16::from(self.k),
            });
        }
        out
    }
}

fn pack_kgram(bytes: &[u8]) -> Result<u64> {
    if bytes.is_empty() || bytes.len() > 8 {
        return Err(PiLsmError::IndexLimitExceeded("k"));
    }

    let mut key = 0_u64;
    for byte in bytes {
        key = (key << 8) | u64::from(*byte);
    }
    Ok(key)
}

fn located_chunk_encoded_cost(offset: u64, len: u64) -> u16 {
    // chunk kind + stream_ix + offset + len + identity transform
    1 + 1 + varint_len(offset) + varint_len(len) + 1
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::stream::PrefixByteStream;

    fn stream_for(bytes: &'static [u8]) -> Arc<dyn ByteStream> {
        Arc::new(PrefixByteStream::new(
            StreamId::PiHexFractionPrefixV1 {
                digest: [7_u8; 32],
                bytes: bytes.len() as u64,
            },
            Bytes::from_static(bytes),
        ))
    }

    #[tokio::test]
    async fn packed_index_returns_multiple_candidates() {
        let stream = stream_for(b"abcxxabc");
        let index = StreamIndex::build(
            stream,
            StreamIndexOptions {
                max_prefix_len: 8,
                max_k: 3,
                max_index_memory_bytes: 1024,
                max_offsets_per_kgram: 4,
            },
        )
        .await
        .unwrap();

        let candidates = index.find_candidates(b"abc");
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].offset, 0);
        assert_eq!(candidates[1].offset, 5);
    }

    #[tokio::test]
    async fn index_caps_max_k_to_memory_budget() {
        let stream = stream_for(b"abcd");
        let index = StreamIndex::build(
            stream,
            StreamIndexOptions {
                max_prefix_len: 4,
                max_k: 3,
                max_index_memory_bytes: (3 * std::mem::size_of::<PackedKGramTable>()) as u64 + 140,
                max_offsets_per_kgram: 4,
            },
        )
        .await
        .unwrap();

        assert_eq!(index.max_k(), 1);
        assert!(!index.find_candidates(b"a").is_empty());
        assert!(index.find_candidates(b"ab").is_empty());
    }

    #[tokio::test]
    async fn index_errors_when_budget_cannot_fit_first_table() {
        let err = StreamIndex::build(
            stream_for(b"abcd"),
            StreamIndexOptions {
                max_prefix_len: 4,
                max_k: 3,
                max_index_memory_bytes: 1,
                max_offsets_per_kgram: 4,
            },
        )
        .await
        .unwrap_err();

        assert_eq!(err, PiLsmError::IndexLimitExceeded("index memory budget"));
    }
}

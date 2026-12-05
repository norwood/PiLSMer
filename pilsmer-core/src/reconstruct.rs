use std::time::Instant;

use bytes::{Bytes, BytesMut};

use crate::error::{check_deadline, PiLsmError, Result};
use crate::plan::{compute_logical_hash, ChunkRef, ChunkTransform, ReconstructionPlan};
use crate::stream::StreamRegistry;

#[derive(Clone)]
pub struct Reconstructor {
    registry: StreamRegistry,
}

impl Reconstructor {
    pub fn new(registry: StreamRegistry) -> Self {
        Self { registry }
    }

    pub async fn reconstruct(&self, plan: &ReconstructionPlan) -> Result<Bytes> {
        self.reconstruct_with_limit(plan, u64::MAX).await
    }

    pub async fn reconstruct_with_limit(
        &self,
        plan: &ReconstructionPlan,
        max_logical_len: u64,
    ) -> Result<Bytes> {
        self.reconstruct_before(plan, max_logical_len, None).await
    }

    pub async fn reconstruct_before(
        &self,
        plan: &ReconstructionPlan,
        max_logical_len: u64,
        deadline: Option<Instant>,
    ) -> Result<Bytes> {
        check_deadline(deadline)?;
        if plan.logical_len > max_logical_len {
            return Err(PiLsmError::DecodeLimitExceeded("max_reconstruct_bytes"));
        }

        let cap = usize::try_from(plan.logical_len)
            .map_err(|_| PiLsmError::DecodeLimitExceeded("logical_len"))?;
        let mut out = BytesMut::with_capacity(cap);
        let mut streams = vec![None; plan.streams.len()];

        for (index, chunk) in plan.chunks.iter().enumerate() {
            if index % 64 == 0 {
                check_deadline(deadline)?;
            }
            match chunk {
                ChunkRef::Located {
                    stream_ix,
                    offset,
                    len,
                    transform,
                } => {
                    let stream_ix = *stream_ix as usize;
                    let slot = streams
                        .get_mut(stream_ix)
                        .ok_or(PiLsmError::MissingStream)?;
                    if slot.is_none() {
                        let stream_meta = &plan.streams[stream_ix];
                        let stream = self
                            .registry
                            .get(&stream_meta.id)
                            .ok_or(PiLsmError::MissingStream)?;
                        if stream.fingerprint() != stream_meta.fingerprint {
                            return Err(PiLsmError::StreamFingerprintMismatch);
                        }
                        *slot = Some(stream);
                    }
                    let stream = slot.as_ref().expect("referenced stream was resolved");
                    let bytes = stream.read_at(*offset, *len as usize).await?;
                    if matches!(transform, ChunkTransform::Identity) {
                        out.extend_from_slice(&bytes);
                    } else {
                        let mut bytes = bytes.to_vec();
                        apply_transform(&mut bytes, *transform);
                        out.extend_from_slice(&bytes);
                    }
                }
                ChunkRef::Literal { bytes } => out.extend_from_slice(bytes),
            }
        }

        check_deadline(deadline)?;
        if out.len() as u64 != plan.logical_len {
            return Err(PiLsmError::InvalidPlan("reconstructed length mismatch"));
        }

        if compute_logical_hash(plan.logical_hash.kind, &out) != plan.logical_hash.bytes {
            return Err(PiLsmError::LogicalHashMismatch);
        }
        check_deadline(deadline)?;

        Ok(out.freeze())
    }
}

fn apply_transform(bytes: &mut [u8], transform: ChunkTransform) {
    match transform {
        ChunkTransform::Identity => {}
        ChunkTransform::XorByte(mask) => {
            for byte in bytes {
                *byte ^= mask;
            }
        }
        ChunkTransform::Reverse => bytes.reverse(),
    }
}

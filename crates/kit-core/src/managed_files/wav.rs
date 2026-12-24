//! Validate the PCM16 RIFF/WAVE format produced by Sound without decoding samples.
use serde::{Deserialize, Serialize};

use super::Result;

pub(super) const MAX_BYTES: u64 = 116_000_000;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AudioMetadata {
    channels: u16,
    sample_rate: u32,
    bits_per_sample: u16,
    frames: u32,
    duration_ms: u64,
}

impl AudioMetadata {
    pub(super) fn valid(&self, size: u64) -> bool {
        size <= MAX_BYTES
            && matches!(self.channels, 1 | 2)
            && self.bits_per_sample == 16
            && (8000..=192000).contains(&self.sample_rate)
            && self.frames > 0
            && size >= 44 + u64::from(self.frames) * u64::from(self.channels) * 2
            && self.duration_ms == u64::from(self.frames) * 1000 / u64::from(self.sample_rate)
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk().ok_or("truncated WAV field")?;
    *bytes = rest;
    Ok(*value)
}

pub(super) fn inspect(bytes: &[u8]) -> Result<AudioMetadata> {
    let size = bytes.len() as u64;
    let mut rest = bytes;
    if size > MAX_BYTES
        || take::<4>(&mut rest)? != *b"RIFF"
        || u64::from(u32::from_le_bytes(take(&mut rest)?)) + 8 != size
        || take::<4>(&mut rest)? != *b"WAVE"
    {
        return Err("expected a complete RIFF/WAVE file of at most 116 MB".into());
    }
    let mut format = None;
    let mut samples = None;
    // Allow ancillary chunks (including odd-byte padding), but bound parser work.
    for _ in 0..256 {
        if rest.is_empty() {
            break;
        }
        let id = take::<4>(&mut rest)?;
        let length = u32::from_le_bytes(take(&mut rest)?);
        let (chunk, tail) = rest
            .split_at_checked(length as usize)
            .ok_or("truncated WAV chunk")?;
        rest = tail
            .get((length & 1) as usize..)
            .ok_or("missing WAV padding")?;
        match &id {
            b"fmt " if format.is_none() && samples.is_none() => format = Some(chunk),
            b"data" if samples.is_none() && format.is_some() => samples = Some(length),
            b"fmt " | b"data" => return Err("duplicate or misplaced WAV chunk".into()),
            _ => {}
        }
    }
    if !rest.is_empty() {
        return Err("too many WAV chunks".into());
    }
    let mut fmt = format.ok_or("missing WAV format")?;
    let length = samples.ok_or("missing WAV samples")?;
    let encoding = u16::from_le_bytes(take(&mut fmt)?);
    let channels = u16::from_le_bytes(take(&mut fmt)?);
    let sample_rate = u32::from_le_bytes(take(&mut fmt)?);
    let byte_rate = u32::from_le_bytes(take(&mut fmt)?);
    let alignment = u16::from_le_bytes(take(&mut fmt)?);
    let bits_per_sample = u16::from_le_bytes(take(&mut fmt)?);
    if encoding != 1
        || !matches!(fmt, [] | [0, 0])
        || !matches!(channels, 1 | 2)
        || alignment != channels * 2
        || sample_rate == 0
        || sample_rate.checked_mul(u32::from(alignment)) != Some(byte_rate)
        || !length.is_multiple_of(u32::from(alignment))
    {
        return Err("invalid PCM WAV format or alignment".into());
    }
    let frames = length / u32::from(alignment);
    let audio = AudioMetadata {
        channels,
        sample_rate,
        bits_per_sample,
        frames,
        duration_ms: u64::from(frames) * 1000 / u64::from(sample_rate),
    };
    if !audio.valid(size) {
        return Err("expected nonempty mono or stereo PCM16 WAV".into());
    }
    Ok(audio)
}

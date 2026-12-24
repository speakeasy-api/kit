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

fn read<const N: usize>(file: &mut std::fs::File) -> Result<[u8; N]> {
    use std::io::Read;
    let mut value = [0; N];
    file.read_exact(&mut value).map_err(super::display)?;
    Ok(value)
}

// Only read small RIFF headers, never an entire chunk or sample buffer.
pub(super) fn inspect(file: &mut std::fs::File, size: u64) -> Result<AudioMetadata> {
    use super::display;
    use std::io::{Seek, SeekFrom};
    file.rewind().map_err(display)?;
    if size > MAX_BYTES
        || read::<4>(file)? != *b"RIFF"
        || u64::from(u32::from_le_bytes(read(file)?)) + 8 != size
        || read::<4>(file)? != *b"WAVE"
    {
        return Err("expected a complete RIFF/WAVE file of at most 116 MB".into());
    }
    let mut format = None;
    let mut samples = None;
    let mut position = 12;
    for _ in 0..256 {
        if position == size {
            break;
        }
        if size - position < 8 {
            return Err("truncated WAV chunk header".into());
        }
        let id = read::<4>(file)?;
        let length = u32::from_le_bytes(read(file)?);
        let next = position + 8 + u64::from(length);
        if next + u64::from(length & 1) > size {
            return Err("truncated WAV chunk".into());
        }
        match &id {
            b"fmt " if format.is_none() && samples.is_none() => {
                format = Some(read_format(file, length)?);
            }
            b"data" if samples.is_none() && format.is_some() => samples = Some(length),
            b"fmt " | b"data" => return Err("duplicate or misplaced WAV chunk".into()),
            b"LIST" if length >= 4 && read::<4>(file)? == *b"wavl" => {
                return Err("unsupported WAV layout: segmented LIST/wavl samples".into());
            }
            _ => {}
        }
        file.seek(SeekFrom::Start(next)).map_err(display)?;
        if length & 1 != 0 && read::<1>(file)? != [0] {
            return Err("invalid WAV padding".into());
        }
        position = next + u64::from(length & 1);
    }
    if position != size {
        return Err("too many WAV chunks".into());
    }
    let Format {
        channels,
        sample_rate,
        alignment,
    } = format.ok_or("missing WAV format")?;
    let length = samples.ok_or("missing WAV samples")?;
    if length == 0 || !length.is_multiple_of(u32::from(alignment)) {
        return Err("invalid PCM WAV sample alignment".into());
    }
    let frames = length / u32::from(alignment);
    Ok(AudioMetadata {
        channels,
        sample_rate,
        bits_per_sample: 16,
        frames,
        duration_ms: u64::from(frames) * 1000 / u64::from(sample_rate),
    })
}

struct Format {
    channels: u16,
    sample_rate: u32,
    alignment: u16,
}

fn read_format(file: &mut std::fs::File, length: u32) -> Result<Format> {
    if !matches!(length, 16 | 18 | 40) {
        return Err("unsupported WAV format layout".into());
    }
    let encoding = u16::from_le_bytes(read(file)?);
    let channels = u16::from_le_bytes(read(file)?);
    let sample_rate = u32::from_le_bytes(read(file)?);
    let byte_rate = u32::from_le_bytes(read(file)?);
    let alignment = u16::from_le_bytes(read(file)?);
    let bits = u16::from_le_bytes(read(file)?);
    match (encoding, length) {
        (1, 16) => (),
        (1, 18) if read::<2>(file)? == [0; 2] => (),
        (0xfffe, 40) => {
            let extension = u16::from_le_bytes(read(file)?);
            let valid = u16::from_le_bytes(read(file)?);
            let mask = u32::from_le_bytes(read(file)?);
            let subtype = read::<16>(file)?;
            const PCM: [u8; 16] = [1, 0, 0, 0, 0, 0, 16, 0, 128, 0, 0, 170, 0, 56, 155, 113];
            if extension != 22 || (mask != 0 && mask.count_ones() != u32::from(channels)) {
                return Err("invalid extended WAV format".into());
            }
            if valid != 16 || subtype != PCM {
                return Err("unsupported extended WAV encoding".into());
            }
        }
        _ => return Err("unsupported WAV encoding".into()),
    }
    if !matches!(channels, 1 | 2) || bits != 16 || !(8000..=192000).contains(&sample_rate) {
        return Err("unsupported WAV sample format".into());
    }
    if alignment != channels * 2 || sample_rate * u32::from(alignment) != byte_rate {
        return Err("invalid WAV byte rate or alignment".into());
    }
    Ok(Format {
        channels,
        sample_rate,
        alignment,
    })
}

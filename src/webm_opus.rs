//! Pure-Rust streaming Matroska/WebM EBML demuxer for raw Opus packets.
//!
//! Parses YouTube `audio/webm` (`itag=251`/`250`/`249`) streams incrementally
//! directly from in-memory chunks without spawning `ffmpeg` or `ffprobe`.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;

const EBML_HEADER_ID: u32 = 0x1A45_DFA3;
const SEGMENT_ID: u32 = 0x1853_8067;
const INFO_ID: u32 = 0x1549_A966;
const TRACKS_ID: u32 = 0x1654_AE6B;
const TRACK_ENTRY_ID: u32 = 0xAE;
const TRACK_NUMBER_ID: u32 = 0xD7;
const TRACK_TYPE_ID: u32 = 0x83;
const CODEC_ID: u32 = 0x86;
const AUDIO_SETTINGS_ID: u32 = 0xE1;
const CHANNELS_ID: u32 = 0x9F;
const CLUSTER_ID: u32 = 0x1F43_B675;
const SIMPLE_BLOCK_ID: u32 = 0xA3;
const BLOCK_GROUP_ID: u32 = 0xA0;
const BLOCK_ID: u32 = 0xA1;
const DOC_TYPE_ID: u32 = 0x4282;

const TRACK_TYPE_AUDIO: u64 = 2;
const COMPACT_THRESHOLD: usize = 64 * 1024;
const MAX_SKIP_CHUNK: usize = 256 * 1024;

/// A single extracted Opus packet together with its exact RFC 6716 duration.
#[derive(Debug, Clone)]
pub struct OpusPacket {
    pub data: Bytes,
    pub duration: Duration,
}

/// Errors returned by the pure-Rust WebM/Opus demuxer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DemuxError {
    /// Stream is not WebM/Matroska with an `A_OPUS` audio track; caller should use ffmpeg fallback.
    NotWebmOpus(String),
    /// Upstream chunk source failed before completion.
    SourceFailed(String),
    /// Malformed EBML or block structure.
    Malformed(String),
}

impl std::fmt::Display for DemuxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotWebmOpus(msg) => write!(f, "not WebM/Opus: {msg}"),
            Self::SourceFailed(msg) => write!(f, "source failed: {msg}"),
            Self::Malformed(msg) => write!(f, "malformed WebM: {msg}"),
        }
    }
}

impl std::error::Error for DemuxError {}

/// Asynchronous source of raw byte chunks for [`WebmOpusDemuxer`].
pub trait ChunkSource: Send {
    fn next_chunk<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, String>> + Send + 'a>>;
}

/// In-memory byte slice [`ChunkSource`] useful for buffered data and unit tests.
pub struct SliceChunkSource {
    data: Bytes,
    chunk_size: usize,
    offset: usize,
}

impl SliceChunkSource {
    pub fn new(data: impl Into<Bytes>, chunk_size: usize) -> Self {
        Self {
            data: data.into(),
            chunk_size: chunk_size.max(1),
            offset: 0,
        }
    }
}

impl ChunkSource for SliceChunkSource {
    fn next_chunk<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, String>> + Send + 'a>> {
        Box::pin(async move {
            if self.offset >= self.data.len() {
                return Ok(None);
            }
            let end = (self.offset + self.chunk_size).min(self.data.len());
            let slice = self.data.slice(self.offset..end);
            self.offset = end;
            Ok(Some(slice))
        })
    }
}

#[derive(Debug, Clone)]
pub struct WebmHeaderInfo {
    pub audio_track_number: u64,
    pub channels: u8,
}

/// Incremental EBML WebM/Matroska parser that yields raw Opus packets.
pub struct WebmOpusDemuxer<S: ChunkSource> {
    source: S,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
    header: Option<WebmHeaderInfo>,
    in_cluster_end: Option<usize>,
    pending_laced: Vec<OpusPacket>,
}

impl<S: ChunkSource> WebmOpusDemuxer<S> {
    pub fn new(source: S) -> Self {
        Self {
            source,
            buf: Vec::with_capacity(32 * 1024),
            pos: 0,
            eof: false,
            header: None,
            in_cluster_end: None,
            pending_laced: Vec::new(),
        }
    }

    fn available(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn maybe_compact(&mut self) {
        if self.pos >= COMPACT_THRESHOLD {
            self.buf.drain(..self.pos);
            if let Some(ref mut end) = self.in_cluster_end {
                *end = end.saturating_sub(self.pos);
            }
            self.pos = 0;
        }
    }

    async fn fill(&mut self, needed: usize) -> Result<bool, DemuxError> {
        while self.available() < needed {
            if self.eof {
                return Ok(false);
            }
            match self.source.next_chunk().await {
                Ok(Some(chunk)) => {
                    if !chunk.is_empty() {
                        self.buf.extend_from_slice(&chunk);
                    }
                }
                Ok(None) => {
                    self.eof = true;
                    return Ok(self.available() >= needed);
                }
                Err(e) => return Err(DemuxError::SourceFailed(e)),
            }
        }
        Ok(true)
    }

    async fn read_id(&mut self) -> Result<Option<(u32, usize)>, DemuxError> {
        if !self.fill(1).await? {
            return Ok(None);
        }
        let first = self.buf[self.pos];
        let lz = first.leading_zeros() as usize;
        if lz > 3 {
            return Err(DemuxError::Malformed(format!(
                "invalid EBML element ID leading byte 0x{first:02x}"
            )));
        }
        let len = lz + 1;
        if !self.fill(len).await? {
            return Ok(None);
        }
        let mut id = 0u32;
        for i in 0..len {
            id = (id << 8) | u32::from(self.buf[self.pos + i]);
        }
        Ok(Some((id, len)))
    }

    async fn read_size_after(&mut self, id_len: usize) -> Result<(Option<u64>, usize), DemuxError> {
        if !self.fill(id_len + 1).await? {
            return Err(DemuxError::Malformed("unexpected EOF reading EBML size".into()));
        }
        let first = self.buf[self.pos + id_len];
        let lz = first.leading_zeros() as usize;
        if lz > 7 {
            return Err(DemuxError::Malformed(format!(
                "invalid EBML VINT size byte 0x{first:02x}"
            )));
        }
        let size_len = lz + 1;
        if !self.fill(id_len + size_len).await? {
            return Err(DemuxError::Malformed("unexpected EOF mid-EBML size".into()));
        }
        let mask = 0x7Fu8 >> lz;
        let mut val = u64::from(first & mask);
        let mut all_ones = (first & mask) == mask;
        for i in 1..size_len {
            let b = self.buf[self.pos + id_len + i];
            val = (val << 8) | u64::from(b);
            if b != 0xFF {
                all_ones = false;
            }
        }
        let decoded = if all_ones { None } else { Some(val) };
        Ok((decoded, id_len + size_len))
    }

    async fn read_exact_bytes(&mut self, len: usize) -> Result<Bytes, DemuxError> {
        if !self.fill(len).await? {
            return Err(DemuxError::Malformed("unexpected EOF inside element".into()));
        }
        let out = Bytes::copy_from_slice(&self.buf[self.pos..self.pos + len]);
        self.pos += len;
        self.maybe_compact();
        Ok(out)
    }

    async fn skip_bytes(&mut self, mut len: u64) -> Result<(), DemuxError> {
        while len > 0 {
            let avail = self.available() as u64;
            if avail > 0 {
                let take = len.min(avail) as usize;
                self.pos += take;
                len -= take as u64;
                self.maybe_compact();
            } else {
                let step = len.min(MAX_SKIP_CHUNK as u64) as usize;
                if !self.fill(1).await? {
                    return Ok(());
                }
                let avail2 = self.available().min(step);
                self.pos += avail2;
                len -= avail2 as u64;
                self.maybe_compact();
            }
        }
        Ok(())
    }

    /// Reads and validates the WebM/EBML header and `Tracks` section until
    /// an `A_OPUS` track is found and the stream sits at the first `Cluster`.
    pub async fn read_header(&mut self) -> Result<&WebmHeaderInfo, DemuxError> {
        if self.header.is_some() {
            return Ok(self.header.as_ref().unwrap());
        }

        // Verify EBML magic bytes cleanly on the first chunk so non-WebM falls back instantly.
        let Some((id, id_len)) = self.read_id().await? else {
            return Err(DemuxError::NotWebmOpus("empty stream".into()));
        };
        if id != EBML_HEADER_ID {
            return Err(DemuxError::NotWebmOpus(format!(
                "missing EBML magic header (got 0x{id:08x})"
            )));
        }
        let (ebml_size_opt, hdr_len) = self.read_size_after(id_len).await?;
        let ebml_size = ebml_size_opt
            .ok_or_else(|| DemuxError::Malformed("EBML header has unknown size".into()))?;
        self.pos += hdr_len;
        let ebml_bytes = self.read_exact_bytes(ebml_size as usize).await?;
        if let Some(doctype) = find_ebml_string(&ebml_bytes, DOC_TYPE_ID) {
            if doctype != "webm" && doctype != "matroska" {
                return Err(DemuxError::NotWebmOpus(format!(
                    "unsupported EBML DocType: {doctype}"
                )));
            }
        }

        // Expect Segment element
        let Some((seg_id, seg_id_len)) = self.read_id().await? else {
            return Err(DemuxError::NotWebmOpus("missing Segment element".into()));
        };
        if seg_id != SEGMENT_ID {
            return Err(DemuxError::NotWebmOpus(format!(
                "expected Segment element (got 0x{seg_id:08x})"
            )));
        }
        let (_seg_size, seg_hdr_len) = self.read_size_after(seg_id_len).await?;
        self.pos += seg_hdr_len;
        self.maybe_compact();

        // Walk top-level Segment children until we have an A_OPUS track and see the first Cluster.
        let mut tracks_info: Option<WebmHeaderInfo> = None;
        loop {
            let Some((elem_id, elem_id_len)) = self.read_id().await? else {
                return Err(DemuxError::NotWebmOpus(
                    "reached EOF before locating audio track / Cluster".into(),
                ));
            };
            if elem_id == CLUSTER_ID {
                let (cluster_size_opt, cluster_hdr_len) = self.read_size_after(elem_id_len).await?;
                self.pos += cluster_hdr_len;
                self.in_cluster_end = cluster_size_opt.map(|sz| self.pos.saturating_add(sz as usize));
                break;
            }
            let (elem_size_opt, elem_hdr_len) = self.read_size_after(elem_id_len).await?;
            let elem_size = elem_size_opt
                .ok_or_else(|| DemuxError::Malformed("non-Cluster segment child has unknown size".into()))?;
            self.pos += elem_hdr_len;

            if elem_id == TRACKS_ID {
                let payload = self.read_exact_bytes(elem_size as usize).await?;
                tracks_info = parse_tracks_for_opus(&payload)?;
            } else if elem_id == INFO_ID {
                self.skip_bytes(elem_size).await?;
            } else {
                self.skip_bytes(elem_size).await?;
            }
        }

        let info = tracks_info.ok_or_else(|| {
            DemuxError::NotWebmOpus("no A_OPUS audio track declared in Tracks element".into())
        })?;
        self.header = Some(info);
        Ok(self.header.as_ref().unwrap())
    }

    /// Reads the next raw [`OpusPacket`] from the WebM stream, returning `Ok(None)` at EOF.
    pub async fn next_packet(&mut self) -> Result<Option<OpusPacket>, DemuxError> {
        if let Some(pkt) = self.pending_laced.first().cloned() {
            self.pending_laced.remove(0);
            return Ok(Some(pkt));
        }
        if self.header.is_none() {
            self.read_header().await?;
        }
        let target_track = self.header.as_ref().unwrap().audio_track_number;

        loop {
            if let Some(end) = self.in_cluster_end {
                if self.pos >= end {
                    self.in_cluster_end = None;
                }
            }

            let Some((id, id_len)) = self.read_id().await? else {
                return Ok(None);
            };

            if self.in_cluster_end.is_none() {
                let (size_opt, hdr_len) = self.read_size_after(id_len).await?;
                self.pos += hdr_len;
                if id == CLUSTER_ID {
                    self.in_cluster_end = size_opt.map(|sz| self.pos.saturating_add(sz as usize));
                } else if let Some(sz) = size_opt {
                    self.skip_bytes(sz).await?;
                }
                continue;
            }

            // Inside a Cluster: check if we hit a new Segment-level element (unknown Cluster size case)
            if matches!(
                id,
                CLUSTER_ID | TRACKS_ID | INFO_ID | 0x1C53_BB6B /* Cues */ | 0x1254_C367 /* Tags */ | 0xEC /* Void */
            ) && id != SIMPLE_BLOCK_ID
                && id != BLOCK_GROUP_ID
            {
                let (size_opt, hdr_len) = self.read_size_after(id_len).await?;
                self.pos += hdr_len;
                if id == CLUSTER_ID {
                    self.in_cluster_end = size_opt.map(|sz| self.pos.saturating_add(sz as usize));
                } else {
                    self.in_cluster_end = None;
                    if let Some(sz) = size_opt {
                        self.skip_bytes(sz).await?;
                    }
                }
                continue;
            }

            let (size_opt, hdr_len) = self.read_size_after(id_len).await?;
            let size = size_opt.ok_or_else(|| {
                DemuxError::Malformed(format!("cluster child 0x{id:08x} missing size"))
            })?;
            self.pos += hdr_len;

            if id == SIMPLE_BLOCK_ID {
                let raw = self.read_exact_bytes(size as usize).await?;
                if let Some(mut pkts) = decode_block_frames(raw, target_track)? {
                    if !pkts.is_empty() {
                        let first = pkts.remove(0);
                        self.pending_laced = pkts;
                        return Ok(Some(first));
                    }
                }
            } else if id == BLOCK_GROUP_ID {
                let group = self.read_exact_bytes(size as usize).await?;
                if let Some(block_bytes) = find_ebml_bytes(&group, BLOCK_ID) {
                    if let Some(mut pkts) = decode_block_frames(block_bytes, target_track)? {
                        if !pkts.is_empty() {
                            let first = pkts.remove(0);
                            self.pending_laced = pkts;
                            return Ok(Some(first));
                        }
                    }
                }
            } else {
                self.skip_bytes(size).await?;
            }
        }
    }
}

/// Computes exact Opus packet playback duration from the RFC 6716 TOC byte.
pub fn opus_packet_duration(packet: &[u8]) -> Duration {
    if packet.is_empty() {
        return Duration::from_millis(20);
    }
    let toc = packet[0];
    let config = toc >> 3;
    let frame_us: u64 = match config {
        0..=11 => match config & 0x03 {
            0 => 10_000,
            1 => 20_000,
            2 => 40_000,
            _ => 60_000,
        },
        12..=15 => match config & 0x01 {
            0 => 10_000,
            _ => 20_000,
        },
        _ => match config & 0x03 {
            0 => 2_500,
            1 => 5_000,
            2 => 10_000,
            _ => 20_000,
        },
    };
    let frames: u64 = match toc & 0x03 {
        0 => 1,
        1 | 2 => 2,
        _ => {
            if packet.len() >= 2 {
                u64::from(packet[1] & 0x3F).max(1)
            } else {
                1
            }
        }
    };
    Duration::from_micros(frame_us * frames)
}

fn read_vint_id_slice(slice: &[u8]) -> Option<(u32, usize)> {
    let first = *slice.first()?;
    let lz = first.leading_zeros() as usize;
    if lz > 3 || slice.len() < lz + 1 {
        return None;
    }
    let len = lz + 1;
    let mut id = 0u32;
    for &b in &slice[..len] {
        id = (id << 8) | u32::from(b);
    }
    Some((id, len))
}

fn read_vint_size_slice(slice: &[u8]) -> Option<(u64, usize)> {
    let first = *slice.first()?;
    let lz = first.leading_zeros() as usize;
    if lz > 7 || slice.len() < lz + 1 {
        return None;
    }
    let len = lz + 1;
    let mask = 0x7Fu8 >> lz;
    let mut val = u64::from(first & mask);
    for &b in &slice[1..len] {
        val = (val << 8) | u64::from(b);
    }
    Some((val, len))
}

fn read_uint_be(slice: &[u8]) -> u64 {
    let mut val = 0u64;
    for &b in slice.iter().take(8) {
        val = (val << 8) | u64::from(b);
    }
    val
}

fn find_ebml_string(data: &[u8], target_id: u32) -> Option<String> {
    let bytes = find_ebml_bytes(data, target_id)?;
    let s = std::str::from_utf8(&bytes).ok()?;
    Some(s.trim_end_matches('\0').to_string())
}

fn find_ebml_bytes(data: &[u8], target_id: u32) -> Option<Bytes> {
    let mut pos = 0usize;
    while pos < data.len() {
        let (id, id_len) = read_vint_id_slice(&data[pos..])?;
        let (sz, sz_len) = read_vint_size_slice(&data[pos + id_len..])?;
        let start = pos + id_len + sz_len;
        let end = start.saturating_add(sz as usize).min(data.len());
        if id == target_id {
            return Some(Bytes::copy_from_slice(&data[start..end]));
        }
        pos = end;
    }
    None
}

fn parse_tracks_for_opus(data: &[u8]) -> Result<Option<WebmHeaderInfo>, DemuxError> {
    let mut pos = 0usize;
    while pos < data.len() {
        let Some((id, id_len)) = read_vint_id_slice(&data[pos..]) else {
            break;
        };
        let Some((sz, sz_len)) = read_vint_size_slice(&data[pos + id_len..]) else {
            break;
        };
        let start = pos + id_len + sz_len;
        let end = start.saturating_add(sz as usize).min(data.len());
        if id == TRACK_ENTRY_ID {
            if let Some(info) = parse_track_entry(&data[start..end]) {
                return Ok(Some(info));
            }
        }
        pos = end;
    }
    Ok(None)
}

fn parse_track_entry(data: &[u8]) -> Option<WebmHeaderInfo> {
    let mut pos = 0usize;
    let mut track_num: Option<u64> = None;
    let mut track_type: Option<u64> = None;
    let mut codec_id: Option<String> = None;
    let mut channels: u8 = 2;

    while pos < data.len() {
        let (id, id_len) = read_vint_id_slice(&data[pos..])?;
        let (sz, sz_len) = read_vint_size_slice(&data[pos + id_len..])?;
        let start = pos + id_len + sz_len;
        let end = start.saturating_add(sz as usize).min(data.len());
        let val = &data[start..end];
        match id {
            TRACK_NUMBER_ID => track_num = Some(read_uint_be(val)),
            TRACK_TYPE_ID => track_type = Some(read_uint_be(val)),
            CODEC_ID => {
                codec_id = std::str::from_utf8(val)
                    .ok()
                    .map(|s| s.trim_end_matches('\0').to_string());
            }
            AUDIO_SETTINGS_ID => {
                if let Some(ch_bytes) = find_ebml_bytes(val, CHANNELS_ID) {
                    channels = (read_uint_be(&ch_bytes) as u8).clamp(1, 2);
                }
            }
            _ => {}
        }
        pos = end;
    }

    if track_type == Some(TRACK_TYPE_AUDIO) && codec_id.as_deref() == Some("A_OPUS") {
        track_num.map(|audio_track_number| WebmHeaderInfo {
            audio_track_number,
            channels,
        })
    } else {
        None
    }
}

fn decode_block_frames(block: Bytes, target_track: u64) -> Result<Option<Vec<OpusPacket>>, DemuxError> {
    let Some((track_num, track_len)) = read_vint_size_slice(&block) else {
        return Err(DemuxError::Malformed("block missing track number".into()));
    };
    if track_num != target_track {
        return Ok(None);
    }
    // track_len bytes + 2 bytes relative timecode + 1 byte flags
    let hdr_len = track_len + 3;
    if block.len() <= hdr_len {
        return Ok(None);
    }
    let flags = block[track_len + 2];
    let lacing = (flags >> 1) & 0x03;

    if lacing == 0 {
        let pkt = block.slice(hdr_len..);
        let duration = opus_packet_duration(&pkt);
        return Ok(Some(vec![OpusPacket { data: pkt, duration }]));
    }

    let mut cursor = hdr_len;
    let frame_count_minus_1 = usize::from(block[cursor]);
    cursor += 1;
    let frame_count = frame_count_minus_1 + 1;
    let mut sizes = Vec::with_capacity(frame_count);

    match lacing {
        // Xiph lacing
        1 => {
            let mut sum = 0usize;
            for _ in 0..frame_count_minus_1 {
                let mut fsize = 0usize;
                loop {
                    if cursor >= block.len() {
                        return Err(DemuxError::Malformed("truncated Xiph lace".into()));
                    }
                    let b = block[cursor];
                    cursor += 1;
                    fsize += usize::from(b);
                    if b < 255 {
                        break;
                    }
                }
                sum += fsize;
                sizes.push(fsize);
            }
            let remaining = block.len().saturating_sub(cursor + sum);
            sizes.push(remaining);
        }
        // Fixed-size lacing
        2 => {
            let payload_len = block.len().saturating_sub(cursor);
            let each = payload_len / frame_count;
            for _ in 0..frame_count_minus_1 {
                sizes.push(each);
            }
            sizes.push(payload_len - each * frame_count_minus_1);
        }
        // EBML lacing
        _ => {
            let mut sum = 0usize;
            let (first, flen) = read_vint_size_slice(&block[cursor..])
                .ok_or_else(|| DemuxError::Malformed("truncated EBML lace size".into()))?;
            cursor += flen;
            let mut prev = first as i64;
            sizes.push(first as usize);
            sum += first as usize;
            for _ in 1..frame_count_minus_1 {
                let (raw_delta, dlen) = read_vint_size_slice(&block[cursor..])
                    .ok_or_else(|| DemuxError::Malformed("truncated EBML lace delta".into()))?;
                cursor += dlen;
                let bias = (1i64 << (7 * dlen - 1)) - 1;
                prev += (raw_delta as i64) - bias;
                if prev < 0 {
                    return Err(DemuxError::Malformed("negative EBML lace frame size".into()));
                }
                let u = prev as usize;
                sizes.push(u);
                sum += u;
            }
            sizes.push(block.len().saturating_sub(cursor + sum));
        }
    }

    let mut out = Vec::with_capacity(sizes.len());
    for sz in sizes {
        if cursor + sz > block.len() {
            return Err(DemuxError::Malformed("laced frame exceeds block boundary".into()));
        }
        let pkt = block.slice(cursor..cursor + sz);
        cursor += sz;
        if !pkt.is_empty() {
            let duration = opus_packet_duration(&pkt);
            out.push(OpusPacket { data: pkt, duration });
        }
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opus_toc_durations_match_rfc6716() {
        // Config 16 (CELT 2.5ms) code 0 -> 2.5ms
        assert_eq!(opus_packet_duration(&[16 << 3, 0]), Duration::from_micros(2_500));
        // Config 31 (CELT 20ms) code 0 -> 20ms
        assert_eq!(opus_packet_duration(&[31 << 3, 0]), Duration::from_millis(20));
        // Config 31 code 1 (2 frames) -> 40ms
        assert_eq!(opus_packet_duration(&[(31 << 3) | 1, 0]), Duration::from_millis(40));
        // Config 11 (SILK 60ms) code 3, 3 frames -> 180ms
        assert_eq!(opus_packet_duration(&[(11 << 3) | 3, 3]), Duration::from_millis(180));
    }

    #[tokio::test]
    async fn demuxer_rejects_non_webm_immediately() {
        let mut demux = WebmOpusDemuxer::new(SliceChunkSource::new(Bytes::from_static(b"RIFF....WAVE"), 4));
        let err = demux.read_header().await.unwrap_err();
        assert!(matches!(err, DemuxError::NotWebmOpus(_)));
    }

    #[tokio::test]
    async fn demuxer_parses_real_ffmpeg_webm_opus_in_tiny_chunks() {
        let out = std::process::Command::new("ffmpeg")
            .args([
                "-v", "error",
                "-f", "lavfi",
                "-i", "sine=frequency=440:duration=0.4",
                "-c:a", "libopus",
                "-b:a", "96k",
                "-f", "webm",
                "pipe:1",
            ])
            .output()
            .expect("ffmpeg installed in test container");
        assert!(out.status.success(), "ffmpeg failed: {}", String::from_utf8_lossy(&out.stderr));

        // Feed fragmented 137-byte chunks to stress-test cross-chunk VINT/SimpleBlock boundaries.
        let mut demux = WebmOpusDemuxer::new(SliceChunkSource::new(out.stdout, 137));
        let info = demux.read_header().await.expect("valid webm header");
        assert!(info.audio_track_number >= 1);

        let mut packets = Vec::new();
        while let Some(pkt) = demux.next_packet().await.expect("packet parse") {
            assert!(!pkt.data.is_empty());
            packets.push(pkt);
        }
        // ~0.4s at 20ms/pkt => >= 15 packets
        assert!(packets.len() >= 15, "expected >=15 opus packets, got {}", packets.len());
        let total_ms: u128 = packets.iter().map(|p| p.duration.as_millis()).sum();
        assert!(total_ms >= 350, "expected >=350ms total audio, got {total_ms}ms");
    }
}

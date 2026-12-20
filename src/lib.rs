//! # pulsevc
//!
//! Low-latency Telegram Voice & Video Chat streaming engine built directly on
//! `ntgcalls` and `ferogram`.
//!
//! ## Modules
//! - [`direct_vc`] — Thread-safe `DirectVcEngine` with cached `InputGroupCall` /
//!   `access_hash`, speculative `prejoin_call`, external Opus frame injection, and
//!   safe FFmpeg shell pipelines for video/seek.
//! - [`prebuf`] — `PrebufHub` parallel HTTP `Range` pre-buffer (`256 KB` head +
//!   6-worker `512 KB` tail fetches, exact byte verification, sub-chunk resume,
//!   proxy failover, zero-copy [`PrebufReader`], and loopback HTTP bridge).
//! - [`webm_opus`] — Pure-Rust incremental EBML/WebM/Matroska `A_OPUS` demuxer
//!   (streams Opus packets directly into WebRTC with zero `ffmpeg` / `ffprobe`).

pub mod direct_vc;
pub mod prebuf;
pub mod webm_opus;

pub use direct_vc::{ntg_chat_id, DirectStreamInput, DirectVcEngine, DirectVcEvent};
pub use prebuf::{PrebufHub, PrebufReader};
pub use webm_opus::{ChunkSource, DemuxError, OpusPacket, WebmHeaderInfo, WebmOpusDemuxer};

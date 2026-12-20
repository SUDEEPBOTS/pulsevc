# pulsevc

Low-latency Telegram Voice & Video Chat streaming engine for Rust, built directly on `ntgcalls` and `ferogram`.

## Features

- **Zero-`ffmpeg` Audio Streaming:** Pure-Rust incremental WebM/Matroska `A_OPUS` demuxer (`webm_opus`) pushes raw Opus packets directly into WebRTC via `NTgCalls::send_external_frame`.
- **Single-Thread `NTgCalls` Actor:** One lightweight `LocalSet` thread per assistant eliminates mutex contention across concurrent group calls.
- **Speculative Pre-Join:** `prejoin_call(chat_id, is_video)` completes MTProto + WebRTC DTLS handshakes while your bot resolves track metadata.
- **In-RAM Caching:** Caches `channel_id -> access_hash` and `chat_id -> InputGroupCall` with automatic invalidation on stale call errors.
- **Parallel Range Pre-Buffering (`PrebufHub`):** Fetches a `256 KB` head chunk and 6 parallel `512 KB` tail chunks with exact byte verification, sub-chunk `Range` resume, `5s` idle timeouts, and optional fallback URL failover.
- **Safe Video & Seek Pipeline:** Routes HTTP(S) video/seek streams through a loopback `http://127.0.0.1:<port>/s/<id>.mp4` bridge and parenthesis-free FFmpeg filters so `NTgCalls` shell command checks pass cleanly.

## Requirements

- Rust 1.80+
- System libraries required by `ntgcalls` (`4.0.0-beta07`)
- `ffmpeg` on `PATH` (only needed for video streaming, seeking, or non-WebM/Opus audio)

## Installation

Add `pulsevc` directly from GitHub in your `Cargo.toml`:

```toml
[dependencies]
pulsevc = { git = "https://github.com/SUDEEPBOTS/pulsevc" }
```

## Quick Start

```rust
use pulsevc::{DirectStreamInput, DirectVcEngine, DirectVcEvent, PrebufHub};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Pass your authenticated Ferogram MTProto userbot client
    let vc = DirectVcEngine::new(ferogram_client);
    let prebuf = PrebufHub::new();

    // Listen for stream-end / disconnect events
    let mut events = vc.subscribe();
    tokio::spawn(async move {
        while let Ok(ev) = events.recv().await {
            match ev {
                DirectVcEvent::StreamEnded { chat_id, is_video } => {
                    println!("stream ended in {chat_id} (video={is_video})");
                }
                DirectVcEvent::Disconnected { chat_id } => {
                    println!("disconnected from {chat_id}");
                }
            }
        }
    });

    let chat_id: i64 = -1001234567890;
    let is_video = false;

    // Optional: pre-connect WebRTC while resolving the media URL
    let _ = vc.prejoin_call(chat_id, is_video).await;

    // Start parallel prefetch (with optional fallback URL)
    let local_url = prebuf
        .start_stream(primary_url, fallback_url)
        .await
        .expect("prebuf bridge failed");

    let input = DirectStreamInput::Prebuf {
        prebuf_url: local_url,
        hub: prebuf.clone(),
        is_video,
        offset_secs: 0,
    };

    vc.join_and_play(chat_id, input).await?;
    Ok(())
}
```

## Playback Controls

- `vc.switch_stream(chat_id, input).await?` — Seamless track switch on an active call
- `vc.pause(chat_id).await?` / `vc.resume(chat_id).await?`
- `vc.mute(chat_id, true/false).await?`
- `vc.participant_count(chat_id).await`
- `vc.leave(chat_id).await?`

## Notes

- Keep `is_video` accurate on `DirectStreamInput::Prebuf` and `prejoin_call`.
- When using `DirectStreamInput::Direct` for raw HTTP(S) URLs, route through `PrebufHub::start_stream` so URLs containing `&` are served from loopback and never rejected by `NTgCalls` shell validation.

## Testing

```bash
cargo test
```

## License

MIT

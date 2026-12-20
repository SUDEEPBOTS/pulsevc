//! Direct ultra-fast Telegram Voice Chat engine built directly on `ntgcalls` + `ferogram`.
//!
//! Eliminates `tgcalls` wrapper overhead, caches `channel_id -> access_hash` and
//! `chat_id -> InputGroupCall` in RAM, runs WebM EBML header parsing concurrently with
//! Telegram MTProto + WebRTC DTLS handshakes, and injects raw Opus frames directly from
//! `PrebufHub` RAM chunks via `NTgCalls::send_external_frame` without spawning `ffmpeg` or `ffprobe`.

use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use bytes::Bytes;
use dashmap::DashMap;
use ferogram::{tl, Client};
use ntgcalls::{
    AudioDescription, Codec, ConnectionState, Format, FrameData, MediaDescription, MediaSource,
    NTgCalls, StreamDevice, StreamMode, StreamType, VideoDescription, VideoRotation,
};
use tokio::sync::{broadcast, mpsc, oneshot, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::prebuf::{PrebufHub, PrebufReader};
use super::webm_opus::{DemuxError, WebmOpusDemuxer};

const TELEGRAM_CHANNEL_PREFIX: i64 = 1_000_000_000_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const DRAIN_AFTER_EOF: Duration = Duration::from_millis(280);
const SHELL_RECONNECT: &str =
    "-reconnect 1 -reconnect_at_eof 1 -reconnect_streamed 1 -reconnect_delay_max 2";

/// High-level events emitted by [`DirectVcEngine`] for queue orchestration.
#[derive(Debug, Clone)]
pub enum DirectVcEvent {
    StreamEnded { chat_id: i64, is_video: bool },
    Disconnected { chat_id: i64 },
}

/// Source description handed to [`DirectVcEngine`] for join or stream switch.
#[derive(Clone)]
pub enum DirectStreamInput {
    Prebuf {
        prebuf_url: String,
        hub: PrebufHub,
        is_video: bool,
        offset_secs: u64,
    },
    Direct {
        source: String,
        is_video: bool,
        offset_secs: u64,
    },
}

struct StreamControl {
    cancel: CancellationToken,
    paused: AtomicBool,
    pause_notify: Notify,
}

impl StreamControl {
    fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            paused: AtomicBool::new(false),
            pause_notify: Notify::new(),
        }
    }

    fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
        if !paused {
            self.pause_notify.notify_waiters();
        }
    }

    fn cancel(&self) {
        self.cancel.cancel();
        self.pause_notify.notify_waiters();
    }
}

enum PreparedMedia {
    WebmOpus(WebmOpusDemuxer<PrebufReader>),
    Shell { media: MediaDescription, is_video: bool },
}

enum NtgCmd {
    CreateCall(i64, oneshot::Sender<Result<String>>),
    Connect(i64, String, bool, oneshot::Sender<Result<()>>),
    SetSources(i64, StreamMode, MediaDescription, oneshot::Sender<Result<()>>),
    SendExternalFrame(i64, StreamDevice, Bytes, FrameData, oneshot::Sender<Result<()>>),
    Pause(i64, oneshot::Sender<Result<()>>),
    Resume(i64, oneshot::Sender<Result<()>>),
    Mute(i64, oneshot::Sender<Result<()>>),
    Unmute(i64, oneshot::Sender<Result<()>>),
    Stop(i64, oneshot::Sender<Result<()>>),
}

/// Thread-safe handle to a single shared `NTgCalls` instance hosted inside one persistent
/// lightweight `LocalSet` thread per assistant (1 thread total for all chats, zero mutex contention).
#[derive(Clone)]
struct NtgHandle {
    tx: mpsc::UnboundedSender<NtgCmd>,
}

impl NtgHandle {
    fn spawn(
        pending_connects: Arc<DashMap<i64, oneshot::Sender<std::result::Result<(), String>>>>,
        ntg_to_chat: Arc<DashMap<i64, i64>>,
        events_tx: broadcast::Sender<DirectVcEvent>,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<NtgCmd>();
        let stop_tx = tx.clone();
        std::thread::Builder::new()
            .name("pulsevc-ntg".to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("direct_vc runtime");
                let local = tokio::task::LocalSet::new();
                local.block_on(&rt, async move {
                    let mut ntg = NTgCalls::new();

                    {
                        let pending = Arc::clone(&pending_connects);
                        let reverse = Arc::clone(&ntg_to_chat);
                        let etx = events_tx.clone();
                        let stop_tx = stop_tx;
                        ntg.on_connection_change(move |ntg_id, info| match info.state {
                            ConnectionState::Connected => {
                                if let Some((_, waiter)) = pending.remove(&ntg_id) {
                                    let _ = waiter.send(Ok(()));
                                }
                            }
                            ConnectionState::Failed | ConnectionState::Timeout => {
                                if let Some((_, waiter)) = pending.remove(&ntg_id) {
                                    let _ = waiter.send(Err(format!("WebRTC {:?}", info.state)));
                                }
                                let (rtx, _) = oneshot::channel();
                                let _ = stop_tx.send(NtgCmd::Stop(ntg_id, rtx));
                                if let Some(chat_id) = reverse.get(&ntg_id).map(|v| *v) {
                                    let _ = etx.send(DirectVcEvent::Disconnected { chat_id });
                                }
                            }
                            ConnectionState::Closed => {
                                if let Some((_, waiter)) = pending.remove(&ntg_id) {
                                    let _ = waiter.send(Err("WebRTC connection closed".into()));
                                }
                                let (rtx, _) = oneshot::channel();
                                let _ = stop_tx.send(NtgCmd::Stop(ntg_id, rtx));
                                if let Some(chat_id) = reverse.get(&ntg_id).map(|v| *v) {
                                    let _ = etx.send(DirectVcEvent::Disconnected { chat_id });
                                }
                            }
                            ConnectionState::Connecting => {}
                        });
                    }

                    {
                        let reverse = Arc::clone(&ntg_to_chat);
                        let etx = events_tx.clone();
                        ntg.on_stream_end(move |ntg_id, stream_type, _device| {
                            if let Some(chat_id) = reverse.get(&ntg_id).map(|v| *v) {
                                let is_video = matches!(stream_type, StreamType::Video);
                                let _ = etx.send(DirectVcEvent::StreamEnded { chat_id, is_video });
                            }
                        });
                    }

                    let ntg = Rc::new(ntg);
                    while let Some(cmd) = rx.recv().await {
                        let n = Rc::clone(&ntg);
                        tokio::task::spawn_local(async move {
                            match cmd {
                                NtgCmd::CreateCall(id, reply) => {
                                    let _ = reply.send(
                                        n.create_call(id).await.map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Connect(id, params, pres, reply) => {
                                    let _ = reply.send(
                                        n.connect(id, &params, pres)
                                            .await
                                            .map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::SetSources(id, mode, media, reply) => {
                                    let _ = reply.send(
                                        n.set_stream_sources(id, mode, &media)
                                            .await
                                            .map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::SendExternalFrame(id, dev, data, meta, reply) => {
                                    let _ = reply.send(
                                        n.send_external_frame(id, dev, &data, &meta)
                                            .await
                                            .map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Pause(id, reply) => {
                                    let _ = reply.send(
                                        n.pause(id).await.map(|_| ()).map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Resume(id, reply) => {
                                    let _ = reply.send(
                                        n.resume(id).await.map(|_| ()).map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Mute(id, reply) => {
                                    let _ = reply.send(
                                        n.mute(id).await.map(|_| ()).map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Unmute(id, reply) => {
                                    let _ = reply.send(
                                        n.unmute(id).await.map(|_| ()).map_err(|e| anyhow!("{e}")),
                                    );
                                }
                                NtgCmd::Stop(id, reply) => {
                                    let _ =
                                        reply.send(n.stop(id).await.map_err(|e| anyhow!("{e}")));
                                }
                            }
                        });
                    }
                });
            })
            .expect("spawn pulsevc-ntg thread");
        Self { tx }
    }

    async fn call<T>(&self, build: impl FnOnce(oneshot::Sender<Result<T>>) -> NtgCmd) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(build(tx))
            .map_err(|_| anyhow!("NTgCalls actor stopped"))?;
        rx.await.map_err(|_| anyhow!("NTgCalls reply dropped"))?
    }

    async fn create_call(&self, id: i64) -> Result<String> {
        self.call(|r| NtgCmd::CreateCall(id, r)).await
    }

    async fn connect(&self, id: i64, params: String, pres: bool) -> Result<()> {
        self.call(|r| NtgCmd::Connect(id, params, pres, r)).await
    }

    async fn set_stream_sources(
        &self,
        id: i64,
        mode: StreamMode,
        media: MediaDescription,
    ) -> Result<()> {
        self.call(|r| NtgCmd::SetSources(id, mode, media, r)).await
    }

    async fn send_external_frame(
        &self,
        id: i64,
        dev: StreamDevice,
        data: Bytes,
        meta: FrameData,
    ) -> Result<()> {
        self.call(|r| NtgCmd::SendExternalFrame(id, dev, data, meta, r))
            .await
    }

    async fn pause(&self, id: i64) -> Result<()> {
        self.call(|r| NtgCmd::Pause(id, r)).await
    }

    async fn resume(&self, id: i64) -> Result<()> {
        self.call(|r| NtgCmd::Resume(id, r)).await
    }

    async fn mute(&self, id: i64) -> Result<()> {
        self.call(|r| NtgCmd::Mute(id, r)).await
    }

    async fn unmute(&self, id: i64) -> Result<()> {
        self.call(|r| NtgCmd::Unmute(id, r)).await
    }

    async fn stop(&self, id: i64) -> Result<()> {
        self.call(|r| NtgCmd::Stop(id, r)).await
    }
}

/// Converts a Telegram Bot API `-100...` chat ID into NTgCalls' normalized ID.
#[inline]
pub fn ntg_chat_id(chat_id: i64) -> i64 {
    if chat_id < 0 {
        let abs = chat_id.abs();
        if abs > TELEGRAM_CHANNEL_PREFIX {
            abs - TELEGRAM_CHANNEL_PREFIX
        } else {
            abs
        }
    } else {
        chat_id
    }
}

#[inline]
fn raw_channel_id(chat_id: i64) -> Option<i64> {
    if chat_id < -TELEGRAM_CHANNEL_PREFIX {
        Some(chat_id.abs() - TELEGRAM_CHANNEL_PREFIX)
    } else {
        None
    }
}

fn is_stale_call_error(msg: &str) -> bool {
    let upper = msg.to_ascii_uppercase();
    upper.contains("GROUPCALL_INVALID")
        || upper.contains("GROUPCALL_FORBIDDEN")
        || upper.contains("CHANNEL_INVALID")
        || upper.contains("NO_ACTIVE_CALL")
}

fn is_already_joined_or_missing_ntg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("already")
        || lower.contains("exists")
        || lower.contains("more than once")
        || lower.contains("initialized")
        || lower.contains("connectionerror")
}

/// Per-assistant direct WebRTC VC engine built directly on `NTgCalls` + `ferogram::Client`.
pub struct DirectVcEngine {
    client: Client,
    ntg: NtgHandle,
    channel_cache: DashMap<i64, (i64, i64)>,
    call_cache: DashMap<i64, tl::enums::InputGroupCall>,
    active_calls: DashMap<i64, tl::enums::InputGroupCall>,
    ntg_to_chat: Arc<DashMap<i64, i64>>,
    pending_connects: Arc<DashMap<i64, oneshot::Sender<std::result::Result<(), String>>>>,
    streams: DashMap<i64, Arc<StreamControl>>,
    prejoined_calls: DashMap<i64, (std::time::Instant, bool)>,
    chat_locks: DashMap<i64, Arc<tokio::sync::Mutex<()>>>,
    events_tx: broadcast::Sender<DirectVcEvent>,
}

impl DirectVcEngine {
    /// Initializes a shared `NTgCalls` controller and registers global connection + EOF callbacks.
    pub fn new(client: Client) -> Self {
        let pending_connects: Arc<DashMap<i64, oneshot::Sender<std::result::Result<(), String>>>> =
            Arc::new(DashMap::new());
        let ntg_to_chat: Arc<DashMap<i64, i64>> = Arc::new(DashMap::new());
        let (events_tx, _) = broadcast::channel(256);
        let ntg = NtgHandle::spawn(
            Arc::clone(&pending_connects),
            Arc::clone(&ntg_to_chat),
            events_tx.clone(),
        );

        Self {
            client,
            ntg,
            channel_cache: DashMap::new(),
            call_cache: DashMap::new(),
            active_calls: DashMap::new(),
            ntg_to_chat,
            pending_connects,
            streams: DashMap::new(),
            prejoined_calls: DashMap::new(),
            chat_locks: DashMap::new(),
            events_tx,
        }
    }

    fn chat_lock(&self, chat_id: i64) -> Arc<tokio::sync::Mutex<()>> {
        self.chat_locks
            .entry(chat_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<DirectVcEvent> {
        self.events_tx.subscribe()
    }

    /// Speculatively connects WebRTC DTLS to `chat_id` concurrently with track search/resolve
    /// so `join_and_play` sees `0ms` MTProto + DTLS handshake overhead when playback starts.
    pub async fn prejoin_call(&self, chat_id: i64, is_video: bool) -> Result<()> {
        let lock = self.chat_lock(chat_id);
        let _guard = lock.lock().await;
        if self.active_calls.contains_key(&chat_id) {
            self.cleanup_local_ntg(chat_id).await;
        }
        self.connect_call_internal(chat_id, is_video).await?;
        self.prejoined_calls
            .insert(chat_id, (std::time::Instant::now(), is_video));
        Ok(())
    }

    pub async fn abort_prejoin(&self, chat_id: i64) {
        if self.prejoined_calls.remove(&chat_id).is_some() {
            let _ = self.leave(chat_id).await;
        }
    }

    async fn connect_call_internal(
        &self,
        chat_id: i64,
        is_video: bool,
    ) -> Result<(i64, tl::enums::InputGroupCall, u128, u128, u128)> {
        let t_start = std::time::Instant::now();
        let ntg_id = ntg_chat_id(chat_id);
        self.ntg_to_chat.insert(ntg_id, chat_id);
        self.cancel_stream_task(chat_id);

        let (call_res, params_res) =
            tokio::join!(self.resolve_call_cached(chat_id), self.create_call_clean(ntg_id));
        let mut call = call_res?;
        let params = params_res?;
        let call_ms = t_start.elapsed().as_millis();

        let t_join = std::time::Instant::now();
        let transport_json =
            match join_group_call(&self.client, call.clone(), &params, is_video).await {
                Ok(t) => t,
                Err(e) => {
                    let msg = e.to_string();
                    if is_stale_call_error(&msg) {
                        self.invalidate_chat_cache(chat_id);
                        call = match self.resolve_call_cached(chat_id).await {
                            Ok(c) => c,
                            Err(e2) => {
                                let _ = self.ntg.stop(ntg_id).await;
                                return Err(e2);
                            }
                        };
                        match join_group_call(&self.client, call.clone(), &params, is_video).await {
                            Ok(t) => t,
                            Err(e2) => {
                                let _ = self.ntg.stop(ntg_id).await;
                                return Err(e2);
                            }
                        }
                    } else {
                        let _ = self.ntg.stop(ntg_id).await;
                        return Err(e);
                    }
                }
            };
        let join_rpc_ms = t_join.elapsed().as_millis();

        let t_dtls = std::time::Instant::now();
        let (conn_tx, conn_rx) = oneshot::channel();
        self.pending_connects.insert(ntg_id, conn_tx);

        if let Err(e) = self.ntg.connect(ntg_id, transport_json, false).await {
            self.pending_connects.remove(&ntg_id);
            let _ = self.ntg.stop(ntg_id).await;
            return Err(anyhow!("ntgcalls connect failed: {e}"));
        }

        match tokio::time::timeout(CONNECT_TIMEOUT, conn_rx).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(reason))) => {
                let _ = self.ntg.stop(ntg_id).await;
                return Err(anyhow!("WebRTC handshake failed: {reason}"));
            }
            Ok(Err(_)) => {
                let _ = self.ntg.stop(ntg_id).await;
                return Err(anyhow!("WebRTC connection waiter dropped"));
            }
            Err(_) => {
                self.pending_connects.remove(&ntg_id);
                let _ = self.ntg.stop(ntg_id).await;
                return Err(anyhow!("WebRTC DTLS handshake timed out"));
            }
        }
        let dtls_ms = t_dtls.elapsed().as_millis();

        self.active_calls.insert(chat_id, call.clone());
        self.call_cache.insert(chat_id, call.clone());

        let client_clone = self.client.clone();
        let call_clone = call.clone();
        tokio::spawn(async move {
            let _ = edit_self_muted(&client_clone, call_clone, false, !is_video).await;
        });

        Ok((ntg_id, call, call_ms, join_rpc_ms, dtls_ms))
    }

    /// Joins (or creates) the group call for `chat_id` and immediately starts streaming.
    pub async fn join_and_play(&self, chat_id: i64, input: DirectStreamInput) -> Result<()> {
        let is_video = input.is_video();
        let ntg_id = ntg_chat_id(chat_id);
        let prep_task = tokio::spawn(prepare_media(input));

        let lock = self.chat_lock(chat_id);
        let _guard = lock.lock().await;

        let reusable = self
            .prejoined_calls
            .remove(&chat_id)
            .map(|(_, (ts, pv))| {
                pv == is_video
                    && ts.elapsed() < Duration::from_secs(20)
                    && self.active_calls.contains_key(&chat_id)
            })
            .unwrap_or(false);

        let (call_ms, join_rpc_ms, dtls_ms) = if reusable {
            (0, 0, 0)
        } else {
            match self.connect_call_internal(chat_id, is_video).await {
                Ok((_, _, c, j, d)) => (c, j, d),
                Err(e) => {
                    prep_task.abort();
                    return Err(e);
                }
            }
        };

        let t_media = std::time::Instant::now();
        let prepared = match prep_task.await {
            Ok(p) => p,
            Err(e) => {
                self.cleanup_local_ntg(chat_id).await;
                return Err(anyhow!("media prep panicked: {e}"));
            }
        };
        if let Err(e) = self.start_prepared_media(chat_id, ntg_id, prepared).await {
            self.cleanup_local_ntg(chat_id).await;
            return Err(e);
        }
        let media_ms = t_media.elapsed().as_millis();
        info!(
            "DIRECTVC TIMING chat={chat_id} prejoined={reusable} call_ms={call_ms} join_rpc_ms={join_rpc_ms} dtls_ms={dtls_ms} media_wait_ms={media_ms}"
        );

        Ok(())
    }

    /// Switches the outgoing audio/video source seamlessly on an already-joined call.
    pub async fn switch_stream(&self, chat_id: i64, input: DirectStreamInput) -> Result<()> {
        let ntg_id = ntg_chat_id(chat_id);
        self.ntg_to_chat.insert(ntg_id, chat_id);
        self.cancel_stream_task(chat_id);

        let prepared = prepare_media(input).await;
        self.start_prepared_media(chat_id, ntg_id, prepared).await
    }

    pub async fn pause(&self, chat_id: i64) -> Result<()> {
        if let Some(ctrl) = self.streams.get(&chat_id) {
            ctrl.set_paused(true);
        }
        self.ntg
            .pause(ntg_chat_id(chat_id))
            .await
            .map_err(|e| anyhow!("ntgcalls pause failed: {e}"))?;
        Ok(())
    }

    pub async fn resume(&self, chat_id: i64) -> Result<()> {
        if let Some(ctrl) = self.streams.get(&chat_id) {
            ctrl.set_paused(false);
        }
        self.ntg
            .resume(ntg_chat_id(chat_id))
            .await
            .map_err(|e| anyhow!("ntgcalls resume failed: {e}"))?;
        Ok(())
    }

    pub async fn mute(&self, chat_id: i64, muted: bool) -> Result<()> {
        let ntg_id = ntg_chat_id(chat_id);
        if muted {
            self.ntg
                .mute(ntg_id)
                .await
                .map_err(|e| anyhow!("ntgcalls mute failed: {e}"))?;
        } else {
            self.ntg
                .unmute(ntg_id)
                .await
                .map_err(|e| anyhow!("ntgcalls unmute failed: {e}"))?;
        }
        if let Some(call) = self.active_calls.get(&chat_id).map(|v| v.clone()) {
            let client = self.client.clone();
            tokio::spawn(async move {
                let _ = edit_self_muted(&client, call, muted, true).await;
            });
        }
        Ok(())
    }

    pub async fn leave(&self, chat_id: i64) -> Result<()> {
        let call = self.cleanup_local_ntg(chat_id).await;
        if let Some(call) = call {
            let _ = leave_group_call(&self.client, call).await;
        }
        Ok(())
    }

    async fn cleanup_local_ntg(&self, chat_id: i64) -> Option<tl::enums::InputGroupCall> {
        self.prejoined_calls.remove(&chat_id);
        let ntg_id = ntg_chat_id(chat_id);
        self.cancel_stream_task(chat_id);
        let _ = self.ntg.stop(ntg_id).await;
        self.active_calls.remove(&chat_id).map(|(_, call)| call)
    }

    pub async fn participant_count(&self, chat_id: i64) -> Option<usize> {
        let call = self
            .active_calls
            .get(&chat_id)
            .map(|v| v.clone())
            .or_else(|| self.call_cache.get(&chat_id).map(|v| v.clone()))?;
        match get_group_participants(&self.client, call).await {
            Ok(count) => Some(count),
            Err(e) => {
                if is_stale_call_error(&e.to_string()) {
                    self.invalidate_chat_cache(chat_id);
                }
                None
            }
        }
    }

    pub fn invalidate_chat_cache(&self, chat_id: i64) {
        self.call_cache.remove(&chat_id);
        self.channel_cache.remove(&chat_id);
        self.active_calls.remove(&chat_id);
    }

    fn cancel_stream_task(&self, chat_id: i64) {
        if let Some((_, ctrl)) = self.streams.remove(&chat_id) {
            ctrl.cancel();
        }
    }

    async fn create_call_clean(&self, ntg_id: i64) -> Result<String> {
        match self.ntg.create_call(ntg_id).await {
            Ok(p) => Ok(p),
            Err(e) => {
                let msg = e.to_string();
                if is_already_joined_or_missing_ntg(&msg) {
                    let _ = self.ntg.stop(ntg_id).await;
                    self.ntg
                        .create_call(ntg_id)
                        .await
                        .map_err(|e2| anyhow!("ntgcalls create_call retry failed: {e2}"))
                } else {
                    Err(anyhow!("ntgcalls create_call failed: {msg}"))
                }
            }
        }
    }

    async fn resolve_channel_access_hash(&self, chat_id: i64) -> Result<(i64, i64)> {
        if let Some(cached) = self.channel_cache.get(&chat_id) {
            return Ok(*cached);
        }
        let channel_id = raw_channel_id(chat_id)
            .ok_or_else(|| anyhow!("Unsupported chat_id {chat_id} for supergroup channel lookup"))?;

        let resp = self
            .client
            .invoke(&tl::functions::channels::GetChannels {
                id: vec![tl::enums::InputChannel::InputChannel(
                    tl::types::InputChannel {
                        channel_id,
                        access_hash: 0,
                    },
                )],
            })
            .await
            .map_err(|e| anyhow!("channels.GetChannels({chat_id}) failed: {e}"))?;

        let chats = match resp {
            tl::enums::messages::Chats::Chats(c) => c.chats,
            tl::enums::messages::Chats::Slice(c) => c.chats,
        };
        let access_hash = chats
            .into_iter()
            .find_map(|c| match c {
                tl::enums::Chat::Channel(ch) if ch.id == channel_id => ch.access_hash,
                tl::enums::Chat::ChannelForbidden(ch) if ch.id == channel_id => Some(ch.access_hash),
                _ => None,
            })
            .ok_or_else(|| anyhow!("Could not resolve channel access_hash for {chat_id}"))?;

        self.channel_cache.insert(chat_id, (channel_id, access_hash));
        Ok((channel_id, access_hash))
    }

    async fn resolve_call_cached(&self, chat_id: i64) -> Result<tl::enums::InputGroupCall> {
        if let Some(cached) = self.call_cache.get(&chat_id) {
            return Ok(cached.clone());
        }

        let call = if let Some(_ch_id) = raw_channel_id(chat_id) {
            let (channel_id, access_hash) = self.resolve_channel_access_hash(chat_id).await?;
            let full = self
                .client
                .invoke(&tl::functions::channels::GetFullChannel {
                    channel: tl::enums::InputChannel::InputChannel(tl::types::InputChannel {
                        channel_id,
                        access_hash,
                    }),
                })
                .await
                .map_err(|e| anyhow!("channels.GetFullChannel({chat_id}) failed: {e}"))?;

            let tl::enums::messages::ChatFull::ChatFull(full) = full;
            let existing_call = match full.full_chat {
                tl::enums::ChatFull::ChannelFull(cf) => cf.call,
                tl::enums::ChatFull::ChatFull(cf) => cf.call,
                tl::enums::ChatFull::CommunityFull(_) => None,
            };

            match existing_call {
                Some(c) => c,
                None => {
                    create_group_call(
                        &self.client,
                        tl::enums::InputPeer::Channel(tl::types::InputPeerChannel {
                            channel_id,
                            access_hash,
                        }),
                    )
                    .await?
                }
            }
        } else {
            let basic_id = chat_id.abs();
            let full = self
                .client
                .invoke(&tl::functions::messages::GetFullChat { chat_id: basic_id })
                .await
                .map_err(|e| anyhow!("messages.GetFullChat({chat_id}) failed: {e}"))?;
            let tl::enums::messages::ChatFull::ChatFull(full) = full;
            let existing_call = match full.full_chat {
                tl::enums::ChatFull::ChatFull(cf) => cf.call,
                tl::enums::ChatFull::ChannelFull(cf) => cf.call,
                tl::enums::ChatFull::CommunityFull(_) => None,
            };
            match existing_call {
                Some(c) => c,
                None => {
                    create_group_call(
                        &self.client,
                        tl::enums::InputPeer::Chat(tl::types::InputPeerChat { chat_id: basic_id }),
                    )
                    .await?
                }
            }
        };

        self.call_cache.insert(chat_id, call.clone());
        Ok(call)
    }

    async fn start_prepared_media(
        &self,
        chat_id: i64,
        ntg_id: i64,
        prepared: PreparedMedia,
    ) -> Result<()> {
        match prepared {
            PreparedMedia::WebmOpus(mut demuxer) => {
                let channels = demuxer
                    .read_header()
                    .await
                    .map(|h| h.channels)
                    .unwrap_or(2);
                let media = external_opus_media(channels);
                self.ntg
                    .set_stream_sources(ntg_id, StreamMode::Capture, media)
                    .await
                    .map_err(|e| anyhow!("ntgcalls set_stream_sources(External) failed: {e}"))?;

                let ctrl = Arc::new(StreamControl::new());
                self.streams.insert(chat_id, Arc::clone(&ctrl));

                let ntg = self.ntg.clone();
                let events_tx = self.events_tx.clone();
                tokio::spawn(async move {
                    let frame_meta = FrameData {
                        absolute_capture_timestamp_ms: 0,
                        rotation: VideoRotation::VideoRotation0,
                        width: 0,
                        height: 0,
                        codec: Codec::Opus,
                        keyframe: false,
                    };
                    let mut next_deadline = tokio::time::Instant::now();
                    let mut jitter_prime = 5usize;
                    let mut natural_eof = false;

                    loop {
                        if ctrl.cancel.is_cancelled() {
                            break;
                        }
                        if ctrl.paused.load(Ordering::Acquire) {
                            let notified = ctrl.pause_notify.notified();
                            tokio::pin!(notified);
                            if ctrl.paused.load(Ordering::Acquire) && !ctrl.cancel.is_cancelled() {
                                tokio::select! {
                                    _ = &mut notified => {}
                                    _ = ctrl.cancel.cancelled() => break,
                                }
                            }
                            next_deadline = tokio::time::Instant::now();
                            continue;
                        }

                        let next_pkt = tokio::select! {
                            res = demuxer.next_packet() => res,
                            _ = ctrl.cancel.cancelled() => break,
                        };
                        match next_pkt {
                            Ok(Some(pkt)) => {
                                if let Err(e) = ntg
                                    .send_external_frame(
                                        ntg_id,
                                        StreamDevice::Microphone,
                                        pkt.data,
                                        frame_meta.clone(),
                                    )
                                    .await
                                {
                                    debug!("External Opus frame write ended for chat {chat_id}: {e}");
                                    break;
                                }
                                next_deadline += pkt.duration;
                                if jitter_prime > 0 {
                                    jitter_prime -= 1;
                                    continue;
                                }
                                let now = tokio::time::Instant::now();
                                if next_deadline > now {
                                    tokio::select! {
                                        _ = tokio::time::sleep_until(next_deadline) => {}
                                        _ = ctrl.cancel.cancelled() => break,
                                    }
                                } else if now.duration_since(next_deadline) > Duration::from_millis(200) {
                                    next_deadline = now;
                                }
                            }
                            Ok(None) => {
                                natural_eof = true;
                                break;
                            }
                            Err(e) => {
                                warn!("WebM/Opus demux error for chat {chat_id}: {e}");
                                natural_eof = true;
                                break;
                            }
                        }
                    }

                    if natural_eof && !ctrl.cancel.is_cancelled() {
                        tokio::select! {
                            _ = tokio::time::sleep(DRAIN_AFTER_EOF) => {
                                if !ctrl.cancel.is_cancelled() {
                                    let _ = events_tx.send(DirectVcEvent::StreamEnded {
                                        chat_id,
                                        is_video: false,
                                    });
                                }
                            }
                            _ = ctrl.cancel.cancelled() => {}
                        }
                    }
                });
                info!("⚡ Direct External WebM/Opus stream active in chat {chat_id} (zero ffmpeg/ffprobe)");
                Ok(())
            }
            PreparedMedia::Shell { media, is_video } => {
                self.ntg
                    .set_stream_sources(ntg_id, StreamMode::Capture, media)
                    .await
                    .map_err(|e| anyhow!("ntgcalls set_stream_sources failed: {e}"))?;
                debug!(
                    "Direct NTgCalls Shell/File stream active in chat {chat_id} (video={is_video})"
                );
                Ok(())
            }
        }
    }
}

impl DirectStreamInput {
    fn is_video(&self) -> bool {
        match self {
            Self::Prebuf { is_video, .. } | Self::Direct { is_video, .. } => *is_video,
        }
    }
}

fn external_opus_media(_channels: u8) -> MediaDescription {
    MediaDescription {
        microphone: Some(AudioDescription {
            media_source: MediaSource::External,
            sample_rate: 48_000,
            channel_count: 2,
            input: String::new(),
            keep_open: true,
            bitrate: None,
            format: Some(Format::Ogg),
            max_delay_ms: None,
        }),
        speaker: None,
        camera: None,
        screen: None,
    }
}

async fn prepare_media(input: DirectStreamInput) -> PreparedMedia {
    match input {
        DirectStreamInput::Prebuf {
            prebuf_url,
            hub,
            is_video,
            offset_secs,
        } => {
            if !is_video && offset_secs == 0 {
                if let Some(reader) = hub.subscribe_reader(&prebuf_url) {
                    let mut demux = WebmOpusDemuxer::new(reader);
                    match demux.read_header().await {
                        Ok(_) => return PreparedMedia::WebmOpus(demux),
                        Err(DemuxError::NotWebmOpus(reason)) => {
                            debug!("Direct demux fell back to ffmpeg Shell ({reason})");
                        }
                        Err(e) => {
                            debug!("Direct demux header failed ({e}); falling back to ffmpeg Shell");
                        }
                    }
                }
            }
            PreparedMedia::Shell {
                media: build_shell_or_file_media(&prebuf_url, is_video, offset_secs),
                is_video,
            }
        }
        DirectStreamInput::Direct {
            source,
            is_video,
            offset_secs,
        } => PreparedMedia::Shell {
            media: build_shell_or_file_media(&source, is_video, offset_secs),
            is_video,
        },
    }
}

fn quote_shell(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

fn build_shell_or_file_media(source: &str, is_video: bool, offset_secs: u64) -> MediaDescription {
    let is_local = Path::new(source).exists();
    if is_local && !is_video && offset_secs == 0 {
        return MediaDescription {
            microphone: Some(AudioDescription {
                media_source: MediaSource::File,
                sample_rate: 48_000,
                channel_count: 2,
                input: source.to_string(),
                keep_open: false,
                bitrate: Some(96_000),
                format: Some(Format::Auto),
                max_delay_ms: None,
            }),
            speaker: None,
            camera: None,
            screen: None,
        };
    }

    let ss_flag = if offset_secs > 0 {
        format!("-ss {offset_secs} ")
    } else {
        String::new()
    };
    let net_flags = if is_local || source.starts_with("http://127.0.0.1:") {
        String::new()
    } else {
        format!("{SHELL_RECONNECT} -probesize 32768 -analyzeduration 0 -fflags +nobuffer ")
    };
    let quoted = quote_shell(source);

    let low = source.to_ascii_lowercase();
    let is_opus = !is_video
        && (low.contains("itag=251")
            || low.contains("itag=250")
            || low.contains("itag=249")
            || low.contains("audio%2fwebm")
            || low.contains(".opus")
            || low.contains(".ogg")
            || low.contains(".webm"));
    let (fmt, audio_cmd) = if is_opus {
        (
            Format::Ogg,
            format!("ffmpeg -v error {ss_flag}{net_flags}-i {quoted} -vn -c:a copy -f ogg pipe:1"),
        )
    } else {
        (
            Format::Pcm,
            format!(
                "ffmpeg -v error {ss_flag}{net_flags}-i {quoted} -vn -f s16le -ar 48000 -ac 2 pipe:1"
            ),
        )
    };

    let microphone = Some(AudioDescription {
        media_source: MediaSource::Shell,
        sample_rate: 48_000,
        channel_count: 2,
        input: audio_cmd,
        keep_open: false,
        bitrate: Some(128_000),
        format: Some(fmt),
        max_delay_ms: None,
    });

    let camera = if is_video {
        Some(VideoDescription {
            media_source: MediaSource::Shell,
            width: 1280,
            height: 720,
            fps: 30,
            // Avoid parentheses in pad filter: NTgCalls rejects (, ), &, |, ;, <, >, {, } in Shell commands.
            input: format!(
                "ffmpeg -v error {ss_flag}{net_flags}-i {quoted} -an -f rawvideo -pix_fmt yuv420p -vf scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:-1:-1:color=black,fps=30 pipe:1"
            ),
            keep_open: false,
            format: Some(Format::I420),
        })
    } else {
        None
    };

    MediaDescription {
        microphone,
        speaker: None,
        camera,
        screen: None,
    }
}

fn rand_i32() -> i32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(1);
    (nanos as i32) & 0x7FFF_FFFF
}

async fn create_group_call(
    client: &Client,
    peer: tl::enums::InputPeer,
) -> Result<tl::enums::InputGroupCall> {
    let updates = client
        .invoke(&tl::functions::phone::CreateGroupCall {
            rtmp_stream: false,
            peer,
            random_id: rand_i32(),
            schedule_date: None,
            title: None,
        })
        .await
        .map_err(|e| anyhow!("phone.CreateGroupCall failed: {e}"))?;

    extract_input_group_call(updates)
        .ok_or_else(|| anyhow!("Created group call missing UpdateGroupCall in Updates"))
}

fn extract_input_group_call(updates: tl::enums::Updates) -> Option<tl::enums::InputGroupCall> {
    let list = match updates {
        tl::enums::Updates::Updates(u) => u.updates,
        tl::enums::Updates::Combined(u) => u.updates,
        tl::enums::Updates::UpdateShort(u) => vec![u.update],
        _ => return None,
    };
    for upd in list {
        if let tl::enums::Update::GroupCall(gc) = upd {
            if let tl::enums::GroupCall::GroupCall(c) = gc.call {
                return Some(tl::enums::InputGroupCall::InputGroupCall(
                    tl::types::InputGroupCall {
                        id: c.id,
                        access_hash: c.access_hash,
                    },
                ));
            }
        }
    }
    None
}

async fn join_group_call(
    client: &Client,
    call: tl::enums::InputGroupCall,
    params_json: &str,
    is_video: bool,
) -> Result<String> {
    let updates = client
        .invoke(&tl::functions::phone::JoinGroupCall {
            muted: false,
            video_stopped: !is_video,
            call,
            join_as: tl::enums::InputPeer::PeerSelf,
            invite_hash: None,
            public_key: None,
            block: None,
            params: tl::enums::DataJson::DataJson(tl::types::DataJson {
                data: params_json.to_string(),
            }),
        })
        .await
        .map_err(|e| anyhow!("phone.JoinGroupCall failed: {e}"))?;

    extract_transport_json(updates)
        .ok_or_else(|| anyhow!("JoinGroupCall response missing UpdateGroupCallConnection"))
}

fn extract_transport_json(updates: tl::enums::Updates) -> Option<String> {
    let list = match updates {
        tl::enums::Updates::Updates(u) => u.updates,
        tl::enums::Updates::Combined(u) => u.updates,
        tl::enums::Updates::UpdateShort(u) => vec![u.update],
        _ => return None,
    };
    for upd in list {
        if let tl::enums::Update::GroupCallConnection(conn) = upd {
            let tl::enums::DataJson::DataJson(json) = conn.params;
            return Some(json.data);
        }
    }
    None
}

async fn edit_self_muted(
    client: &Client,
    call: tl::enums::InputGroupCall,
    muted: bool,
    video_stopped: bool,
) -> Result<()> {
    let _ = client
        .invoke(&tl::functions::phone::EditGroupCallParticipant {
            call,
            participant: tl::enums::InputPeer::PeerSelf,
            muted: Some(muted),
            volume: None,
            raise_hand: None,
            video_stopped: Some(video_stopped),
            video_paused: None,
            presentation_paused: None,
        })
        .await
        .map_err(|e| anyhow!("phone.EditGroupCallParticipant failed: {e}"))?;
    Ok(())
}

async fn leave_group_call(client: &Client, call: tl::enums::InputGroupCall) -> Result<()> {
    let _ = client
        .invoke(&tl::functions::phone::LeaveGroupCall { call, source: 0 })
        .await
        .map_err(|e| anyhow!("phone.LeaveGroupCall failed: {e}"))?;
    Ok(())
}

async fn get_group_participants(
    client: &Client,
    call: tl::enums::InputGroupCall,
) -> Result<usize> {
    let resp = client
        .invoke(&tl::functions::phone::GetGroupParticipants {
            call,
            ids: vec![],
            sources: vec![],
            offset: String::new(),
            limit: 100,
        })
        .await
        .map_err(|e| anyhow!("phone.GetGroupParticipants failed: {e}"))?;
    let tl::enums::phone::GroupParticipants::GroupParticipants(p) = resp;
    Ok(p.count as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ntg_chat_id_strips_supergroup_prefix() {
        assert_eq!(ntg_chat_id(-1001234567890), 1234567890);
        assert_eq!(ntg_chat_id(-123456), 123456);
    }

    #[tokio::test]
    async fn ntgcalls_accepts_external_opus_audio_description() {
        let pending = Arc::new(DashMap::new());
        let reverse = Arc::new(DashMap::new());
        let (etx, _) = broadcast::channel(8);
        let ntg = NtgHandle::spawn(pending, reverse, etx);
        let params = ntg.create_call(987654321).await.expect("create_call");
        assert!(!params.is_empty());
        let media = external_opus_media(2);
        // Verify C++ NTgCalls accepts MediaSource::External + Format::Ogg without error!
        ntg.set_stream_sources(987654321, StreamMode::Capture, media)
            .await
            .expect("NTgCalls rejected External+Ogg AudioDescription");
        let _ = ntg.stop(987654321).await;
    }

    #[test]
    fn recognizes_ntgcalls_duplicate_connection_error() {
        assert!(is_already_joined_or_missing_ntg(
            "ConnectionError: Connection cannot be initialized more than once."
        ));
    }

    #[test]
    fn shell_video_commands_have_no_ntgcalls_forbidden_chars() {
        let media = build_shell_or_file_media("http://127.0.0.1:41234/s/1.mp4", true, 0);
        let forbidden = ['\n', '|', '&', ';', '<', '>', '(', ')', '{', '}'];
        let mic = media.microphone.expect("microphone");
        let cam = media.camera.expect("camera");
        assert!(
            !mic.input.chars().any(|c| forbidden.contains(&c)),
            "forbidden char in mic cmd: {}",
            mic.input
        );
        assert!(
            !cam.input.chars().any(|c| forbidden.contains(&c)),
            "forbidden char in cam cmd: {}",
            cam.input
        );
    }

    #[tokio::test]
    async fn ntg_handle_can_recreate_call_after_duplicate() {
        let pending = Arc::new(DashMap::new());
        let reverse = Arc::new(DashMap::new());
        let (etx, _) = broadcast::channel(8);
        let ntg = NtgHandle::spawn(pending, reverse, etx);
        let _ = ntg.create_call(555111).await.expect("first create_call");
        let err = ntg.create_call(555111).await.unwrap_err().to_string();
        assert!(is_already_joined_or_missing_ntg(&err), "got: {err}");
        let _ = ntg.stop(555111).await;
        let params2 = ntg
            .create_call(555111)
            .await
            .expect("second create_call after stop");
        assert!(!params2.is_empty());
        let _ = ntg.stop(555111).await;
    }
}

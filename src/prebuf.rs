//! Local loopback RAM pre-buffer HTTP bridge for ultra-fast VC join.
//!
//! Starts fetching the direct Google audio URL (with automatic fallback to the
//! fallback stream proxy on HTTP 403/410) **concurrently while NTgCalls performs
//! its Telegram MTProto + WebRTC DTLS handshake**. By the time `ffmpeg` opens
//! `http://127.0.0.1:<port>/s/<id>`, the header and opening frames are already in RAM.

use bytes::Bytes;
use dashmap::DashMap;
use futures::StreamExt;
use reqwest::header::USER_AGENT;
use reqwest::Client;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify, OnceCell};
use tracing::{debug, info, warn};

const BROWSER_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36";

struct PrebufEntry {
    chunks: Mutex<Vec<Bytes>>,
    done: AtomicBool,
    failed: AtomicBool,
    notify: Notify,
}

impl PrebufEntry {
    fn new() -> Self {
        Self {
            chunks: Mutex::new(Vec::with_capacity(64)),
            done: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }
}

#[derive(Clone)]
pub struct PrebufHub {
    port: Arc<OnceCell<u16>>,
    next_id: Arc<AtomicU64>,
    streams: Arc<DashMap<String, Arc<PrebufEntry>>>,
    blocked_cdn_ips: Arc<DashMap<String, Instant>>,
    client: Client,
}

impl Default for PrebufHub {
    fn default() -> Self {
        Self::new()
    }
}

impl PrebufHub {
    pub fn new() -> Self {
        let client = Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(6))
            .timeout(Duration::from_secs(300))
            .pool_max_idle_per_host(16)
            .build()
            .expect("prebuf reqwest client");
        Self {
            port: Arc::new(OnceCell::new()),
            next_id: Arc::new(AtomicU64::new(1)),
            streams: Arc::new(DashMap::new()),
            blocked_cdn_ips: Arc::new(DashMap::new()),
            client,
        }
    }

    pub async fn ensure_started(&self) -> Option<u16> {
        let port = self
            .port
            .get_or_try_init(|| async {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let local_port = listener.local_addr()?.port();
                let streams = Arc::clone(&self.streams);
                tokio::spawn(async move {
                    loop {
                        match listener.accept().await {
                            Ok((sock, _)) => {
                                let _ = sock.set_nodelay(true);
                                let map = Arc::clone(&streams);
                                tokio::spawn(async move {
                                    serve_conn(sock, map).await;
                                });
                            }
                            Err(_) => break,
                        }
                    }
                });
                Ok::<u16, std::io::Error>(local_port)
            })
            .await
            .ok()?;
        Some(*port)
    }

    /// Spawn parallel prefetch immediately and return a loopback HTTP URL for `ffmpeg`.
    pub async fn start_stream(
        &self,
        primary_url: String,
        fallback_url: Option<String>,
    ) -> Option<String> {
        let port = self.ensure_started().await?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed).to_string();
        let entry = Arc::new(PrebufEntry::new());
        self.streams.insert(id.clone(), Arc::clone(&entry));

        let low = primary_url.to_ascii_lowercase();
        let is_opus = low.contains("itag=251")
            || low.contains("itag=250")
            || low.contains("itag=249")
            || low.contains("audio%2fwebm")
            || low.contains(".opus")
            || low.contains(".ogg")
            || low.contains(".webm");
        let is_mp4 = low.contains("itag=18")
            || low.contains("itag=22")
            || low.contains("video%2fmp4")
            || low.contains("audio%2fmp4")
            || low.contains(".mp4");
        let suffix = if is_opus {
            ".webm"
        } else if is_mp4 {
            ".mp4"
        } else {
            ".bin"
        };

        let client = self.client.clone();
        let map_cleanup = Arc::clone(&self.streams);
        let blocked_ips = Arc::clone(&self.blocked_cdn_ips);
        let id_cleanup = id.clone();
        tokio::spawn(async move {
            let ok = fetch_with_fallback(
                &client,
                &primary_url,
                fallback_url.as_deref(),
                &entry,
                &blocked_ips,
            )
            .await;
            if !ok {
                entry.failed.store(true, Ordering::Release);
            }
            entry.done.store(true, Ordering::Release);
            entry.notify.notify_waiters();

            // Safety TTL cleanup in case caller never connected
            tokio::time::sleep(Duration::from_secs(120)).await;
            map_cleanup.remove(&id_cleanup);
        });

        Some(format!("http://127.0.0.1:{port}/s/{id}{suffix}"))
    }
}

fn parse_clen(url: &str) -> Option<u64> {
    let query = url.split_once('?')?.1;
    for pair in query.split('&') {
        if let Some(val) = pair.strip_prefix("clen=") {
            if let Ok(len) = val.parse::<u64>() {
                if len > 0 {
                    return Some(len);
                }
            }
        }
    }
    None
}

fn parse_content_range_total(header: Option<&str>) -> Option<u64> {
    let total = header?.split('/').nth(1)?.trim();
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok().filter(|&n| n > 0)
}

const CHUNK_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const PARALLEL_HEAD_END: u64 = 262_143; // 256 KB instant head chunk
const PARALLEL_TAIL_SPAN: u64 = 512 * 1024; // 512 KB per parallel worker

struct OpenedStream {
    stream: futures::stream::BoxStream<'static, reqwest::Result<Bytes>>,
    first: Bytes,
    is_partial: bool,
    content_range_total: Option<u64>,
}

async fn open_range_stream(
    client: &Client,
    url: &str,
    start: u64,
    end: Option<u64>,
) -> Result<OpenedStream, String> {
    let mut req = client.get(url).header(USER_AGENT, BROWSER_UA);
    if start > 0 || end.is_some() {
        let range_hdr = match end {
            Some(e) => format!("bytes={start}-{e}"),
            None => format!("bytes={start}-"),
        };
        req = req.header(reqwest::header::RANGE, range_hdr);
    }
    let resp = tokio::time::timeout(Duration::from_secs(8), req.send())
        .await
        .map_err(|_| "connect/header timeout".to_string())?
        .map_err(|e| e.to_string())?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    let is_partial = status == reqwest::StatusCode::PARTIAL_CONTENT;
    if start > 0 && !is_partial {
        return Err(format!(
            "expected 206 partial content from offset {start}, got HTTP {status}"
        ));
    }
    let content_range_total = resp
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_content_range_total(Some(s)));

    let mut stream = Box::pin(resp.bytes_stream());
    loop {
        match tokio::time::timeout(CHUNK_IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(bytes))) if !bytes.is_empty() => {
                return Ok(OpenedStream {
                    stream,
                    first: bytes,
                    is_partial,
                    content_range_total,
                });
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => return Err(e.to_string()),
            Ok(None) => return Err("empty upstream body".into()),
            Err(_) => return Err("first-byte idle timeout".into()),
        }
    }
}

async fn pump_stream(
    mut stream: futures::stream::BoxStream<'static, reqwest::Result<Bytes>>,
    first_chunk: Bytes,
    entry: &PrebufEntry,
    bytes_pushed: &mut u64,
    max_total_bytes: Option<u64>,
) -> Result<(), String> {
    let first = match max_total_bytes {
        Some(limit) => {
            let rem = limit.saturating_sub(*bytes_pushed) as usize;
            if rem == 0 {
                return Ok(());
            }
            if first_chunk.len() > rem {
                first_chunk.slice(..rem)
            } else {
                first_chunk
            }
        }
        None => first_chunk,
    };
    *bytes_pushed += first.len() as u64;
    entry.chunks.lock().await.push(first);
    entry.notify.notify_waiters();
    if let Some(limit) = max_total_bytes {
        if *bytes_pushed >= limit {
            return Ok(());
        }
    }

    loop {
        match tokio::time::timeout(CHUNK_IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(bytes))) if !bytes.is_empty() => {
                let piece = match max_total_bytes {
                    Some(limit) => {
                        let rem = limit.saturating_sub(*bytes_pushed) as usize;
                        if rem == 0 {
                            return Ok(());
                        }
                        if bytes.len() > rem {
                            bytes.slice(..rem)
                        } else {
                            bytes
                        }
                    }
                    None => bytes,
                };
                *bytes_pushed += piece.len() as u64;
                entry.chunks.lock().await.push(piece);
                entry.notify.notify_waiters();
                if let Some(limit) = max_total_bytes {
                    if *bytes_pushed >= limit {
                        return Ok(());
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => return Err(e.to_string()),
            Ok(None) => return Ok(()),
            Err(_) => return Err("upstream chunk read timed out".into()),
        }
    }
}

async fn pump_continuous_with_resume(
    client: &Client,
    primary: &str,
    fallback: Option<&str>,
    opened: OpenedStream,
    entry: &PrebufEntry,
) -> Result<u64, String> {
    let mut pushed = 0u64;
    let total_known = opened.content_range_total.or_else(|| parse_clen(primary));
    match pump_stream(opened.stream, opened.first, entry, &mut pushed, None).await {
        Ok(()) => {
            if let Some(expected) = total_known {
                if pushed >= expected {
                    return Ok(pushed);
                }
            } else {
                return Ok(pushed);
            }
        }
        Err(e) => {
            warn!("Prebuf continuous stream interrupted after {pushed} bytes ({e}); resuming via Range");
        }
    }

    for attempt in 0..4usize {
        if let Some(expected) = total_known {
            if pushed >= expected {
                return Ok(pushed);
            }
        }
        let candidates: Vec<&str> = if attempt % 2 == 0 {
            fallback
                .into_iter()
                .filter(|f| *f != primary)
                .chain(std::iter::once(primary))
                .collect()
        } else {
            std::iter::once(primary)
                .chain(fallback.into_iter().filter(|f| *f != primary))
                .collect()
        };
        let mut progressed = false;
        for candidate in candidates {
            if let Ok(resumed) = open_range_stream(client, candidate, pushed, None).await {
                let before = pushed;
                match pump_stream(resumed.stream, resumed.first, entry, &mut pushed, None).await {
                    Ok(()) => {
                        if let Some(expected) = total_known {
                            if pushed >= expected {
                                return Ok(pushed);
                            }
                            if pushed > before {
                                progressed = true;
                                break;
                            }
                        } else {
                            return Ok(pushed);
                        }
                    }
                    Err(e) => {
                        warn!("Prebuf Range resume from {before} failed at {pushed} ({e})");
                        if pushed > before {
                            progressed = true;
                            break;
                        }
                    }
                }
            }
        }
        if !progressed {
            break;
        }
    }
    Err(format!("stream ended short at {pushed} bytes"))
}

/// Fetches exact `[start..=end]` byte range, automatically resuming short reads via
/// `Range: bytes=<cur>-<end>` and failing over to `fallback` on HTTP 403/410/drops.
async fn fetch_exact_range(
    client: &Client,
    primary: &str,
    fallback: Option<&str>,
    start: u64,
    end: u64,
    blocked_cdn_ips: &DashMap<String, Instant>,
) -> Result<(Bytes, Option<u64>), String> {
    let expected = (end - start + 1) as usize;
    let mut buf = Vec::with_capacity(expected);
    let mut known_total: Option<u64> = None;
    let mut last_err = String::from("range fetch failed");
    let mut use_fallback_only = fallback.is_some()
        && extract_cdn_ip(primary)
            .and_then(|ip| blocked_cdn_ips.get(ip).map(|ts| ts.elapsed() < Duration::from_secs(300)))
            .unwrap_or(false);

    for attempt in 0..6usize {
        let cur = start + buf.len() as u64;
        if buf.len() >= expected {
            buf.truncate(expected);
            return Ok((Bytes::from(buf), known_total));
        }

        let target = if use_fallback_only || attempt >= 2 {
            fallback.unwrap_or(primary)
        } else {
            primary
        };

        let req = client
            .get(target)
            .header(USER_AGENT, BROWSER_UA)
            .header(reqwest::header::RANGE, format!("bytes={cur}-{end}"));

        match tokio::time::timeout(Duration::from_secs(8), req.send()).await {
            Ok(Ok(resp)) => {
                let status = resp.status();
                if status == reqwest::StatusCode::PARTIAL_CONTENT
                    || (cur == 0 && status == reqwest::StatusCode::OK)
                {
                    if let Some(t) = parse_content_range_total(
                        resp.headers()
                            .get(reqwest::header::CONTENT_RANGE)
                            .and_then(|v| v.to_str().ok()),
                    ) {
                        known_total = Some(t);
                    }
                    let mut stream = Box::pin(resp.bytes_stream());
                    loop {
                        match tokio::time::timeout(CHUNK_IDLE_TIMEOUT, stream.next()).await {
                            Ok(Some(Ok(chunk))) if !chunk.is_empty() => {
                                let rem = expected.saturating_sub(buf.len());
                                if chunk.len() >= rem {
                                    buf.extend_from_slice(&chunk[..rem]);
                                    return Ok((Bytes::from(buf), known_total));
                                }
                                buf.extend_from_slice(&chunk);
                            }
                            Ok(Some(Ok(_))) => {}
                            Ok(Some(Err(e))) => {
                                last_err =
                                    format!("chunk [{start}-{end}] read error at +{}: {e}", buf.len());
                                break;
                            }
                            Ok(None) => {
                                if let Some(total) = known_total {
                                    if start + buf.len() as u64 >= total {
                                        return Ok((Bytes::from(buf), known_total));
                                    }
                                }
                                last_err = format!(
                                    "chunk [{start}-{end}] closed short ({}/{expected} bytes)",
                                    buf.len()
                                );
                                break;
                            }
                            Err(_) => {
                                last_err = format!(
                                    "chunk [{start}-{end}] stalled at +{}/{expected}",
                                    buf.len()
                                );
                                break;
                            }
                        }
                    }
                } else {
                    let err_s = format!("HTTP {status}");
                    if target == primary {
                        record_blocked_ip(blocked_cdn_ips, primary, &err_s);
                        if (err_s.contains("403") || err_s.contains("410")) && fallback.is_some() {
                            use_fallback_only = true;
                        }
                    }
                    last_err = format!("chunk [{start}-{end}] -> {err_s}");
                }
            }
            Ok(Err(e)) => {
                last_err = format!("chunk [{start}-{end}] connect error: {e}");
            }
            Err(_) => {
                last_err = format!("chunk [{start}-{end}] request timeout");
            }
        }
    }

    Err(last_err)
}

async fn pump_head_exact(
    client: &Client,
    primary: &str,
    fallback: Option<&str>,
    opened: OpenedStream,
    expected_head_end: u64,
    entry: &PrebufEntry,
    blocked_cdn_ips: &DashMap<String, Instant>,
) -> Result<(u64, Option<u64>), String> {
    let mut known_total = opened.content_range_total;
    let target_len = known_total
        .map(|t| t.min(expected_head_end + 1))
        .unwrap_or(expected_head_end + 1);
    let mut pushed = 0u64;

    if let Err(e) =
        pump_stream(opened.stream, opened.first, entry, &mut pushed, Some(target_len)).await
    {
        warn!("Prebuf head stream interrupted at {pushed}/{target_len} bytes ({e}); filling remainder");
    }

    if pushed < target_len {
        let end = target_len - 1;
        let (rest, total_opt) =
            fetch_exact_range(client, primary, fallback, pushed, end, blocked_cdn_ips).await?;
        if total_opt.is_some() {
            known_total = total_opt;
        }
        pushed += rest.len() as u64;
        entry.chunks.lock().await.push(rest);
        entry.notify.notify_waiters();
    }

    Ok((pushed, known_total))
}

async fn pump_opened_with_parallel_tail(
    client: &Client,
    primary: &str,
    fallback: Option<&str>,
    source_label: &str,
    opened: OpenedStream,
    head_end: u64,
    total_clen: Option<u64>,
    entry: &PrebufEntry,
    blocked_cdn_ips: &Arc<DashMap<String, Instant>>,
) -> Result<(), String> {
    let t0 = Instant::now();
    let total_opt = opened.content_range_total.or(total_clen);
    if !opened.is_partial || total_opt.map(|t| t <= head_end + 1).unwrap_or(true) {
        let total = pump_continuous_with_resume(client, primary, fallback, opened, entry).await?;
        info!(
            "Prebuf continuous stream complete: src={source_label} bytes={total} elapsed_ms={}",
            t0.elapsed().as_millis()
        );
        return Ok(());
    }

    let total = total_opt.unwrap();
    let valid_fb = fallback.filter(|f| !f.is_empty() && *f != primary);
    let sem = Arc::new(tokio::sync::Semaphore::new(6));
    let mut handles = Vec::new();
    let mut start = head_end + 1;
    while start < total {
        let end = (start + PARALLEL_TAIL_SPAN - 1).min(total - 1);
        let c = client.clone();
        let u = primary.to_string();
        let fb_owned = valid_fb.map(str::to_string);
        let blocked = Arc::clone(blocked_cdn_ips);
        let s = Arc::clone(&sem);
        handles.push((
            start,
            end,
            tokio::spawn(async move {
                let _permit = s.acquire_owned().await.map_err(|_| "sem closed".to_string())?;
                fetch_exact_range(&c, &u, fb_owned.as_deref(), start, end, &blocked).await
            }),
        ));
        start = end + 1;
    }

    let (head_bytes, cr_total) = pump_head_exact(
        client,
        primary,
        valid_fb,
        opened,
        head_end,
        entry,
        blocked_cdn_ips,
    )
    .await?;

    let mut total_bytes = head_bytes;
    let tail_count = handles.len();
    let mut actual_eof_total = cr_total;
    for (chunk_start, chunk_end, h) in handles {
        if let Some(true_total) = actual_eof_total {
            if chunk_start >= true_total {
                continue;
            }
        }
        let (chunk, chunk_cr_total) = h
            .await
            .map_err(|e| format!("range task panicked: {e}"))??;
        if chunk_cr_total.is_some() {
            actual_eof_total = chunk_cr_total;
        }
        let expected_chunk = actual_eof_total
            .map(|t| (chunk_end.min(t.saturating_sub(1)).saturating_sub(chunk_start) + 1) as usize)
            .unwrap_or((chunk_end - chunk_start + 1) as usize);
        if chunk.len() != expected_chunk && actual_eof_total.is_none() {
            return Err(format!(
                "chunk [{chunk_start}-{chunk_end}] length mismatch: got {} expected {expected_chunk}",
                chunk.len()
            ));
        }
        total_bytes += chunk.len() as u64;
        entry.chunks.lock().await.push(chunk);
        entry.notify.notify_waiters();
    }

    info!(
        "Prebuf parallel stream complete: src={source_label} bytes={total_bytes} tail_chunks={tail_count} elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    Ok(())
}

async fn fetch_once(
    client: &Client,
    url: &str,
    source_label: &str,
    entry: &PrebufEntry,
    blocked_cdn_ips: &Arc<DashMap<String, Instant>>,
) -> Result<(), String> {
    let total_clen = parse_clen(url).filter(|&t| t > PARALLEL_HEAD_END + 1);
    let opened = open_range_stream(client, url, 0, Some(PARALLEL_HEAD_END)).await?;
    pump_opened_with_parallel_tail(
        client,
        url,
        None,
        source_label,
        opened,
        PARALLEL_HEAD_END,
        total_clen,
        entry,
        blocked_cdn_ips,
    )
    .await
}

fn extract_cdn_ip(url: &str) -> Option<&str> {
    url.split(['?', '&'])
        .find_map(|p| p.strip_prefix("ip="))
        .map(|v| v.split('&').next().unwrap_or(v))
        .filter(|v| !v.is_empty())
}

fn record_blocked_ip(blocked_cdn_ips: &DashMap<String, Instant>, primary: &str, err: &str) {
    if err.contains("403") || err.contains("410") {
        if let Some(cdn_ip) = extract_cdn_ip(primary) {
            if blocked_cdn_ips.len() > 256 {
                blocked_cdn_ips.clear();
            }
            blocked_cdn_ips.insert(cdn_ip.to_string(), Instant::now());
        }
    }
}

async fn fetch_with_fallback(
    client: &Client,
    primary: &str,
    fallback: Option<&str>,
    entry: &PrebufEntry,
    blocked_cdn_ips: &Arc<DashMap<String, Instant>>,
) -> bool {
    let valid_fb = fallback.filter(|f| !f.is_empty() && *f != primary);
    if let (Some(fb), Some(cdn_ip)) = (valid_fb, extract_cdn_ip(primary)) {
        if let Some(ts) = blocked_cdn_ips.get(cdn_ip) {
            if ts.elapsed() < Duration::from_secs(300) {
                debug!("Skipping known 403-locked CDN ip={cdn_ip}; starting parallel proxy stream immediately");
                return fetch_once(client, fb, "proxy", entry, blocked_cdn_ips).await.is_ok();
            }
        }
    }

    let Some(fb) = valid_fb else {
        return match fetch_once(client, primary, "primary", entry, blocked_cdn_ips).await {
            Ok(()) => true,
            Err(e) => {
                warn!("Prebuf fetch failed: {e}");
                false
            }
        };
    };

    let total_clen = parse_clen(primary).filter(|&t| t > PARALLEL_HEAD_END + 1);
    // Always request the 256 KB head Range on both direct Google CDN and proxy fallback so
    // whichever wins automatically runs 6-worker parallel 512 KB tail downloads via Content-Range.
    let head_range_opt = Some(PARALLEL_HEAD_END);

    // Prefer Google's direct CDN URL first; launch the proxy fallback hedge only if primary
    // fails or hasn't returned its first byte after 550ms (avoids dumping healthy cold handshakes).
    let mut primary_fut = Box::pin(open_range_stream(client, primary, 0, head_range_opt));
    let hedge_delay = tokio::time::sleep(Duration::from_millis(550));
    tokio::pin!(hedge_delay);

    let (winner, winner_url, fb_for_winner, winner_label): (
        Result<OpenedStream, String>,
        &str,
        Option<&str>,
        &str,
    ) = tokio::select! {
        res = &mut primary_fut => {
            match res {
                Ok(ok) => (Ok(ok), primary, Some(fb), "primary"),
                Err(e) => {
                    record_blocked_ip(blocked_cdn_ips, primary, &e);
                    warn!("Prebuf direct URL failed ({e}); switching to parallel fallback proxy");
                    (open_range_stream(client, fb, 0, head_range_opt).await, fb, None, "proxy")
                }
            }
        }
        _ = &mut hedge_delay => {
            let mut fb_fut = Box::pin(open_range_stream(client, fb, 0, head_range_opt));
            tokio::select! {
                res = &mut primary_fut => {
                    match res {
                        Ok(ok) => (Ok(ok), primary, Some(fb), "primary"),
                        Err(e) => {
                            record_blocked_ip(blocked_cdn_ips, primary, &e);
                            (fb_fut.await, fb, None, "proxy")
                        }
                    }
                }
                fb_res = &mut fb_fut => {
                    match fb_res {
                        Ok(ok) => {
                            debug!("Prebuf 550ms hedge: proxy delivered first byte faster than direct CDN");
                            (Ok(ok), fb, Some(primary), "proxy")
                        }
                        Err(_) => (primary_fut.await, primary, Some(fb), "primary"),
                    }
                }
            }
        }
    };

    match winner {
        Ok(opened) => {
            if let Err(e) = pump_opened_with_parallel_tail(
                client,
                winner_url,
                fb_for_winner,
                winner_label,
                opened,
                PARALLEL_HEAD_END,
                total_clen,
                entry,
                blocked_cdn_ips,
            )
            .await
            {
                warn!("Prebuf stream pump failed: {e}");
                false
            } else {
                true
            }
        }
        Err(e) => {
            warn!("Prebuf primary + fallback both failed: {e}");
            false
        }
    }
}

async fn serve_conn(sock: TcpStream, streams: Arc<DashMap<String, Arc<PrebufEntry>>>) {
    let (rd, mut wr) = sock.into_split();
    let mut reader = BufReader::new(rd);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
        return;
    }
    // Drain headers briefly
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }

    let path = req_line.split_whitespace().nth(1).unwrap_or("");
    let raw_id = path
        .trim_start_matches("/s/")
        .split(['.', '?'])
        .next()
        .unwrap_or("");
    let Some(entry) = streams.get(raw_id).map(|e| Arc::clone(e.value())) else {
        let _ = wr
            .write_all(b"HTTP/1.0 404 Not Found\r\nConnection: close\r\n\r\n")
            .await;
        return;
    };

    // Wait for first chunk or failure before writing HTTP status
    loop {
        let has_data = !entry.chunks.lock().await.is_empty();
        if has_data {
            break;
        }
        if entry.done.load(Ordering::Acquire) {
            if entry.failed.load(Ordering::Acquire) {
                let _ = wr
                    .write_all(b"HTTP/1.0 502 Bad Gateway\r\nConnection: close\r\n\r\n")
                    .await;
                streams.remove(raw_id);
                return;
            }
            break;
        }
        entry.notify.notified().await;
    }

    if wr
        .write_all(b"HTTP/1.0 200 OK\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }

    let mut idx = 0usize;
    loop {
        let (batch, done) = {
            let guard = entry.chunks.lock().await;
            let batch: Vec<Bytes> = if idx < guard.len() {
                guard[idx..].to_vec()
            } else {
                Vec::new()
            };
            let d = entry.done.load(Ordering::Acquire);
            (batch, d)
        };
        if !batch.is_empty() {
            idx += batch.len();
            for chunk in batch {
                if wr.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            continue;
        }
        if done {
            break;
        }
        entry.notify.notified().await;
    }
    let _ = wr.flush().await;
}

/// Direct in-memory chunk reader backed by a live [`PrebufEntry`], skipping loopback HTTP/TCP.
pub struct PrebufReader {
    entry: Arc<PrebufEntry>,
    idx: usize,
    pending: std::collections::VecDeque<Bytes>,
}

impl PrebufHub {
    /// Returns a zero-copy in-memory [`PrebufReader`] for a `http://127.0.0.1:<port>/s/<id>` URL
    /// created by [`PrebufHub::start_stream`], allowing pure-Rust demuxers to consume chunks
    /// directly from RAM without touching the loopback HTTP bridge.
    pub fn subscribe_reader(&self, prebuf_url: &str) -> Option<PrebufReader> {
        let id = prebuf_url.rsplit("/s/").next()?;
        let id = id.split('?').next().unwrap_or(id);
        let id = id.split('.').next().unwrap_or(id);
        let entry = self.streams.get(id)?.clone();
        Some(PrebufReader {
            entry,
            idx: 0,
            pending: std::collections::VecDeque::new(),
        })
    }
}

impl super::webm_opus::ChunkSource for PrebufReader {
    fn next_chunk<'a>(
        &'a mut self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<Bytes>, String>> + Send + 'a>,
    > {
        Box::pin(async move {
            if let Some(chunk) = self.pending.pop_front() {
                return Ok(Some(chunk));
            }
            loop {
                // Register before locking so notify_waiters() can never race past us.
                let notified = self.entry.notify.notified();
                tokio::pin!(notified);

                let (batch, done, failed) = {
                    let guard = self.entry.chunks.lock().await;
                    let batch = if self.idx < guard.len() {
                        guard[self.idx..].to_vec()
                    } else {
                        Vec::new()
                    };
                    let d = self.entry.done.load(Ordering::Acquire);
                    let f = self.entry.failed.load(Ordering::Acquire);
                    (batch, d, f)
                };

                if !batch.is_empty() {
                    self.idx += batch.len();
                    let mut iter = batch.into_iter();
                    let first = iter.next();
                    self.pending.extend(iter);
                    return Ok(first);
                }
                if done {
                    if failed {
                        return Err("prebuf upstream failed".to_string());
                    }
                    return Ok(None);
                }
                notified.await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::StatusCode, routing::get, Router};

    #[tokio::test]
    async fn prebuf_falls_back_on_403_and_streams_bytes() {
        let app = Router::new()
            .route("/denied", get(|| async { StatusCode::FORBIDDEN }))
            .route("/ok", get(|| async { b"PULSEVC_PREBUF_PAYLOAD".to_vec() }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let hub = PrebufHub::new();
        let url = hub
            .start_stream(
                format!("http://{addr}/denied"),
                Some(format!("http://{addr}/ok")),
            )
            .await
            .unwrap();
        // Verify both loopback HTTP and zero-copy RAM reader deliver identical payload.
        let mut reader = hub.subscribe_reader(&url).expect("reader subscribed");
        let mut ram_bytes = Vec::new();
        while let Some(chunk) = super::super::webm_opus::ChunkSource::next_chunk(&mut reader)
            .await
            .unwrap()
        {
            ram_bytes.extend_from_slice(&chunk);
        }
        assert_eq!(&ram_bytes[..], b"PULSEVC_PREBUF_PAYLOAD");

        let got = reqwest::get(&url).await.unwrap().bytes().await.unwrap();
        assert_eq!(&got[..], b"PULSEVC_PREBUF_PAYLOAD");
    }

    #[tokio::test]
    async fn prebuf_parallel_range_recovers_truncated_and_403_chunks() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;

        // 1.4 MB payload spans 256 KB head + two 512 KB chunks + tail
        let payload: Arc<Vec<u8>> = Arc::new((0..(1_400_000usize)).map(|i| (i % 251) as u8).collect());
        let p_primary = Arc::clone(&payload);
        let p_fallback = Arc::clone(&payload);

        let app = Router::new()
            .route(
                "/primary",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&p_primary);
                    async move {
                        if let Some(r) = headers.get(reqwest::header::RANGE).and_then(|v| v.to_str().ok()) {
                            if let Some((s, e)) = r.strip_prefix("bytes=").and_then(|x| x.split_once('-')) {
                                let start: usize = s.parse().unwrap();
                                let end: usize = e.parse::<usize>().unwrap_or(data.len() - 1).min(data.len() - 1);
                                // Simulate ~41s failure: chunk 2 (786432..) returns 403 on primary,
                                // and chunk 1 (262144..500000) truncates mid-transfer on initial read!
                                if start >= 786_432 && start < 1_000_000 {
                                    return (StatusCode::FORBIDDEN, "403 mid-stream").into_response();
                                }
                                let actual_end = if start == 262_144 {
                                    (start + 100_000).min(end)
                                } else {
                                    end
                                };
                                let cr = format!("bytes {start}-{actual_end}/{}", data.len());
                                return (
                                    StatusCode::PARTIAL_CONTENT,
                                    [(reqwest::header::CONTENT_RANGE, cr)],
                                    data[start..=actual_end].to_vec(),
                                )
                                    .into_response();
                            }
                        }
                        (StatusCode::OK, data.to_vec()).into_response()
                    }
                }),
            )
            .route(
                "/fallback",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&p_fallback);
                    async move {
                        if let Some(r) = headers.get(reqwest::header::RANGE).and_then(|v| v.to_str().ok()) {
                            if let Some((s, e)) = r.strip_prefix("bytes=").and_then(|x| x.split_once('-')) {
                                let start: usize = s.parse().unwrap();
                                let end: usize = e.parse::<usize>().unwrap_or(data.len() - 1).min(data.len() - 1);
                                let cr = format!("bytes {start}-{end}/{}", data.len());
                                return (
                                    StatusCode::PARTIAL_CONTENT,
                                    [(reqwest::header::CONTENT_RANGE, cr)],
                                    data[start..=end].to_vec(),
                                )
                                    .into_response();
                            }
                        }
                        (StatusCode::OK, data.to_vec()).into_response()
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let hub = PrebufHub::new();
        let url = hub
            .start_stream(
                format!("http://{addr}/primary?clen={}", payload.len()),
                Some(format!("http://{addr}/fallback")),
            )
            .await
            .unwrap();
        let mut reader = hub.subscribe_reader(&url).expect("reader subscribed");
        let mut out = Vec::with_capacity(payload.len());
        while let Some(chunk) = super::super::webm_opus::ChunkSource::next_chunk(&mut reader)
            .await
            .unwrap()
        {
            out.extend_from_slice(&chunk);
        }
        assert_eq!(out.len(), payload.len());
        assert_eq!(out, *payload);

        // Also directly verify open_range_stream resumes exact offset
        let client = Client::new();
        let entry = PrebufEntry::new();
        let opened = open_range_stream(&client, &format!("http://{addr}/fallback"), 200_000, None)
            .await
            .unwrap();
        let mut pushed = 0u64;
        pump_stream(opened.stream, opened.first, &entry, &mut pushed, None)
            .await
            .unwrap();
        assert_eq!(pushed as usize, payload.len() - 200_000);
    }

    #[tokio::test]
    async fn prebuf_proxy_fallback_uses_parallel_range_on_primary_403() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;

        let payload: Arc<Vec<u8>> = Arc::new((0..(1_100_000usize)).map(|i| (i % 247) as u8).collect());
        let range_hits = Arc::new(AtomicU64::new(0));
        let p_fb = Arc::clone(&payload);
        let hits_clone = Arc::clone(&range_hits);

        let app = Router::new()
            .route("/denied", get(|| async { StatusCode::FORBIDDEN }))
            .route(
                "/proxy",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&p_fb);
                    let hits = Arc::clone(&hits_clone);
                    async move {
                        if let Some(r) = headers.get(reqwest::header::RANGE).and_then(|v| v.to_str().ok()) {
                            if let Some((s, e)) = r.strip_prefix("bytes=").and_then(|x| x.split_once('-')) {
                                hits.fetch_add(1, Ordering::Relaxed);
                                let start: usize = s.parse().unwrap();
                                let end: usize = e.parse::<usize>().unwrap_or(data.len() - 1).min(data.len() - 1);
                                let cr = format!("bytes {start}-{end}/{}", data.len());
                                return (
                                    StatusCode::PARTIAL_CONTENT,
                                    [(reqwest::header::CONTENT_RANGE, cr)],
                                    data[start..=end].to_vec(),
                                )
                                    .into_response();
                            }
                        }
                        (StatusCode::OK, data.to_vec()).into_response()
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let hub = PrebufHub::new();
        let url = hub
            .start_stream(
                format!("http://{addr}/denied"),
                Some(format!("http://{addr}/proxy")),
            )
            .await
            .unwrap();
        let mut reader = hub.subscribe_reader(&url).expect("reader subscribed");
        let mut out = Vec::with_capacity(payload.len());
        while let Some(chunk) = super::super::webm_opus::ChunkSource::next_chunk(&mut reader)
            .await
            .unwrap()
        {
            out.extend_from_slice(&chunk);
        }
        assert_eq!(out, *payload);
        // Must have fetched head + parallel tail chunks via HTTP Range (256KB + 512KB + tail = 3 hits)
        assert!(range_hits.load(Ordering::Relaxed) >= 3);
    }
}

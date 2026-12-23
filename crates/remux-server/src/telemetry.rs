use std::{
    collections::{HashMap, VecDeque},
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use axum::{Json, response::IntoResponse};
use axum_anyhow::ApiResult as Result;
use remux_macros::get;
use serde::Serialize;

use crate::db::auth;

const SAMPLE_WINDOW: usize = 256;
const SLOW_REQUEST_THRESHOLD_MS: u64 = 1000;
const MAX_SLOW_REQUESTS: usize = 30;
const MAX_TRACKED_ROUTES: usize = 200;

static STARTED_AT: LazyLock<Instant> = LazyLock::new(Instant::now);

#[derive(Default)]
struct LatencyBucket {
    count: u64,
    errors: u64,
    slow_count: u64,
    sum_ms: u64,
    max_ms: u64,
    samples: Vec<u64>,
    next_idx: usize,
}

impl LatencyBucket {
    fn record(&mut self, ms: u64, is_error: bool, is_slow: bool) {
        self.count += 1;
        if is_error {
            self.errors += 1;
        }
        if is_slow {
            self.slow_count += 1;
        }
        self.sum_ms = self.sum_ms.saturating_add(ms);
        if ms > self.max_ms {
            self.max_ms = ms;
        }
        if self.samples.len() < SAMPLE_WINDOW {
            self.samples.push(ms);
        } else {
            self.samples[self.next_idx] = ms;
            self.next_idx = (self.next_idx + 1) % SAMPLE_WINDOW;
        }
    }

    fn snapshot(&self) -> LatencySnapshot {
        let mut sorted = self.samples.clone();
        sorted.sort_unstable();
        let pct = |p: usize| -> u64 {
            if sorted.is_empty() {
                return 0;
            }
            let idx = ((sorted.len() - 1) * p) / 100;
            sorted[idx]
        };
        let avg_ms = if self.count > 0 {
            (self.sum_ms as f64 / self.count as f64 * 10.0).round() / 10.0
        } else {
            0.0
        };
        LatencySnapshot {
            count: self.count,
            errors: self.errors,
            slow_count: self.slow_count,
            avg_ms,
            p50_ms: pct(50),
            p95_ms: pct(95),
            max_ms: self.max_ms,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatencySnapshot {
    pub count: u64,
    pub errors: u64,
    pub slow_count: u64,
    pub avg_ms: f64,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub max_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SlowRequestEntry {
    pub timestamp: String,
    pub method: String,
    pub route: String,
    pub status: u16,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteTelemetryEntry {
    pub route: String,
    #[serde(flatten)]
    pub stats: LatencySnapshot,
}

struct HttpTelemetry {
    routes: HashMap<String, LatencyBucket>,
    recent_slow: VecDeque<SlowRequestEntry>,
    total_requests: u64,
    total_errors: u64,
}

impl Default for HttpTelemetry {
    fn default() -> Self {
        Self {
            routes: HashMap::new(),
            recent_slow: VecDeque::with_capacity(MAX_SLOW_REQUESTS),
            total_requests: 0,
            total_errors: 0,
        }
    }
}

static HTTP_TELEMETRY: LazyLock<Mutex<HttpTelemetry>> =
    LazyLock::new(|| Mutex::new(HttpTelemetry::default()));

static FAST_START_HEAD_HITS: AtomicU64 = AtomicU64::new(0);
static FAST_START_TAIL_HITS: AtomicU64 = AtomicU64::new(0);
static FAST_START_RESUME_HITS: AtomicU64 = AtomicU64::new(0);
static FAST_START_DIRECT_HANDOFFS: AtomicU64 = AtomicU64::new(0);
static FAST_START_BYTES_SERVED: AtomicU64 = AtomicU64::new(0);
static FAST_START_PREWARMS: LazyLock<Mutex<LatencyBucket>> =
    LazyLock::new(|| Mutex::new(LatencyBucket::default()));

static STREAM_SYNC_STATS: LazyLock<Mutex<LatencyBucket>> =
    LazyLock::new(|| Mutex::new(LatencyBucket::default()));
static STREAM_SYNC_EMPTY: AtomicU64 = AtomicU64::new(0);

static PLAYBACKINFO_TOTAL: LazyLock<Mutex<LatencyBucket>> =
    LazyLock::new(|| Mutex::new(LatencyBucket::default()));
static PLAYBACKINFO_DISCOVERY: LazyLock<Mutex<LatencyBucket>> =
    LazyLock::new(|| Mutex::new(LatencyBucket::default()));
static PLAYBACKINFO_PROBE: LazyLock<Mutex<LatencyBucket>> =
    LazyLock::new(|| Mutex::new(LatencyBucket::default()));
static PLAYBACKINFO_PROBED_CACHED: AtomicU64 = AtomicU64::new(0);
static PLAYBACKINFO_PROBED_UNCACHED: AtomicU64 = AtomicU64::new(0);

static TMDB_RECS_HITS: AtomicU64 = AtomicU64::new(0);
static TMDB_RECS_MISSES: AtomicU64 = AtomicU64::new(0);

/// Normalize a request path by collapsing UUIDs, 32-char hex IDs, and pure
/// numeric segments into `:id` so per-route telemetry stays low-cardinality.
pub fn normalize_route(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for seg in path.split('/') {
        if seg.is_empty() {
            continue;
        }
        out.push('/');
        if is_dynamic_id(seg) {
            out.push_str(":id");
        } else {
            out.push_str(seg);
        }
    }
    if out.is_empty() {
        "/".to_string()
    } else {
        out
    }
}

fn is_dynamic_id(seg: &str) -> bool {
    // Pure numeric (e.g. backdrop index `/images/backdrop/0` or TMDB ID)
    if seg.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    // 32-char hex UUID (without dashes) or 36-char hyphenated UUID
    let len = seg.len();
    if len == 32 && seg.bytes().all(|b| b.is_ascii_hexdigit()) {
        return true;
    }
    if len == 36
        && seg.as_bytes()[8] == b'-'
        && seg.as_bytes()[13] == b'-'
        && seg.as_bytes()[18] == b'-'
        && seg.as_bytes()[23] == b'-'
        && seg
            .bytes()
            .enumerate()
            .all(|(i, b)| matches!(i, 8 | 13 | 18 | 23) || b.is_ascii_hexdigit())
    {
        return true;
    }
    false
}

/// Returns true for intentionally long-lived connections (SSE, WebSocket, video streams)
/// that shouldn't be flagged as slow HTTP requests.
pub fn is_long_lived_route(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with("/stream")
        || lower.ends_with("/events")
        || lower == "/socket"
        || lower.starts_with("/videos/")
        || lower.starts_with("/audio/")
        || lower.contains("/hls/")
}

pub fn init() {
    let _ = *STARTED_AT;
}

pub fn record_http_request(method: &str, path: &str, status: u16, latency_ms: u64) {
    let _ = *STARTED_AT;
    let route = normalize_route(path);
    let key = format!("{method} {route}");
    let is_error = status >= 500;
    let is_slow = latency_ms >= SLOW_REQUEST_THRESHOLD_MS && !is_long_lived_route(&route);

    let mut guard = HTTP_TELEMETRY.lock().unwrap_or_else(|e| e.into_inner());
    guard.total_requests += 1;
    if is_error {
        guard.total_errors += 1;
    }
    if guard.routes.contains_key(&key) || guard.routes.len() < MAX_TRACKED_ROUTES {
        guard
            .routes
            .entry(key)
            .or_default()
            .record(latency_ms, is_error, is_slow);
    }
    if is_slow {
        if guard.recent_slow.len() >= MAX_SLOW_REQUESTS {
            guard.recent_slow.pop_front();
        }
        guard.recent_slow.push_back(SlowRequestEntry {
            timestamp: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            method: method.to_string(),
            route,
            status,
            latency_ms,
        });
    }
}

pub fn record_fast_start_head_hit(bytes: usize) {
    FAST_START_HEAD_HITS.fetch_add(1, Ordering::Relaxed);
    FAST_START_BYTES_SERVED.fetch_add(bytes as u64, Ordering::Relaxed);
}

pub fn record_fast_start_tail_hit(bytes: usize) {
    FAST_START_TAIL_HITS.fetch_add(1, Ordering::Relaxed);
    FAST_START_BYTES_SERVED.fetch_add(bytes as u64, Ordering::Relaxed);
}

pub fn record_fast_start_resume_hit(bytes: usize) {
    FAST_START_RESUME_HITS.fetch_add(1, Ordering::Relaxed);
    FAST_START_BYTES_SERVED.fetch_add(bytes as u64, Ordering::Relaxed);
}

pub fn record_fast_start_direct_handoff() {
    FAST_START_DIRECT_HANDOFFS.fetch_add(1, Ordering::Relaxed);
}

pub fn record_fast_start_prewarm(elapsed_ms: u64) {
    FAST_START_PREWARMS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record(elapsed_ms, false, elapsed_ms >= 5000);
}

pub fn record_stream_sync(elapsed_ms: u64, streams_found: usize) {
    if streams_found == 0 {
        STREAM_SYNC_EMPTY.fetch_add(1, Ordering::Relaxed);
    }
    STREAM_SYNC_STATS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record(elapsed_ms, false, elapsed_ms >= 3000);
}

pub fn record_playbackinfo(total_ms: u64, discovery_ms: u64, probe_ms: u64, probed_cached: bool) {
    PLAYBACKINFO_TOTAL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record(total_ms, false, total_ms >= SLOW_REQUEST_THRESHOLD_MS);
    PLAYBACKINFO_DISCOVERY
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record(discovery_ms, false, discovery_ms >= SLOW_REQUEST_THRESHOLD_MS);
    PLAYBACKINFO_PROBE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record(probe_ms, false, probe_ms >= SLOW_REQUEST_THRESHOLD_MS);
    if probed_cached {
        PLAYBACKINFO_PROBED_CACHED.fetch_add(1, Ordering::Relaxed);
    } else {
        PLAYBACKINFO_PROBED_UNCACHED.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn record_tmdb_recs_cache_hit() {
    TMDB_RECS_HITS.fetch_add(1, Ordering::Relaxed);
}

pub fn record_tmdb_recs_cache_miss() {
    TMDB_RECS_MISSES.fetch_add(1, Ordering::Relaxed);
}

pub fn snapshot_json() -> serde_json::Value {
    let uptime_secs = STARTED_AT.elapsed().as_secs();

    let (total_requests, total_errors, mut routes, recent_slow) = {
        let guard = HTTP_TELEMETRY.lock().unwrap_or_else(|e| e.into_inner());
        let routes: Vec<RouteTelemetryEntry> = guard
            .routes
            .iter()
            .map(|(route, bucket)| RouteTelemetryEntry {
                route: route.clone(),
                stats: bucket.snapshot(),
            })
            .collect();
        let recent_slow: Vec<SlowRequestEntry> = guard.recent_slow.iter().cloned().collect();
        (guard.total_requests, guard.total_errors, routes, recent_slow)
    };
    // Sort slowest routes first by p95_ms descending.
    routes.sort_by(|a, b| {
        b.stats
            .p95_ms
            .cmp(&a.stats.p95_ms)
            .then_with(|| b.stats.count.cmp(&a.stats.count))
    });

    let head_hits = FAST_START_HEAD_HITS.load(Ordering::Relaxed);
    let tail_hits = FAST_START_TAIL_HITS.load(Ordering::Relaxed);
    let resume_hits = FAST_START_RESUME_HITS.load(Ordering::Relaxed);
    let direct_handoffs = FAST_START_DIRECT_HANDOFFS.load(Ordering::Relaxed);
    let bytes_served = FAST_START_BYTES_SERVED.load(Ordering::Relaxed);
    crate::fast_start::FAST_START_CACHE.run_pending_tasks();
    let cache_entries = crate::fast_start::FAST_START_CACHE.entry_count();
    let cache_bytes = crate::fast_start::FAST_START_CACHE.weighted_size();
    let prewarm_stats = FAST_START_PREWARMS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot();

    let stream_sync_stats = STREAM_SYNC_STATS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot();
    let stream_sync_empty = STREAM_SYNC_EMPTY.load(Ordering::Relaxed);

    let pbi_total = PLAYBACKINFO_TOTAL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot();
    let pbi_discovery = PLAYBACKINFO_DISCOVERY
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot();
    let pbi_probe = PLAYBACKINFO_PROBE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot();
    let pbi_cached = PLAYBACKINFO_PROBED_CACHED.load(Ordering::Relaxed);
    let pbi_uncached = PLAYBACKINFO_PROBED_UNCACHED.load(Ordering::Relaxed);

    let tmdb_hits = TMDB_RECS_HITS.load(Ordering::Relaxed);
    let tmdb_misses = TMDB_RECS_MISSES.load(Ordering::Relaxed);
    let tmdb_entries = crate::api::moonfin::tmdb_recommendations_cache_entry_count();

    serde_json::json!({
        "uptimeSeconds": uptime_secs,
        "http": {
            "totalRequests": total_requests,
            "totalErrors": total_errors,
            "slowThresholdMs": SLOW_REQUEST_THRESHOLD_MS,
            "recentSlowRequests": recent_slow,
            "topSlowRoutes": routes.into_iter().take(25).collect::<Vec<_>>(),
        },
        "fastStart": {
            "cacheEntries": cache_entries,
            "cacheBytes": cache_bytes,
            "cacheMb": (cache_bytes as f64 / (1024.0 * 1024.0) * 10.0).round() / 10.0,
            "headHits": head_hits,
            "tailHits": tail_hits,
            "resumeHits": resume_hits,
            "totalRamHits": head_hits + tail_hits + resume_hits,
            "directHandoffs": direct_handoffs,
            "bytesServedFromRam": bytes_served,
            "mbServedFromRam": (bytes_served as f64 / (1024.0 * 1024.0) * 10.0).round() / 10.0,
            "prewarm": prewarm_stats,
        },
        "streamSync": {
            "emptyResults": stream_sync_empty,
            "latency": stream_sync_stats,
        },
        "playbackInfo": {
            "probedCachedHits": pbi_cached,
            "probedCachedMisses": pbi_uncached,
            "total": pbi_total,
            "discovery": pbi_discovery,
            "probe": pbi_probe,
        },
        "tmdbRecommendations": {
            "cacheEntries": tmdb_entries,
            "cacheHits": tmdb_hits,
            "cacheMisses": tmdb_misses,
        },
    })
}

#[get("/admin/telemetry")]
pub async fn admin_telemetry(_session: auth::AdminSession) -> Result<impl IntoResponse> {
    Ok(Json(snapshot_json()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_route_collapses_ids() {
        assert_eq!(
            normalize_route("/users/783790154994452497b98fee6fa7388b/items/d833b913b4444ba6b33d5b7d684b196f"),
            "/users/:id/items/:id"
        );
        assert_eq!(
            normalize_route("/moonfin/items/716a89da-e607-4eeb-8dcb-ba8d98417422/similar"),
            "/moonfin/items/:id/similar"
        );
        assert_eq!(
            normalize_route("/items/d833b913b4444ba6b33d5b7d684b196f/images/backdrop/0"),
            "/items/:id/images/backdrop/:id"
        );
    }

    #[test]
    fn latency_bucket_percentiles() {
        let mut b = LatencyBucket::default();
        for ms in 1..=100 {
            b.record(ms, ms == 100, ms >= 90);
        }
        let s = b.snapshot();
        assert_eq!(s.count, 100);
        assert_eq!(s.errors, 1);
        assert_eq!(s.slow_count, 11);
        assert_eq!(s.p50_ms, 50);
        assert_eq!(s.p95_ms, 95);
        assert_eq!(s.max_ms, 100);
    }
}

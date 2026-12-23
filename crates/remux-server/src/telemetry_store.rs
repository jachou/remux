//! Persistent, correlated playback telemetry backed by a dedicated
//! `telemetry.sqlite` database (separate from `db.sqlite`) plus a live
//! in-memory index and Server-Sent Events (SSE) broadcaster.

use std::{
    collections::HashMap,
    net::IpAddr,
    path::Path,
    sync::{LazyLock, Mutex, OnceLock},
    time::{Duration, Instant},
};

use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, warn};
use uuid::Uuid;

const PREWARM_LINK_WINDOW_SECS: u64 = 300;
const MAX_PROGRESS_DELTA_SECS: f64 = 120.0;
const STALE_ACTIVE_SESSION_SECS: u64 = 900;
const STALE_PENDING_SESSION_SECS: u64 = 300;
const DB_WRITE_CHANNEL_CAP: usize = 2048;
const SSE_CHANNEL_CAP: usize = 256;

#[derive(Debug, Clone)]
pub struct SubnetRule {
    pub network: u32,
    pub mask: u32,
    pub label: String,
}

static SUBNET_RULES: LazyLock<Vec<SubnetRule>> = LazyLock::new(load_subnet_rules);

fn parse_cidr_v4(cidr: &str) -> Option<(u32, u32)> {
    let (ip_str, prefix_str) = cidr.trim().split_once('/')?;
    let ip: std::net::Ipv4Addr = ip_str.trim().parse().ok()?;
    let prefix: u32 = prefix_str.trim().parse().ok()?;
    if prefix > 32 {
        return None;
    }
    let mask = if prefix == 0 {
        0
    } else {
        !0u32 << (32 - prefix)
    };
    Some((u32::from(ip) & mask, mask))
}

fn load_subnet_rules() -> Vec<SubnetRule> {
    let spec = std::env::var("TELEMETRY_SUBNET_LABELS").unwrap_or_default();
    let mut rules = Vec::new();
    for entry in spec.split(',') {
        let Some((cidr, label)) = entry.trim().split_once('=') else {
            continue;
        };
        let label = label.trim();
        if label.is_empty() {
            continue;
        }
        if let Some((network, mask)) = parse_cidr_v4(cidr) {
            rules.push(SubnetRule {
                network,
                mask,
                label: label.to_string(),
            });
        }
    }
    rules
}

/// Maps an IP string (IPv4 or IPv6) to a human-readable household/network label.
pub fn label_for_ip(ip_str: &str) -> String {
    let trimmed = ip_str.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return "Unknown".to_string();
    }
    let Ok(parsed) = trimmed.parse::<IpAddr>() else {
        return "Unknown".to_string();
    };
    let v4 = match parsed {
        IpAddr::V4(v4) => v4,
        IpAddr::V6(v6) => {
            if v6.is_loopback() {
                return "Localhost".to_string();
            }
            match v6.to_ipv4_mapped() {
                Some(v4) => v4,
                None => {
                    return if (v6.segments()[0] & 0xfe00) == 0xfc00
                        || (v6.segments()[0] & 0xffc0) == 0xfe80
                    {
                        "LAN".to_string()
                    } else {
                        "Remote".to_string()
                    };
                }
            }
        }
    };
    if v4.is_loopback() {
        return "Localhost".to_string();
    }
    let bits = u32::from(v4);
    for rule in SUBNET_RULES.iter() {
        if (bits & rule.mask) == rule.network {
            return rule.label.clone();
        }
    }
    if v4.is_private() || v4.is_link_local() {
        "LAN".to_string()
    } else {
        "Remote".to_string()
    }
}

/// True when the IP is loopback, RFC1918 private, RFC6598 CGNAT/Tailscale
/// (`100.64.0.0/10`), link-local, or IPv6 ULA/link-local. Fails closed on
/// empty or unknown (`"-"`) values.
pub fn is_private_ip(ip_str: &str) -> bool {
    let trimmed = ip_str.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return false;
    }
    let Ok(parsed) = trimmed.parse::<IpAddr>() else {
        return false;
    };
    let is_v4_private = |v4: std::net::Ipv4Addr| {
        let o = v4.octets();
        let is_cgnat = o[0] == 100 && (o[1] & 0xC0) == 64;
        v4.is_loopback() || v4.is_private() || v4.is_link_local() || is_cgnat
    };
    match parsed {
        IpAddr::V4(v4) => is_v4_private(v4),
        IpAddr::V6(v6) => {
            if v6.is_loopback() {
                return true;
            }
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_v4_private(v4);
            }
            (v6.segments()[0] & 0xfe00) == 0xfc00 || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

pub fn normalize_psid(psid: &str) -> String {
    psid.trim()
        .trim_start_matches("audio-")
        .trim_start_matches("video-")
        .to_string()
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRecord {
    pub play_session_id: String,
    pub user_id: String,
    pub username: String,
    pub device_id: String,
    pub client_app: String,
    pub client_ip: String,
    pub network_label: String,
    pub item_id: String,
    pub title: String,
    pub series_name: Option<String>,
    pub season_num: Option<i64>,
    pub episode_num: Option<i64>,
    pub media_kind: Option<String>,
    pub stream_id: Option<String>,
    pub source_name: Option<String>,
    pub container: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub file_size_bytes: Option<i64>,
    pub runtime_secs: Option<i64>,
    pub play_method: Option<String>,
    pub watchparty_room_id: Option<String>,
    pub watchparty_hint: Option<String>,
    pub status: String,
    pub started_at: i64,
    pub updated_at: i64,
    pub ended_at: Option<i64>,
    pub start_pos_secs: f64,
    pub last_pos_secs: f64,
    pub active_play_secs: f64,
    pub percent_watched: f64,
    pub pbi_total_ms: Option<i64>,
    pub pbi_discovery_ms: Option<i64>,
    pub pbi_probe_ms: Option<i64>,
    pub pbi_subs_ms: Option<i64>,
    pub pbi_probed_cached: Option<bool>,
    pub pbi_sources_count: Option<i64>,
    pub fs_head_hits: i64,
    pub fs_tail_hits: i64,
    pub fs_resume_hits: i64,
    pub fs_bytes_ram: i64,
    pub fs_redirects_307: i64,
    pub fs_proxy_hits: i64,
    pub wyzie_calls: i64,
    pub failover_count: i64,
    pub error_count: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventRecord {
    pub id: i64,
    pub play_session_id: String,
    pub ts_ms: i64,
    pub kind: String,
    pub duration_ms: Option<i64>,
    pub summary: String,
    pub detail_json: Option<String>,
}

#[derive(Debug, Clone)]
struct LiveSession {
    rec: SessionRecord,
    last_progress_instant: Instant,
    last_db_flush: Instant,
}

#[derive(Debug, Clone)]
struct RecentPrewarm {
    ts_ms: i64,
    instant: Instant,
    elapsed_ms: i64,
    ok: bool,
    summary: String,
    detail: Value,
}

#[derive(Debug)]
enum WriteOp {
    UpsertSession(SessionRecord),
    InsertEvent {
        play_session_id: String,
        ts_ms: i64,
        kind: String,
        duration_ms: Option<i64>,
        summary: String,
        detail_json: Option<String>,
    },
}

#[derive(Default)]
struct LiveState {
    sessions: HashMap<String, LiveSession>,
    /// `(device_id, item_id_simple) -> play_session_id`
    device_item_index: HashMap<(String, String), String>,
    /// `item_id_simple -> (play_session_id, Instant)` fallback for requests without ApiKey
    item_recent_index: HashMap<String, (String, Instant)>,
    /// `item_id_simple -> RecentPrewarm`
    recent_prewarms: HashMap<String, RecentPrewarm>,
    /// Rolling recent upstream/subtitle/dead-stream counters
    wyzie_total: u64,
    dead_stream_rejections: u64,
}

struct TelemetryRuntime {
    pool: SqlitePool,
    tx: mpsc::Sender<WriteOp>,
    sse_tx: broadcast::Sender<String>,
}

static RUNTIME: OnceLock<TelemetryRuntime> = OnceLock::new();
static LIVE: LazyLock<Mutex<LiveState>> = LazyLock::new(|| Mutex::new(LiveState::default()));

/// Initialize `telemetry.sqlite` inside `data_dir` and start the async writer.
pub async fn init(data_dir: &Path) -> anyhow::Result<()> {
    if RUNTIME.get().is_some() {
        return Ok(());
    }
    let db_path = data_dir.join("telemetry.sqlite");
    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_secs(5));

    let pool = SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(opts)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS sessions (
            play_session_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            username TEXT NOT NULL,
            device_id TEXT NOT NULL,
            client_app TEXT NOT NULL,
            client_ip TEXT NOT NULL,
            network_label TEXT NOT NULL,
            item_id TEXT NOT NULL,
            title TEXT NOT NULL,
            series_name TEXT,
            season_num INTEGER,
            episode_num INTEGER,
            media_kind TEXT,
            stream_id TEXT,
            source_name TEXT,
            container TEXT,
            video_codec TEXT,
            audio_codec TEXT,
            file_size_bytes INTEGER,
            runtime_secs INTEGER,
            play_method TEXT,
            watchparty_room_id TEXT,
            watchparty_hint TEXT,
            status TEXT NOT NULL,
            started_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            ended_at INTEGER,
            start_pos_secs REAL NOT NULL DEFAULT 0,
            last_pos_secs REAL NOT NULL DEFAULT 0,
            active_play_secs REAL NOT NULL DEFAULT 0,
            percent_watched REAL NOT NULL DEFAULT 0,
            pbi_total_ms INTEGER,
            pbi_discovery_ms INTEGER,
            pbi_probe_ms INTEGER,
            pbi_subs_ms INTEGER,
            pbi_probed_cached INTEGER,
            pbi_sources_count INTEGER,
            fs_head_hits INTEGER NOT NULL DEFAULT 0,
            fs_tail_hits INTEGER NOT NULL DEFAULT 0,
            fs_resume_hits INTEGER NOT NULL DEFAULT 0,
            fs_bytes_ram INTEGER NOT NULL DEFAULT 0,
            fs_redirects_307 INTEGER NOT NULL DEFAULT 0,
            fs_proxy_hits INTEGER NOT NULL DEFAULT 0,
            wyzie_calls INTEGER NOT NULL DEFAULT 0,
            failover_count INTEGER NOT NULL DEFAULT 0,
            error_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT
        );
        "#,
    )
    .execute(&pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS session_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            play_session_id TEXT NOT NULL,
            ts_ms INTEGER NOT NULL,
            kind TEXT NOT NULL,
            duration_ms INTEGER,
            summary TEXT NOT NULL,
            detail_json TEXT
        );
        "#,
    )
    .execute(&pool)
    .await?;

    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_sessions_started_at ON sessions(started_at DESC);",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_sessions_user_started ON sessions(username, started_at DESC);",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_sessions_net_started ON sessions(network_label, started_at DESC);",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_session_events_psid ON session_events(play_session_id, ts_ms);",
    )
    .execute(&pool)
    .await?;

    // Any sessions left in playing/paused from before a container restart are now stopped.
    let now = now_ms();
    let _ = sqlx::query(
        "UPDATE sessions SET status = 'stopped', ended_at = COALESCE(ended_at, updated_at), updated_at = ?1 WHERE status IN ('playing', 'paused', 'pending')",
    )
    .bind(now)
    .execute(&pool)
    .await;

    let (tx, mut rx) = mpsc::channel::<WriteOp>(DB_WRITE_CHANNEL_CAP);
    let (sse_tx, _) = broadcast::channel::<String>(SSE_CHANNEL_CAP);
    let writer_pool = pool.clone();

    tokio::spawn(async move {
        let mut batch = Vec::with_capacity(64);
        while let Some(first) = rx.recv().await {
            batch.clear();
            batch.push(first);
            while batch.len() < 64 {
                match rx.try_recv() {
                    Ok(op) => batch.push(op),
                    Err(_) => break,
                }
            }
            if batch.len() == 1 {
                if let Ok(mut conn) = writer_pool.acquire().await {
                    if let Err(e) = apply_write_op(&mut conn, batch.pop().unwrap()).await {
                        debug!(error = %e, "telemetry.sqlite write failed");
                    }
                }
            } else {
                match writer_pool.begin().await {
                    Ok(mut tx) => {
                        let mut ok = true;
                        for op in batch.drain(..) {
                            if let Err(e) = apply_write_op(&mut tx, op).await {
                                debug!(error = %e, "telemetry.sqlite batch write failed");
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            let _ = tx.commit().await;
                        }
                    }
                    Err(e) => debug!(error = %e, "telemetry.sqlite begin tx failed"),
                }
            }
        }
    });

    // Periodic 60s sweep so abandoned sessions & lookup indices never grow unboundedly.
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            sweep_stale_live_sessions();
        }
    });

    let _ = RUNTIME.set(TelemetryRuntime { pool, tx, sse_tx });
    tracing::info!(path = %db_path.display(), "telemetry.sqlite initialized");
    Ok(())
}

pub fn pool() -> Option<&'static SqlitePool> {
    RUNTIME.get().map(|r| &r.pool)
}

pub fn subscribe_sse() -> Option<broadcast::Receiver<String>> {
    RUNTIME.get().map(|r| r.sse_tx.subscribe())
}

fn enqueue(op: WriteOp) {
    if let Some(rt) = RUNTIME.get() {
        if rt.tx.try_send(op).is_err() {
            warn!("telemetry write queue full; dropping op");
        }
    }
}

fn broadcast_sse(event_type: &str, make_payload: impl FnOnce() -> Value) {
    if let Some(rt) = RUNTIME.get() {
        if rt.sse_tx.receiver_count() == 0 {
            return;
        }
        let msg = json!({
            "type": event_type,
            "ts": now_ms(),
            "data": make_payload(),
        })
        .to_string();
        let _ = rt.sse_tx.send(msg);
    }
}

async fn apply_write_op(conn: &mut sqlx::SqliteConnection, op: WriteOp) -> sqlx::Result<()> {
    match op {
        WriteOp::UpsertSession(s) => {
            sqlx::query(
                r#"
                INSERT INTO sessions (
                    play_session_id, user_id, username, device_id, client_app, client_ip, network_label,
                    item_id, title, series_name, season_num, episode_num, media_kind,
                    stream_id, source_name, container, video_codec, audio_codec, file_size_bytes, runtime_secs,
                    play_method, watchparty_room_id, watchparty_hint, status,
                    started_at, updated_at, ended_at,
                    start_pos_secs, last_pos_secs, active_play_secs, percent_watched,
                    pbi_total_ms, pbi_discovery_ms, pbi_probe_ms, pbi_subs_ms, pbi_probed_cached, pbi_sources_count,
                    fs_head_hits, fs_tail_hits, fs_resume_hits, fs_bytes_ram, fs_redirects_307, fs_proxy_hits,
                    wyzie_calls, failover_count, error_count, last_error
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7,
                    ?8, ?9, ?10, ?11, ?12, ?13,
                    ?14, ?15, ?16, ?17, ?18, ?19, ?20,
                    ?21, ?22, ?23, ?24,
                    ?25, ?26, ?27,
                    ?28, ?29, ?30, ?31,
                    ?32, ?33, ?34, ?35, ?36, ?37,
                    ?38, ?39, ?40, ?41, ?42, ?43,
                    ?44, ?45, ?46, ?47
                )
                ON CONFLICT(play_session_id) DO UPDATE SET
                    user_id = excluded.user_id,
                    username = excluded.username,
                    device_id = excluded.device_id,
                    client_app = excluded.client_app,
                    client_ip = CASE WHEN excluded.client_ip != '-' THEN excluded.client_ip ELSE sessions.client_ip END,
                    network_label = CASE WHEN excluded.client_ip != '-' THEN excluded.network_label ELSE sessions.network_label END,
                    title = CASE WHEN excluded.title != '' THEN excluded.title ELSE sessions.title END,
                    series_name = COALESCE(excluded.series_name, sessions.series_name),
                    season_num = COALESCE(excluded.season_num, sessions.season_num),
                    episode_num = COALESCE(excluded.episode_num, sessions.episode_num),
                    media_kind = COALESCE(excluded.media_kind, sessions.media_kind),
                    stream_id = COALESCE(excluded.stream_id, sessions.stream_id),
                    source_name = COALESCE(excluded.source_name, sessions.source_name),
                    container = COALESCE(excluded.container, sessions.container),
                    video_codec = COALESCE(excluded.video_codec, sessions.video_codec),
                    audio_codec = COALESCE(excluded.audio_codec, sessions.audio_codec),
                    file_size_bytes = COALESCE(excluded.file_size_bytes, sessions.file_size_bytes),
                    runtime_secs = COALESCE(excluded.runtime_secs, sessions.runtime_secs),
                    play_method = COALESCE(excluded.play_method, sessions.play_method),
                    watchparty_room_id = COALESCE(excluded.watchparty_room_id, sessions.watchparty_room_id),
                    watchparty_hint = COALESCE(excluded.watchparty_hint, sessions.watchparty_hint),
                    status = excluded.status,
                    updated_at = excluded.updated_at,
                    ended_at = COALESCE(excluded.ended_at, sessions.ended_at),
                    start_pos_secs = CASE WHEN sessions.start_pos_secs = 0 THEN excluded.start_pos_secs ELSE sessions.start_pos_secs END,
                    last_pos_secs = excluded.last_pos_secs,
                    active_play_secs = excluded.active_play_secs,
                    percent_watched = excluded.percent_watched,
                    pbi_total_ms = COALESCE(excluded.pbi_total_ms, sessions.pbi_total_ms),
                    pbi_discovery_ms = COALESCE(excluded.pbi_discovery_ms, sessions.pbi_discovery_ms),
                    pbi_probe_ms = COALESCE(excluded.pbi_probe_ms, sessions.pbi_probe_ms),
                    pbi_subs_ms = COALESCE(excluded.pbi_subs_ms, sessions.pbi_subs_ms),
                    pbi_probed_cached = COALESCE(excluded.pbi_probed_cached, sessions.pbi_probed_cached),
                    pbi_sources_count = COALESCE(excluded.pbi_sources_count, sessions.pbi_sources_count),
                    fs_head_hits = excluded.fs_head_hits,
                    fs_tail_hits = excluded.fs_tail_hits,
                    fs_resume_hits = excluded.fs_resume_hits,
                    fs_bytes_ram = excluded.fs_bytes_ram,
                    fs_redirects_307 = excluded.fs_redirects_307,
                    fs_proxy_hits = excluded.fs_proxy_hits,
                    wyzie_calls = excluded.wyzie_calls,
                    failover_count = excluded.failover_count,
                    error_count = excluded.error_count,
                    last_error = COALESCE(excluded.last_error, sessions.last_error)
                "#,
            )
            .bind(&s.play_session_id)
            .bind(&s.user_id)
            .bind(&s.username)
            .bind(&s.device_id)
            .bind(&s.client_app)
            .bind(&s.client_ip)
            .bind(&s.network_label)
            .bind(&s.item_id)
            .bind(&s.title)
            .bind(&s.series_name)
            .bind(s.season_num)
            .bind(s.episode_num)
            .bind(&s.media_kind)
            .bind(&s.stream_id)
            .bind(&s.source_name)
            .bind(&s.container)
            .bind(&s.video_codec)
            .bind(&s.audio_codec)
            .bind(s.file_size_bytes)
            .bind(s.runtime_secs)
            .bind(&s.play_method)
            .bind(&s.watchparty_room_id)
            .bind(&s.watchparty_hint)
            .bind(&s.status)
            .bind(s.started_at)
            .bind(s.updated_at)
            .bind(s.ended_at)
            .bind(s.start_pos_secs)
            .bind(s.last_pos_secs)
            .bind(s.active_play_secs)
            .bind(s.percent_watched)
            .bind(s.pbi_total_ms)
            .bind(s.pbi_discovery_ms)
            .bind(s.pbi_probe_ms)
            .bind(s.pbi_subs_ms)
            .bind(s.pbi_probed_cached.map(|b| if b { 1i64 } else { 0i64 }))
            .bind(s.pbi_sources_count)
            .bind(s.fs_head_hits)
            .bind(s.fs_tail_hits)
            .bind(s.fs_resume_hits)
            .bind(s.fs_bytes_ram)
            .bind(s.fs_redirects_307)
            .bind(s.fs_proxy_hits)
            .bind(s.wyzie_calls)
            .bind(s.failover_count)
            .bind(s.error_count)
            .bind(&s.last_error)
            .execute(&mut *conn)
            .await?;
        }
        WriteOp::InsertEvent {
            play_session_id,
            ts_ms,
            kind,
            duration_ms,
            summary,
            detail_json,
        } => {
            sqlx::query(
                "INSERT INTO session_events (play_session_id, ts_ms, kind, duration_ms, summary, detail_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .bind(play_session_id)
            .bind(ts_ms)
            .bind(kind)
            .bind(duration_ms)
            .bind(summary)
            .bind(detail_json)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Recording hooks called from playback, fast_start, watchparty, subtitles
// ---------------------------------------------------------------------------

pub struct PlaybackInfoTelemetryInput {
    pub play_session_id: String,
    pub user_id: Uuid,
    pub username: String,
    pub device_id: String,
    pub client_app: String,
    pub client_ip: String,
    pub item_id: Uuid,
    pub title: String,
    pub series_name: Option<String>,
    pub season_num: Option<i64>,
    pub episode_num: Option<i64>,
    pub media_kind: Option<String>,
    pub stream_id: Option<Uuid>,
    pub source_name: Option<String>,
    pub container: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub file_size_bytes: Option<i64>,
    pub runtime_secs: Option<i64>,
    pub watchparty_hint: Option<String>,
    pub total_ms: u64,
    pub discovery_ms: u64,
    pub probe_ms: u64,
    pub subs_ms: u64,
    pub probed_cached: bool,
    pub sources_count: usize,
}

pub fn record_prewarm_completed(
    item_id: Option<Uuid>,
    elapsed_ms: u64,
    ok: bool,
    summary: String,
    detail: Value,
) {
    let Some(item_id) = item_id else {
        return;
    };
    let key = item_id.simple().to_string();
    let ts = now_ms();
    {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        live.recent_prewarms.insert(
            key,
            RecentPrewarm {
                ts_ms: ts,
                instant: Instant::now(),
                elapsed_ms: elapsed_ms as i64,
                ok,
                summary: summary.clone(),
                detail: detail.clone(),
            },
        );
        // Bound map size
        if live.recent_prewarms.len() > 200 {
            let cutoff = Duration::from_secs(PREWARM_LINK_WINDOW_SECS);
            live.recent_prewarms
                .retain(|_, v| v.instant.elapsed() <= cutoff);
        }
    }
    broadcast_sse("prewarm", || {
        json!({
            "itemId": item_id.to_string(),
            "elapsedMs": elapsed_ms,
            "ok": ok,
            "summary": summary,
        })
    });
}

pub fn record_playback_info(input: PlaybackInfoTelemetryInput) {
    let psid = normalize_psid(&input.play_session_id);
    if psid.is_empty() {
        return;
    }
    let ts = now_ms();
    let item_key = input.item_id.simple().to_string();
    let network_label = label_for_ip(&input.client_ip);

    let (rec_snapshot, linked_prewarm) = {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let prewarm = live
            .recent_prewarms
            .get(&item_key)
            .filter(|p| p.instant.elapsed() <= Duration::from_secs(PREWARM_LINK_WINDOW_SECS))
            .cloned();

        let rec = SessionRecord {
            play_session_id: psid.clone(),
            user_id: input.user_id.simple().to_string(),
            username: input.username,
            device_id: input.device_id.clone(),
            client_app: input.client_app,
            client_ip: input.client_ip,
            network_label,
            item_id: input.item_id.to_string(),
            title: input.title,
            series_name: input.series_name,
            season_num: input.season_num,
            episode_num: input.episode_num,
            media_kind: input.media_kind,
            stream_id: input.stream_id.map(|u| u.to_string()),
            source_name: input.source_name,
            container: input.container,
            video_codec: input.video_codec,
            audio_codec: input.audio_codec,
            file_size_bytes: input.file_size_bytes,
            runtime_secs: input.runtime_secs,
            play_method: None,
            watchparty_room_id: None,
            watchparty_hint: input.watchparty_hint.clone(),
            status: "pending".to_string(),
            started_at: ts,
            updated_at: ts,
            ended_at: None,
            start_pos_secs: 0.0,
            last_pos_secs: 0.0,
            active_play_secs: 0.0,
            percent_watched: 0.0,
            pbi_total_ms: Some(input.total_ms as i64),
            pbi_discovery_ms: Some(input.discovery_ms as i64),
            pbi_probe_ms: Some(input.probe_ms as i64),
            pbi_subs_ms: Some(input.subs_ms as i64),
            pbi_probed_cached: Some(input.probed_cached),
            pbi_sources_count: Some(input.sources_count as i64),
            fs_head_hits: 0,
            fs_tail_hits: 0,
            fs_resume_hits: 0,
            fs_bytes_ram: 0,
            fs_redirects_307: 0,
            fs_proxy_hits: 0,
            wyzie_calls: 0,
            failover_count: 0,
            error_count: 0,
            last_error: None,
        };

        live.device_item_index
            .insert((input.device_id, item_key.clone()), psid.clone());
        live.item_recent_index
            .insert(item_key, (psid.clone(), Instant::now()));
        live.sessions.insert(
            psid.clone(),
            LiveSession {
                rec: rec.clone(),
                last_progress_instant: Instant::now(),
                last_db_flush: Instant::now(),
            },
        );
        (rec, prewarm)
    };

    enqueue(WriteOp::UpsertSession(rec_snapshot.clone()));

    if let Some(pw) = linked_prewarm {
        enqueue(WriteOp::InsertEvent {
            play_session_id: psid.clone(),
            ts_ms: pw.ts_ms,
            kind: "prewarm".to_string(),
            duration_ms: Some(pw.elapsed_ms),
            summary: pw.summary,
            detail_json: Some(pw.detail.to_string()),
        });
    }

    let pbi_detail = json!({
        "totalMs": input.total_ms,
        "discoveryMs": input.discovery_ms,
        "probeMs": input.probe_ms,
        "subsMs": input.subs_ms,
        "probedCached": input.probed_cached,
        "sourcesCount": input.sources_count,
        "watchpartyHint": input.watchparty_hint,
    });
    enqueue(WriteOp::InsertEvent {
        play_session_id: psid.clone(),
        ts_ms: ts,
        kind: "playback_info".to_string(),
        duration_ms: Some(input.total_ms as i64),
        summary: format!(
            "PlaybackInfo {}ms (disc {}ms, probe {}ms, subs {}ms, {} sources{})",
            input.total_ms,
            input.discovery_ms,
            input.probe_ms,
            input.subs_ms,
            input.sources_count,
            if input.probed_cached { ", cached" } else { "" }
        ),
        detail_json: Some(pbi_detail.to_string()),
    });

    if let Some(hint) = input.watchparty_hint {
        enqueue(WriteOp::InsertEvent {
            play_session_id: psid,
            ts_ms: ts,
            kind: "watchparty_hint".to_string(),
            duration_ms: None,
            summary: hint,
            detail_json: None,
        });
    }

    broadcast_sse("session_update", || json!(rec_snapshot));
}

pub fn record_playback_started(
    play_session_id: &str,
    user_id: Uuid,
    username: &str,
    device_id: &str,
    client_app: &str,
    item_id: Uuid,
    title: &str,
    source_name: Option<String>,
    play_method: Option<String>,
    position_secs: f64,
    runtime_secs: Option<i64>,
) {
    let psid = normalize_psid(play_session_id);
    if psid.is_empty() {
        return;
    }
    let ts = now_ms();
    let item_key = item_id.simple().to_string();

    let rec_snapshot = {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let entry = live.sessions.entry(psid.clone()).or_insert_with(|| {
            LiveSession {
                rec: SessionRecord {
                    play_session_id: psid.clone(),
                    user_id: user_id.simple().to_string(),
                    username: username.to_string(),
                    device_id: device_id.to_string(),
                    client_app: client_app.to_string(),
                    client_ip: "-".to_string(),
                    network_label: "Unknown".to_string(),
                    item_id: item_id.to_string(),
                    title: title.to_string(),
                    series_name: None,
                    season_num: None,
                    episode_num: None,
                    media_kind: None,
                    stream_id: None,
                    source_name: source_name.clone(),
                    container: None,
                    video_codec: None,
                    audio_codec: None,
                    file_size_bytes: None,
                    runtime_secs,
                    play_method: play_method.clone(),
                    watchparty_room_id: None,
                    watchparty_hint: None,
                    status: "playing".to_string(),
                    started_at: ts,
                    updated_at: ts,
                    ended_at: None,
                    start_pos_secs: position_secs,
                    last_pos_secs: position_secs,
                    active_play_secs: 0.0,
                    percent_watched: 0.0,
                    pbi_total_ms: None,
                    pbi_discovery_ms: None,
                    pbi_probe_ms: None,
                    pbi_subs_ms: None,
                    pbi_probed_cached: None,
                    pbi_sources_count: None,
                    fs_head_hits: 0,
                    fs_tail_hits: 0,
                    fs_resume_hits: 0,
                    fs_bytes_ram: 0,
                    fs_redirects_307: 0,
                    fs_proxy_hits: 0,
                    wyzie_calls: 0,
                    failover_count: 0,
                    error_count: 0,
                    last_error: None,
                },
                last_progress_instant: Instant::now(),
                last_db_flush: Instant::now(),
            }
        });
        entry.rec.status = "playing".to_string();
        entry.rec.updated_at = ts;
        if entry.rec.title.is_empty() {
            entry.rec.title = title.to_string();
        }
        if entry.rec.source_name.is_none() {
            entry.rec.source_name = source_name.clone();
        }
        if play_method.is_some() {
            entry.rec.play_method = play_method.clone();
        }
        if entry.rec.runtime_secs.is_none() {
            entry.rec.runtime_secs = runtime_secs;
        }
        entry.rec.start_pos_secs = position_secs;
        entry.rec.last_pos_secs = position_secs;
        if let Some(rt) = entry.rec.runtime_secs.filter(|&r| r > 0) {
            entry.rec.percent_watched = ((position_secs / rt as f64) * 100.0).clamp(0.0, 100.0);
        }
        entry.last_progress_instant = Instant::now();
        entry.last_db_flush = Instant::now();

        let snap = entry.rec.clone();
        live.device_item_index
            .insert((device_id.to_string(), item_key.clone()), psid.clone());
        live.item_recent_index
            .insert(item_key, (psid.clone(), Instant::now()));
        snap
    };

    enqueue(WriteOp::UpsertSession(rec_snapshot.clone()));
    enqueue(WriteOp::InsertEvent {
        play_session_id: psid,
        ts_ms: ts,
        kind: "play_start".to_string(),
        duration_ms: None,
        summary: format!(
            "Playback started ({}, pos {:.0}s)",
            rec_snapshot.play_method.as_deref().unwrap_or("DirectPlay"),
            position_secs
        ),
        detail_json: Some(
            json!({
                "positionSecs": position_secs,
                "playMethod": rec_snapshot.play_method,
                "client": client_app,
            })
            .to_string(),
        ),
    });
    broadcast_sse("session_update", || json!(rec_snapshot));
}

pub fn record_playback_progress(
    play_session_id: &str,
    position_secs: f64,
    is_paused: bool,
) {
    let psid = normalize_psid(play_session_id);
    if psid.is_empty() {
        return;
    }
    let ts = now_ms();
    let mut state_change: Option<&'static str> = None;
    let mut flush_rec: Option<SessionRecord> = None;

    {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = live.sessions.get_mut(&psid) else {
            return;
        };
        let now_inst = Instant::now();
        let was_playing = entry.rec.status == "playing";
        if was_playing {
            let delta = now_inst
                .duration_since(entry.last_progress_instant)
                .as_secs_f64()
                .min(MAX_PROGRESS_DELTA_SECS);
            entry.rec.active_play_secs += delta;
        }
        entry.last_progress_instant = now_inst;
        entry.rec.last_pos_secs = position_secs;
        entry.rec.updated_at = ts;
        if let Some(rt) = entry.rec.runtime_secs.filter(|&r| r > 0) {
            entry.rec.percent_watched = ((position_secs / rt as f64) * 100.0).clamp(0.0, 100.0);
        }

        let new_status = if is_paused { "paused" } else { "playing" };
        if entry.rec.status != new_status {
            let was_pending = entry.rec.status == "pending";
            entry.rec.status = new_status.to_string();
            state_change = Some(if is_paused {
                "pause"
            } else if was_pending {
                "play_start"
            } else {
                "resume"
            });
        }

        if state_change.is_some() || entry.last_db_flush.elapsed() >= Duration::from_secs(15) {
            entry.last_db_flush = now_inst;
            flush_rec = Some(entry.rec.clone());
        }
    }

    if let Some(kind) = state_change {
        enqueue(WriteOp::InsertEvent {
            play_session_id: psid,
            ts_ms: ts,
            kind: kind.to_string(),
            duration_ms: None,
            summary: format!(
                "{} at {:.0}s",
                match kind {
                    "pause" => "Paused",
                    "play_start" => "Playback started",
                    _ => "Resumed",
                },
                position_secs
            ),
            detail_json: None,
        });
    }
    if let Some(rec) = flush_rec {
        enqueue(WriteOp::UpsertSession(rec.clone()));
        broadcast_sse("session_update", || json!(rec));
    }
}

pub fn record_playback_stopped(play_session_id: &str, final_position_secs: Option<f64>) {
    let psid = normalize_psid(play_session_id);
    if psid.is_empty() {
        return;
    }
    let ts = now_ms();
    let rec_snapshot = {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(mut entry) = live.sessions.remove(&psid) else {
            return;
        };
        if entry.rec.status == "playing" {
            let delta = Instant::now()
                .duration_since(entry.last_progress_instant)
                .as_secs_f64()
                .min(MAX_PROGRESS_DELTA_SECS);
            entry.rec.active_play_secs += delta;
        }
        if let Some(pos) = final_position_secs {
            entry.rec.last_pos_secs = pos;
        }
        if let Some(rt) = entry.rec.runtime_secs.filter(|&r| r > 0) {
            entry.rec.percent_watched =
                ((entry.rec.last_pos_secs / rt as f64) * 100.0).clamp(0.0, 100.0);
        }
        entry.rec.status = "stopped".to_string();
        entry.rec.updated_at = ts;
        entry.rec.ended_at = Some(ts);

        live.device_item_index.retain(|_, v| v != &psid);
        live.item_recent_index.retain(|_, (v, _)| v != &psid);
        entry.rec
    };

    enqueue(WriteOp::UpsertSession(rec_snapshot.clone()));
    enqueue(WriteOp::InsertEvent {
        play_session_id: psid,
        ts_ms: ts,
        kind: "stop".to_string(),
        duration_ms: None,
        summary: format!(
            "Stopped at {:.0}s (played {:.0}s, {:.0}%)",
            rec_snapshot.last_pos_secs, rec_snapshot.active_play_secs, rec_snapshot.percent_watched
        ),
        detail_json: Some(
            json!({
                "lastPosSecs": rec_snapshot.last_pos_secs,
                "activePlaySecs": rec_snapshot.active_play_secs,
                "percentWatched": rec_snapshot.percent_watched,
            })
            .to_string(),
        ),
    });
    broadcast_sse("session_stopped", || json!(rec_snapshot));
}

/// Correlates a `/videos/:id/stream` Fast-Start or proxy event to the active
/// session via `(device_id, item_id)` or fallback `item_id`.
pub fn record_stream_delivery_event(
    device_id: Option<&str>,
    item_id: Uuid,
    kind: &str, // "head" | "tail" | "resume" | "redirect_307" | "proxy"
    bytes: usize,
    latency_ms: Option<i64>,
    detail: Value,
) {
    let item_key = item_id.simple().to_string();
    let ts = now_ms();

    let resolved = {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let psid = device_id
            .and_then(|d| live.device_item_index.get(&(d.to_string(), item_key.clone())).cloned())
            .or_else(|| {
                live.item_recent_index
                    .get(&item_key)
                    .filter(|(_, inst)| inst.elapsed() <= Duration::from_secs(STALE_ACTIVE_SESSION_SECS))
                    .map(|(p, _)| p.clone())
            });
        let Some(psid) = psid else {
            return;
        };
        let Some(entry) = live.sessions.get_mut(&psid) else {
            return;
        };
        match kind {
            "head" => {
                entry.rec.fs_head_hits += 1;
                entry.rec.fs_bytes_ram += bytes as i64;
            }
            "tail" => {
                entry.rec.fs_tail_hits += 1;
                entry.rec.fs_bytes_ram += bytes as i64;
            }
            "resume" => {
                entry.rec.fs_resume_hits += 1;
                entry.rec.fs_bytes_ram += bytes as i64;
            }
            "redirect_307" => {
                entry.rec.fs_redirects_307 += 1;
            }
            "proxy" => {
                entry.rec.fs_proxy_hits += 1;
            }
            _ => {}
        }
        entry.rec.updated_at = ts;
        (psid, entry.rec.clone())
    };

    let (psid, rec_snapshot) = resolved;
    let (ev_kind, summary) = match kind {
        "head" => (
            "fast_start_hit",
            format!("Fast-Start HEAD hit ({:.2} MB from RAM)", bytes as f64 / 1_048_576.0),
        ),
        "tail" => (
            "fast_start_hit",
            format!("Fast-Start TAIL/Cues hit ({:.2} MB from RAM)", bytes as f64 / 1_048_576.0),
        ),
        "resume" => (
            "fast_start_hit",
            format!("Fast-Start RESUME hit ({:.2} MB from RAM)", bytes as f64 / 1_048_576.0),
        ),
        "redirect_307" => (
            "cdn_redirect",
            "307 Direct CDN handoff".to_string(),
        ),
        "proxy" => (
            "proxy_fallback",
            "Proxied via Remux (uncached/fallback)".to_string(),
        ),
        other => (other, other.to_string()),
    };

    enqueue(WriteOp::UpsertSession(rec_snapshot.clone()));
    enqueue(WriteOp::InsertEvent {
        play_session_id: psid,
        ts_ms: ts,
        kind: ev_kind.to_string(),
        duration_ms: latency_ms,
        summary,
        detail_json: Some(detail.to_string()),
    });
    broadcast_sse("session_update", || json!(rec_snapshot));
}

pub fn record_wyzie_call(item_id: Option<Uuid>, detail: &str) {
    let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
    live.wyzie_total += 1;
    if let Some(item_id) = item_id {
        let key = item_id.simple().to_string();
        if let Some((psid, _)) = live.item_recent_index.get(&key).cloned() {
            if let Some(entry) = live.sessions.get_mut(&psid) {
                entry.rec.wyzie_calls += 1;
                let rec = entry.rec.clone();
                drop(live);
                enqueue(WriteOp::UpsertSession(rec));
                enqueue(WriteOp::InsertEvent {
                    play_session_id: psid,
                    ts_ms: now_ms(),
                    kind: "subtitle_fetch".to_string(),
                    duration_ms: None,
                    summary: format!("Wyzie subtitle fetch: {detail}"),
                    detail_json: None,
                });
            }
        }
    }
}

pub fn record_dead_stream_rejection(item_id: Option<Uuid>, reason: &str) {
    let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
    live.dead_stream_rejections += 1;
    if let Some(item_id) = item_id {
        let key = item_id.simple().to_string();
        if let Some((psid, _)) = live.item_recent_index.get(&key).cloned() {
            if let Some(entry) = live.sessions.get_mut(&psid) {
                entry.rec.failover_count += 1;
                entry.rec.last_error = Some(reason.to_string());
                let rec = entry.rec.clone();
                drop(live);
                enqueue(WriteOp::UpsertSession(rec));
                enqueue(WriteOp::InsertEvent {
                    play_session_id: psid,
                    ts_ms: now_ms(),
                    kind: "failover".to_string(),
                    duration_ms: None,
                    summary: format!("Dead stream rejected: {reason}"),
                    detail_json: None,
                });
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Query helpers for /telemetry/api/*
// ---------------------------------------------------------------------------

fn sweep_stale_live_sessions() {
    let mut expired: Vec<SessionRecord> = Vec::new();
    {
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        let stale_ids: Vec<String> = live
            .sessions
            .iter()
            .filter(|(_, s)| {
                let ttl = if s.rec.status == "pending" {
                    STALE_PENDING_SESSION_SECS
                } else {
                    STALE_ACTIVE_SESSION_SECS
                };
                s.last_progress_instant.elapsed() > Duration::from_secs(ttl)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for id in stale_ids {
            if let Some(mut s) = live.sessions.remove(&id) {
                s.rec.status = "stopped".to_string();
                s.rec.ended_at = Some(s.rec.updated_at);
                expired.push(s.rec);
            }
        }
        // Prune lookup indices pointing to evicted sessions or expired prewarms
        let active_keys: std::collections::HashSet<String> =
            live.sessions.keys().cloned().collect();
        live.device_item_index
            .retain(|_, psid| active_keys.contains(psid));
        live.item_recent_index
            .retain(|_, (psid, _)| active_keys.contains(psid));
        live.recent_prewarms
            .retain(|_, p| p.instant.elapsed() <= Duration::from_secs(PREWARM_LINK_WINDOW_SECS));
    }
    for rec in expired {
        enqueue(WriteOp::UpsertSession(rec));
    }
}

pub fn active_sessions_snapshot() -> Vec<SessionRecord> {
    sweep_stale_live_sessions();
    let live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
    let mut out: Vec<SessionRecord> = live
        .sessions
        .values()
        .filter(|s| s.rec.status != "pending")
        .map(|s| s.rec.clone())
        .collect();
    out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    out
}

pub fn upstream_counters() -> (u64, u64) {
    let live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
    (live.wyzie_total, live.dead_stream_rejections)
}

fn row_to_session(r: &sqlx::sqlite::SqliteRow) -> SessionRecord {
    SessionRecord {
        play_session_id: r.get("play_session_id"),
        user_id: r.get("user_id"),
        username: r.get("username"),
        device_id: r.get("device_id"),
        client_app: r.get("client_app"),
        client_ip: r.get("client_ip"),
        network_label: r.get("network_label"),
        item_id: r.get("item_id"),
        title: r.get("title"),
        series_name: r.get("series_name"),
        season_num: r.get("season_num"),
        episode_num: r.get("episode_num"),
        media_kind: r.get("media_kind"),
        stream_id: r.get("stream_id"),
        source_name: r.get("source_name"),
        container: r.get("container"),
        video_codec: r.get("video_codec"),
        audio_codec: r.get("audio_codec"),
        file_size_bytes: r.get("file_size_bytes"),
        runtime_secs: r.get("runtime_secs"),
        play_method: r.get("play_method"),
        watchparty_room_id: r.get("watchparty_room_id"),
        watchparty_hint: r.get("watchparty_hint"),
        status: r.get("status"),
        started_at: r.get("started_at"),
        updated_at: r.get("updated_at"),
        ended_at: r.get("ended_at"),
        start_pos_secs: r.get("start_pos_secs"),
        last_pos_secs: r.get("last_pos_secs"),
        active_play_secs: r.get("active_play_secs"),
        percent_watched: r.get("percent_watched"),
        pbi_total_ms: r.get("pbi_total_ms"),
        pbi_discovery_ms: r.get("pbi_discovery_ms"),
        pbi_probe_ms: r.get("pbi_probe_ms"),
        pbi_subs_ms: r.get("pbi_subs_ms"),
        pbi_probed_cached: r.get::<Option<i64>, _>("pbi_probed_cached").map(|v| v != 0),
        pbi_sources_count: r.get("pbi_sources_count"),
        fs_head_hits: r.get("fs_head_hits"),
        fs_tail_hits: r.get("fs_tail_hits"),
        fs_resume_hits: r.get("fs_resume_hits"),
        fs_bytes_ram: r.get("fs_bytes_ram"),
        fs_redirects_307: r.get("fs_redirects_307"),
        fs_proxy_hits: r.get("fs_proxy_hits"),
        wyzie_calls: r.get("wyzie_calls"),
        failover_count: r.get("failover_count"),
        error_count: r.get("error_count"),
        last_error: r.get("last_error"),
    }
}

pub async fn query_sessions(
    limit: i64,
    user_filter: Option<&str>,
    network_filter: Option<&str>,
) -> Vec<SessionRecord> {
    let Some(pool) = pool() else {
        return active_sessions_snapshot();
    };
    let rows = match (
        user_filter.filter(|u| !u.is_empty()),
        network_filter.filter(|n| !n.is_empty()),
    ) {
        (Some(u), Some(n)) => {
            sqlx::query("SELECT * FROM sessions WHERE username = ?1 AND network_label = ?2 ORDER BY started_at DESC LIMIT ?3")
                .bind(u)
                .bind(n)
                .bind(limit.clamp(1, 500))
                .fetch_all(pool)
                .await
        }
        (Some(u), None) => {
            sqlx::query("SELECT * FROM sessions WHERE username = ?1 ORDER BY started_at DESC LIMIT ?2")
                .bind(u)
                .bind(limit.clamp(1, 500))
                .fetch_all(pool)
                .await
        }
        (None, Some(n)) => {
            sqlx::query("SELECT * FROM sessions WHERE network_label = ?1 ORDER BY started_at DESC LIMIT ?2")
                .bind(n)
                .bind(limit.clamp(1, 500))
                .fetch_all(pool)
                .await
        }
        (None, None) => {
            sqlx::query("SELECT * FROM sessions ORDER BY started_at DESC LIMIT ?1")
                .bind(limit.clamp(1, 500))
                .fetch_all(pool)
                .await
        }
    };
    match rows {
        Ok(rows) => rows.iter().map(row_to_session).collect(),
        Err(_) => Vec::new(),
    }
}

pub async fn query_session_detail(psid: &str) -> Option<(SessionRecord, Vec<SessionEventRecord>)> {
    let pool = pool()?;
    let norm = normalize_psid(psid);
    let row = sqlx::query("SELECT * FROM sessions WHERE play_session_id = ?1")
        .bind(&norm)
        .fetch_optional(pool)
        .await
        .ok()??;
    let session = row_to_session(&row);
    let ev_rows = sqlx::query(
        "SELECT id, play_session_id, ts_ms, kind, duration_ms, summary, detail_json FROM session_events WHERE play_session_id = ?1 ORDER BY ts_ms ASC, id ASC",
    )
    .bind(&norm)
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    let events = ev_rows
        .iter()
        .map(|r| SessionEventRecord {
            id: r.get("id"),
            play_session_id: r.get("play_session_id"),
            ts_ms: r.get("ts_ms"),
            kind: r.get("kind"),
            duration_ms: r.get("duration_ms"),
            summary: r.get("summary"),
            detail_json: r.get("detail_json"),
        })
        .collect();
    Some((session, events))
}

pub async fn query_analytics(days: Option<i64>) -> Value {
    let Some(pool) = pool() else {
        return json!({ "users": [], "topTitles": [], "networks": [], "clients": [] });
    };
    let since_ms = days
        .filter(|&d| d > 0)
        .map(|d| now_ms() - d * 86_400 * 1000)
        .unwrap_or(0);

    let users_fut = sqlx::query(
        r#"
        SELECT username,
               COUNT(*) AS plays,
               COALESCE(SUM(active_play_secs), 0) AS total_play_secs,
               COALESCE(AVG(pbi_total_ms), 0) AS avg_pbi_ms,
               COALESCE(SUM(fs_head_hits + fs_tail_hits + fs_resume_hits), 0) AS ram_hits,
               COALESCE(SUM(fs_redirects_307), 0) AS cdn_redirects,
               COALESCE(SUM(fs_proxy_hits), 0) AS proxy_hits
        FROM sessions
        WHERE started_at >= ?1 AND (status != 'pending' OR active_play_secs > 0)
        GROUP BY username
        ORDER BY total_play_secs DESC
        "#,
    )
    .bind(since_ms)
    .fetch_all(pool);

    let titles_fut = sqlx::query(
        r#"
        SELECT COALESCE(series_name, title) AS display_title,
               COUNT(*) AS plays,
               COALESCE(SUM(active_play_secs), 0) AS total_play_secs
        FROM sessions
        WHERE started_at >= ?1 AND title != '' AND (status != 'pending' OR active_play_secs > 0)
        GROUP BY display_title
        ORDER BY total_play_secs DESC, plays DESC
        LIMIT 12
        "#,
    )
    .bind(since_ms)
    .fetch_all(pool);

    let net_fut = sqlx::query(
        r#"
        SELECT network_label,
               COUNT(*) AS plays,
               COALESCE(SUM(active_play_secs), 0) AS total_play_secs,
               COALESCE(SUM(fs_bytes_ram), 0) AS bytes_ram
        FROM sessions
        WHERE started_at >= ?1 AND (status != 'pending' OR active_play_secs > 0)
        GROUP BY network_label
        ORDER BY plays DESC
        "#,
    )
    .bind(since_ms)
    .fetch_all(pool);

    let client_fut = sqlx::query(
        r#"
        SELECT client_app,
               COUNT(*) AS plays,
               COALESCE(SUM(active_play_secs), 0) AS total_play_secs
        FROM sessions
        WHERE started_at >= ?1 AND (status != 'pending' OR active_play_secs > 0)
        GROUP BY client_app
        ORDER BY plays DESC
        "#,
    )
    .bind(since_ms)
    .fetch_all(pool);

    let (users_res, titles_res, net_res, client_res) =
        tokio::join!(users_fut, titles_fut, net_fut, client_fut);
    let users_rows = users_res.unwrap_or_default();
    let titles_rows = titles_res.unwrap_or_default();
    let net_rows = net_res.unwrap_or_default();
    let client_rows = client_res.unwrap_or_default();

    let users: Vec<Value> = users_rows
        .iter()
        .map(|r| {
            let secs: f64 = r.get("total_play_secs");
            json!({
                "username": r.get::<String, _>("username"),
                "plays": r.get::<i64, _>("plays"),
                "totalPlaySecs": secs.round() as i64,
                "totalPlayHours": (secs / 3600.0 * 100.0).round() / 100.0,
                "avgPbiMs": r.get::<f64, _>("avg_pbi_ms").round() as i64,
                "ramHits": r.get::<i64, _>("ram_hits"),
                "cdnRedirects": r.get::<i64, _>("cdn_redirects"),
                "proxyHits": r.get::<i64, _>("proxy_hits"),
            })
        })
        .collect();

    let top_titles: Vec<Value> = titles_rows
        .iter()
        .map(|r| {
            let secs: f64 = r.get("total_play_secs");
            json!({
                "title": r.get::<String, _>("display_title"),
                "plays": r.get::<i64, _>("plays"),
                "totalPlaySecs": secs.round() as i64,
            })
        })
        .collect();

    let networks: Vec<Value> = net_rows
        .iter()
        .map(|r| {
            json!({
                "network": r.get::<String, _>("network_label"),
                "plays": r.get::<i64, _>("plays"),
                "totalPlaySecs": r.get::<f64, _>("total_play_secs").round() as i64,
                "mbFromRam": (r.get::<i64, _>("bytes_ram") as f64 / 1_048_576.0 * 10.0).round() / 10.0,
            })
        })
        .collect();

    let clients: Vec<Value> = client_rows
        .iter()
        .map(|r| {
            json!({
                "client": r.get::<String, _>("client_app"),
                "plays": r.get::<i64, _>("plays"),
                "totalPlaySecs": r.get::<f64, _>("total_play_secs").round() as i64,
            })
        })
        .collect();

    json!({
        "days": days,
        "users": users,
        "topTitles": top_titles,
        "networks": networks,
        "clients": clients,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subnet_labeling_and_privacy_checks() {
        assert_eq!(label_for_ip("127.0.0.1"), "Localhost");
        assert_eq!(label_for_ip("10.0.0.5"), "LAN");
        assert_eq!(label_for_ip("8.8.8.8"), "Remote");

        assert!(is_private_ip("192.168.0.15"));
        assert!(is_private_ip("192.168.1.107"));
        assert!(is_private_ip("192.168.4.3"));
        assert!(is_private_ip("100.64.0.5"));
        assert!(is_private_ip("127.0.0.1"));
        assert!(!is_private_ip("203.0.113.42"));
        assert!(!is_private_ip(""));
        assert!(!is_private_ip("-"));
    }

    #[test]
    fn normalize_psid_strips_media_prefixes() {
        assert_eq!(normalize_psid("video-abc123"), "abc123");
        assert_eq!(normalize_psid("audio-xyz"), "xyz");
        assert_eq!(normalize_psid("plain123"), "plain123");
    }
}

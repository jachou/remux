use std::{
    collections::{HashMap, HashSet},
    sync::{LazyLock, Mutex, Once},
};

use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Datelike, Duration, Utc};
use rand::Rng;
use remux_macros::{delete, get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;
use tracing::info;
use uuid::Uuid;

use crate::{
    AppState,
    db::{self, MediaKind, auth},
};

const MAX_ROOMS: usize = 200;
const RING_SIZE: usize = 200;
const CHAT_HISTORY: usize = 50;
const CHAT_MAX_LENGTH: usize = 500;
const MAX_WAIT_SECONDS: i64 = 25;
const MAX_PIN_FAILURES: usize = 5;
const MAX_SUGGESTIONS: usize = 50;
const MAX_MEMBERS: usize = 20;
const CODE_ALPHABET: &[u8] = b"23456789ABCDEFGHJKMNPQRSTUVWXYZ";

const DISCONNECT_AFTER_SECS: i64 = 35;
const REMOVE_AFTER_SECS: i64 = 120;
const READY_WAIT_SECS: i64 = 10;
const PIN_WINDOW_SECS: i64 = 60;
const END_SLACK_SECONDS: f64 = 2.0;
const END_GRACE_SECS: i64 = 5;
const HOST_SETTLE_SECS: i64 = 2;
const LINGER_SECS: i64 = 120;

const REACTIONS: [&str; 6] = ["love", "haha", "wow", "sad", "fire", "popcorn"];
const STATUSES: [&str; 6] = [
    "joining",
    "ready",
    "in_sync",
    "catching_up",
    "buffering",
    "not_watching",
];
const POLICIES: [&str; 3] = ["host_only", "guests_can_pause", "everyone"];

static ENGINE: LazyLock<Mutex<EngineState>> = LazyLock::new(|| Mutex::new(EngineState::default()));
static SWEEP_STARTED: Once = Once::new();

fn ensure_sweep_started() {
    SWEEP_STARTED.call_once(|| {
        tokio::spawn(async {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
                eng.sweep(Utc::now());
            }
        });
    });
}

fn fmt_time(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn new_id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn new_token() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn normalize_code(input: &str) -> Option<String> {
    let code: String = input
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if code.len() != 6 {
        return None;
    }
    if code.bytes().all(|b| CODE_ALPHABET.contains(&b)) {
        Some(code)
    } else {
        None
    }
}

fn is_pin(pin: &str) -> bool {
    (4..=8).contains(&pin.len()) && pin.bytes().all(|b| b.is_ascii_digit())
}

fn clean_chat(text: &str) -> String {
    let kept: String = text
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_string();
    let mut out = String::new();
    let mut units = 0usize;
    for ch in kept.chars() {
        let len = ch.len_utf16();
        if units + len > CHAT_MAX_LENGTH {
            break;
        }
        out.push(ch);
        units += len;
    }
    out.trim_end().to_string()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Debug, Clone)]
struct Caller {
    user_id: String,
    device_id: String,
    name: String,
    client: String,
    public_base: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchPartyStreamHint {
    /// True when at least one active room member is a browser/web client that
    /// cannot Direct Play MKV/HEVC, so all room members should prefer the best
    /// browser-compatible MP4 (H.264 + AAC/MP3) source when available.
    pub prefer_browser_compatible: bool,
    /// Effective stream UUID already chosen/playing in the room, if any.
    pub active_stream_id: Option<Uuid>,
}

pub(crate) fn is_browser_client(app_name: &str) -> bool {
    let lower = app_name.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    if lower.contains("tvos")
        || lower.contains("ios")
        || lower.contains("android")
        || lower.contains("macos")
        || lower.contains("windows")
        || lower.contains("linux")
        || lower.contains("infuse")
        || lower.contains("swiftfin")
    {
        return false;
    }
    lower.contains("web")
        || lower.contains("github")
        || lower.contains("browser")
        || lower.contains("chrome")
        || lower.contains("safari")
        || lower.contains("firefox")
        || lower.contains("edge")
}

/// Returns a Watch Party stream-selection hint if `user_id` is an active member
/// of an open room that currently has `item_id` staged or playing.
pub fn stream_hint_for(user_id: Uuid, item_id: Uuid) -> Option<WatchPartyStreamHint> {
    let uid = user_id.simple().to_string();
    let eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    for r in eng.rooms.values() {
        if r.is_closed() {
            continue;
        }
        let matches_item = r
            .content_id
            .as_deref()
            .and_then(|s| Uuid::parse_str(s).ok())
            == Some(item_id);
        if !matches_item {
            continue;
        }
        let active = r.active_indices();
        let is_member = active.iter().any(|&i| r.members[i].caller.user_id == uid);
        if !is_member {
            continue;
        }
        let prefer_browser_compatible = active
            .iter()
            .any(|&i| is_browser_client(&r.members[i].caller.client));
        return Some(WatchPartyStreamHint {
            prefer_browser_compatible,
            active_stream_id: r.pinned_source_id,
        });
    }
    None
}

/// Records the effective stream UUID chosen for `item_id` in the user's active
/// Watch Party room so subsequent participants prefer the same stream when
/// compatible. `override_existing` allows an explicit version pick by the host
/// to replace the room's pinned stream.
pub fn record_active_stream(
    user_id: Uuid,
    item_id: Uuid,
    stream_id: Uuid,
    override_existing: bool,
) {
    let uid = user_id.simple().to_string();
    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    for r in eng.rooms.values_mut() {
        if r.is_closed() {
            continue;
        }
        let matches_item = r
            .content_id
            .as_deref()
            .and_then(|s| Uuid::parse_str(s).ok())
            == Some(item_id);
        if !matches_item {
            continue;
        }
        let active = r.active_indices();
        let member_idx = active.iter().copied().find(|&i| r.members[i].caller.user_id == uid);
        if let Some(idx) = member_idx {
            let is_host = r.members[idx].id == r.host_id;
            if r.pinned_source_id.is_none() || (override_existing && is_host) {
                r.pinned_source_id = Some(stream_id);
            }
            return;
        }
    }
}

/// Snapshot of active and recently-lingering Watch Party rooms for `/telemetry`.
pub fn rooms_telemetry_json() -> Value {
    let now = Utc::now();
    let eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let mut rooms: Vec<Value> = eng
        .rooms
        .values()
        .map(|r| {
            let active = r.active_indices();
            let members: Vec<Value> = active
                .iter()
                .map(|&i| {
                    let m = &r.members[i];
                    json!({
                        "username": m.caller.name,
                        "client": m.caller.client,
                        "isBrowser": is_browser_client(&m.caller.client),
                        "isHost": m.id == r.host_id,
                        "connected": m.connected,
                        "status": m.status,
                    })
                })
                .collect();
            json!({
                "roomId": r.id,
                "code": r.code,
                "phase": r.phase,
                "playbackState": r.playback_state,
                "closed": r.is_closed(),
                "contentId": r.content_id,
                "title": r.item.as_ref().map(|it| it.title.clone()),
                "pinnedSourceId": r.pinned_source_id.map(|u| u.to_string()),
                "positionSecs": round3(r.position(now)),
                "isPaused": r.is_paused,
                "memberCount": members.len(),
                "members": members,
                "createdAtMs": r.created_at.timestamp_millis(),
            })
        })
        .collect();
    rooms.sort_by(|a, b| {
        let ac = a["closed"].as_bool().unwrap_or(false);
        let bc = b["closed"].as_bool().unwrap_or(false);
        ac.cmp(&bc).then_with(|| {
            b["createdAtMs"]
                .as_i64()
                .cmp(&a["createdAtMs"].as_i64())
        })
    });
    json!({ "rooms": rooms })
}

fn caller_from(session: &auth::AuthSession, headers: &HeaderMap) -> Caller {
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|p| p == "http" || p == "https")
        .unwrap_or_else(|| "http".to_string());
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get("host"))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let public_base = if host.is_empty() {
        String::new()
    } else {
        format!("{proto}://{host}")
    };
    Caller {
        user_id: session.user.id.simple().to_string(),
        device_id: session.device.id.clone(),
        name: session.user.username.clone(),
        client: session.device.app_name.clone(),
        public_base,
    }
}

fn room_token_from(headers: &HeaderMap) -> String {
    headers
        .get("x-moonfin-room-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn parse_optional_json<T: Default + for<'de> Deserialize<'de>>(
    body: &Bytes,
) -> Result<T, Response> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice::<T>(body)
        .map_err(|_| fail("bad_request", "The body isn't valid JSON."))
}

fn fail(code: &str, message: &str) -> Response {
    fail_after(code, message, 0)
}

fn fail_after(code: &str, message: &str, retry_after: i64) -> Response {
    let status = match code {
        "disabled" | "pin_required" | "wrong_pin" | "no_access" | "not_host" | "not_allowed" => {
            StatusCode::FORBIDDEN
        }
        "not_found" => StatusCode::NOT_FOUND,
        "too_many_attempts" | "rate_limited" => StatusCode::TOO_MANY_REQUESTS,
        "full" => StatusCode::CONFLICT,
        _ => StatusCode::BAD_REQUEST,
    };
    let mut body = json!({
        "code": code,
        "message": message,
    });
    if retry_after > 0 {
        body["retry_after_seconds"] = json!(retry_after);
    }
    (status, Json(body)).into_response()
}

#[derive(Debug, Clone)]
struct ItemInfo {
    id: String,
    title: String,
    item_type: String,
    series_name: Option<String>,
    season: Option<i32>,
    episode: Option<i32>,
    year: Option<i32>,
    runtime_seconds: Option<f64>,
}

impl ItemInfo {
    fn label(&self) -> String {
        if let (Some(series), Some(s), Some(e)) = (&self.series_name, self.season, self.episode) {
            if !series.is_empty() {
                return format!("{series} · S{s}:E{e}");
            }
        }
        self.title.clone()
    }
}

async fn find_item(state: &AppState, content_id: &str) -> Option<ItemInfo> {
    let uuid = Uuid::parse_str(content_id.trim()).ok()?;
    let media = db::Media::get_by_id(&state.ctx.db, &uuid).await.ok()??;
    let item_type = match media.kind {
        MediaKind::Movie => "Movie",
        MediaKind::Episode => "Episode",
        MediaKind::Series => "Series",
        MediaKind::Season => "Season",
        _ => "Video",
    }
    .to_string();
    let series_name = if media.kind == MediaKind::Episode {
        let series_id = media.grandparent_id.or(media.parent_id);
        if let Some(sid) = series_id {
            db::Media::get_by_id(&state.ctx.db, &sid)
                .await
                .ok()
                .flatten()
                .map(|m| m.title)
        } else {
            None
        }
    } else {
        None
    };
    let season = media.parent_idx.map(|v| v as i32);
    let episode = media.idx.map(|v| v as i32);
    let year = media.released_at.map(|d| d.year());
    let runtime_seconds = media.runtime.filter(|&r| r > 0).map(|r| r as f64);
    Some(ItemInfo {
        id: media.id.simple().to_string(),
        title: media.title,
        item_type,
        series_name,
        season,
        episode,
        year,
        runtime_seconds,
    })
}

#[derive(Debug, Clone)]
struct Bucket {
    per_second: f64,
    burst: f64,
    tokens: f64,
    at: Option<DateTime<Utc>>,
}

impl Bucket {
    fn new(per_second: f64, burst: f64) -> Self {
        Self {
            per_second,
            burst,
            tokens: burst,
            at: None,
        }
    }

    fn take(&mut self, now: DateTime<Utc>) -> bool {
        if let Some(prev) = self.at {
            let elapsed = ((now - prev).num_milliseconds().max(0) as f64) / 1000.0;
            self.tokens = (self.tokens + elapsed * self.per_second).min(self.burst);
        }
        self.at = Some(now);
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

#[derive(Debug, Clone)]
struct Entry {
    seq: i64,
    /// `None` means a room snapshot, rendered per member when read.
    msg: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
struct ChatEntry {
    id: String,
    member_id: String,
    display_name: String,
    text: String,
    sent_at: String,
}

#[derive(Debug, Clone)]
struct Suggestion {
    id: String,
    content_id: String,
    title: String,
    subtitle: String,
    created_at: DateTime<Utc>,
    votes: HashSet<String>,
}

#[derive(Debug, Clone)]
struct Member {
    id: String,
    token: String,
    caller: Caller,
    joined_at: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    connected: bool,
    status: String,
    session_id: Option<String>,
    no_access: bool,
    polls: usize,
    gone_at: Option<DateTime<Utc>>,
    private: Vec<Entry>,
    farewell: Option<Entry>,
    chat: Bucket,
    reaction: Bucket,
    transport: Bucket,
}

impl Member {
    fn new(caller: Caller, now: DateTime<Utc>) -> Self {
        Self {
            id: new_id(),
            token: new_token(),
            caller,
            joined_at: now,
            last_seen: now,
            connected: true,
            status: "joining".to_string(),
            session_id: None,
            no_access: false,
            polls: 0,
            gone_at: None,
            private: Vec::new(),
            farewell: None,
            chat: Bucket::new(1.0, 5.0),
            reaction: Bucket::new(4.0, 4.0),
            transport: Bucket::new(10.0, 10.0),
        }
    }

    fn is_gone(&self) -> bool {
        self.gone_at.is_some()
    }

    fn is_caller(&self, c: &Caller) -> bool {
        self.caller.user_id == c.user_id && self.caller.device_id == c.device_id
    }

    fn remember(&mut self, c: &Caller) {
        if !c.public_base.is_empty() {
            self.caller.public_base = c.public_base.clone();
        }
        if !c.client.is_empty() {
            self.caller.client = c.client.clone();
        }
    }
}

struct Room {
    id: String,
    code: String,
    created_at: DateTime<Utc>,
    phase: String,
    playback_state: String,
    mode: String,
    policy: String,
    revision: i32,
    content_id: Option<String>,
    pinned_source_id: Option<Uuid>,
    item: Option<ItemInfo>,
    is_paused: bool,
    anchor: f64,
    anchor_at: DateTime<Utc>,
    generation: i64,
    host_id: String,
    pin: Option<String>,
    wait_command_id: String,
    wait_started: Option<DateTime<Utc>>,
    wait_position: f64,
    wait_host_only: bool,
    wait_by_id: Option<String>,
    ready: HashSet<String>,
    seq: i64,
    dropped_through: i64,
    ring: Vec<Entry>,
    chat: Vec<ChatEntry>,
    suggestions: Vec<Suggestion>,
    pin_failures: HashMap<String, Vec<DateTime<Utc>>>,
    members: Vec<Member>,
    closed_at: Option<DateTime<Utc>>,
    ending_since: Option<DateTime<Utc>>,
    last_command_at: Option<DateTime<Utc>>,
    farewell: Option<Entry>,
    signal_tx: watch::Sender<i64>,
    signal_rx: watch::Receiver<i64>,
}

impl Room {
    fn is_closed(&self) -> bool {
        self.closed_at.is_some()
    }

    fn active_indices(&self) -> Vec<usize> {
        self.members
            .iter()
            .enumerate()
            .filter(|(_, m)| !m.is_gone())
            .map(|(i, _)| i)
            .collect()
    }

    fn ordered_indices(&self) -> Vec<usize> {
        let mut idx = self.active_indices();
        idx.sort_by(|&a, &b| {
            let ha = self.members[a].id == self.host_id;
            let hb = self.members[b].id == self.host_id;
            hb.cmp(&ha)
                .then_with(|| self.members[a].joined_at.cmp(&self.members[b].joined_at))
        });
        idx
    }

    fn host_member(&self) -> Option<&Member> {
        self.members.iter().find(|m| m.id == self.host_id)
    }

    fn position(&self, now: DateTime<Utc>) -> f64 {
        if self.playback_state == "playing" && !self.is_paused {
            let elapsed = ((now - self.anchor_at).num_milliseconds().max(0) as f64) / 1000.0;
            self.anchor + elapsed
        } else {
            self.anchor
        }
    }

    fn wake(&self) {
        let _ = self.signal_tx.send(self.seq);
    }

    fn append_msg(&mut self, msg: Option<Value>) -> Entry {
        self.seq += 1;
        let e = Entry { seq: self.seq, msg };
        self.ring.push(e.clone());
        while self.ring.len() > RING_SIZE {
            let dropped = self.ring.remove(0);
            self.dropped_through = dropped.seq;
        }
        self.wake();
        e
    }

    fn changed(&mut self) {
        self.append_msg(None);
    }

    fn push_private(&mut self, member_idx: usize, msg: Value) -> Entry {
        self.seq += 1;
        let e = Entry {
            seq: self.seq,
            msg: Some(msg),
        };
        let m = &mut self.members[member_idx];
        m.private.push(e.clone());
        if m.private.len() > 50 {
            m.private.remove(0);
        }
        self.wake();
        e
    }

    fn push_private_error(&mut self, member_idx: usize, code: &str, text: &str) {
        self.push_private(
            member_idx,
            json!({ "type": "error", "code": code, "message": text }),
        );
    }

    fn notice(kind: &str, member_id: &str, display_name: &str, content_title: Option<&str>) -> Value {
        let mut n = json!({
            "type": "notice",
            "kind": kind,
            "member_id": member_id,
            "display_name": display_name,
        });
        if let Some(title) = content_title {
            if !title.is_empty() {
                n["content_title"] = json!(title);
            }
        }
        n
    }

    fn end_wait_fields(&mut self) {
        self.wait_command_id.clear();
        self.wait_started = None;
        self.wait_host_only = false;
        self.wait_by_id = None;
        self.ready.clear();
    }

    fn emit_command(
        &mut self,
        action: &str,
        pos: f64,
        execute_at: DateTime<Utc>,
        state: &str,
        by: Option<(String, String)>,
        countdown: bool,
    ) -> String {
        self.last_command_at = Some(execute_at);
        let command_id = new_id();
        let (by_id, by_name) = match by {
            Some((id, name)) => (Some(id), Some(name)),
            None => (None, None),
        };
        let cmd = json!({
            "command_id": command_id,
            "generation": self.generation,
            "selection_revision": self.revision,
            "action": action,
            "position_seconds": round3(pos),
            "execute_at": fmt_time(execute_at),
            "playback_state": state,
            "session_id": Value::Null,
            "by_member_id": by_id,
            "by_display_name": by_name,
            "countdown": countdown,
        });
        self.append_msg(Some(json!({
            "type": "transport_command",
            "command": cmd,
        })));
        command_id
    }

    fn begin_wait(
        &mut self,
        by: Option<(String, String)>,
        pos: f64,
        host_only: bool,
        now: DateTime<Utc>,
    ) {
        self.playback_state = "waiting".to_string();
        self.is_paused = true;
        self.anchor = pos;
        self.anchor_at = now;
        self.wait_position = pos;
        self.wait_started = Some(now);
        self.wait_host_only = host_only;
        self.wait_by_id = by.as_ref().map(|(id, _)| id.clone());
        self.ready.clear();
        self.changed();
        let action = if host_only { "pause" } else { "seek" };
        let cmd_id = self.emit_command(
            action,
            pos,
            now + Duration::milliseconds(300),
            "waiting",
            by,
            false,
        );
        self.wait_command_id = cmd_id;
    }

    fn check_ready(&mut self, now: DateTime<Utc>) {
        if self.playback_state != "waiting" || self.wait_host_only {
            return;
        }
        for i in self.active_indices() {
            let m = &self.members[i];
            if m.connected && !m.no_access && !self.ready.contains(&m.id) {
                return;
            }
        }
        self.finish_wait(now);
    }

    fn finish_wait(&mut self, now: DateTime<Utc>) {
        let countdown = !self.wait_host_only;
        let delay = if countdown {
            Duration::seconds(3)
        } else {
            Duration::seconds(1)
        };
        if countdown {
            for i in self.active_indices() {
                let id = self.members[i].id.clone();
                if self.ready.contains(&id) {
                    self.members[i].status = "in_sync".to_string();
                }
            }
        }
        let execute_at = now + delay;
        let by = self.wait_by_id.as_ref().and_then(|wid| {
            self.members
                .iter()
                .find(|m| &m.id == wid)
                .map(|m| (m.id.clone(), m.caller.name.clone()))
        });
        let pos = self.wait_position;
        self.playback_state = "playing".to_string();
        self.is_paused = false;
        self.anchor = pos;
        self.anchor_at = execute_at;
        self.end_wait_fields();
        self.changed();
        self.emit_command("play", pos, execute_at, "playing", by, countdown);
    }

    fn back_to_lobby(&mut self, now: DateTime<Utc>) {
        self.phase = "lobby".to_string();
        self.playback_state = "idle".to_string();
        self.is_paused = true;
        self.revision += 1;
        self.generation += 1;
        self.anchor = 0.0;
        self.pinned_source_id = None;
        self.anchor_at = now;
        self.ending_since = None;
        self.end_wait_fields();
        for i in self.active_indices() {
            if !self.members[i].no_access {
                self.members[i].status = "ready".to_string();
            }
        }
        self.changed();
    }

    fn close_room(&mut self, reason: &str, now: DateTime<Utc>) {
        self.closed_at = Some(now);
        let entry = self.append_msg(Some(json!({
            "type": "room_closed",
            "reason": reason,
        })));
        self.farewell = Some(entry);
    }

    fn depart(&mut self, member_idx: usize, reason: &str, now: DateTime<Utc>) {
        let mid = self.members[member_idx].id.clone();
        let mname = self.members[member_idx].caller.name.clone();
        self.members[member_idx].gone_at = Some(now);
        self.ready.remove(&mid);
        if !reason.is_empty() {
            let entry = self.push_private(
                member_idx,
                json!({ "type": "removed", "reason": reason }),
            );
            self.members[member_idx].farewell = Some(entry);
        }
        self.append_msg(Some(Self::notice("left", &mid, &mname, None)));
        let active = self.active_indices();
        if active.is_empty() {
            self.close_room("empty", now);
            return;
        }
        if self.host_id == mid {
            let mut sorted = active;
            sorted.sort_by_key(|&i| self.members[i].joined_at);
            let next_idx = sorted
                .iter()
                .copied()
                .find(|&i| self.members[i].connected)
                .unwrap_or(sorted[0]);
            let next_id = self.members[next_idx].id.clone();
            let next_name = self.members[next_idx].caller.name.clone();
            self.host_id = next_id.clone();
            if self.wait_by_id.as_deref() == Some(mid.as_str()) {
                self.wait_by_id = Some(next_id.clone());
            }
            self.append_msg(Some(Self::notice("host_changed", &next_id, &next_name, None)));
        }
        self.changed();
        self.check_ready(now);
    }

    fn set_status(&mut self, member_idx: usize, status: &str) {
        if self.members[member_idx].no_access && status != "not_watching" {
            return;
        }
        if self.members[member_idx].status != status {
            self.members[member_idx].status = status.to_string();
            self.changed();
        }
    }

    fn seen(&mut self, member_idx: usize, now: DateTime<Utc>) {
        self.members[member_idx].last_seen = now;
        let mut update = !self.members[member_idx].connected;
        self.members[member_idx].connected = true;
        if self.members[member_idx].status == "joining"
            && self.phase == "lobby"
            && !self.members[member_idx].no_access
        {
            self.members[member_idx].status = "ready".to_string();
            update = true;
        }
        if update && !self.is_closed() && !self.members[member_idx].is_gone() {
            self.changed();
        }
    }

    fn suggestion_list(&self, me_id: Option<&str>) -> Vec<Value> {
        let mut list: Vec<&Suggestion> = self.suggestions.iter().collect();
        list.sort_by(|a, b| {
            b.votes
                .len()
                .cmp(&a.votes.len())
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
        list.into_iter()
            .map(|s| {
                json!({
                    "id": s.id,
                    "content_id": s.content_id,
                    "title": s.title,
                    "subtitle": s.subtitle,
                    "vote_count": s.votes.len(),
                    "voted_by_me": me_id.is_some_and(|id| s.votes.contains(id)),
                    "created_at": fmt_time(s.created_at),
                })
            })
            .collect()
    }

    fn suggestions_changed(&mut self) {
        let list = self.suggestion_list(None);
        self.append_msg(Some(json!({
            "type": "suggestions_update",
            "suggestions": list,
        })));
    }

    fn clear_suggestions(&mut self) {
        if !self.suggestions.is_empty() {
            self.suggestions.clear();
            self.suggestions_changed();
        }
    }

    fn select_item(&mut self, item: ItemInfo) {
        if self.content_id.as_deref() != Some(item.id.as_str()) {
            self.generation += 1;
            self.pinned_source_id = None;
        }
        self.content_id = Some(item.id.clone());
        self.item = Some(item);
        if self.mode == "vote" {
            self.mode = "host_pick".to_string();
            self.clear_suggestions();
        }
        for i in self.active_indices() {
            if self.members[i].no_access {
                self.members[i].no_access = false;
                self.members[i].status = "ready".to_string();
            }
        }
    }

    fn render(&self, me_idx: usize) -> Value {
        let me = &self.members[me_idx];
        let invite_url = if me.caller.public_base.is_empty() {
            Value::Null
        } else {
            json!(format!("{}/Moonfin/Party/{}", me.caller.public_base, self.code))
        };
        let is_host = me.id == self.host_id;
        let members: Vec<Value> = self
            .ordered_indices()
            .into_iter()
            .map(|i| {
                let m = &self.members[i];
                json!({
                    "profile_id": m.id,
                    "display_name": m.caller.name,
                    "is_host": m.id == self.host_id,
                    "is_self": i == me_idx,
                    "connected": m.connected,
                    "user_id": m.caller.user_id,
                    "status": m.status,
                    "avatar_url": Value::Null,
                })
            })
            .collect();
        let (title, ctype, sname, season, ep) = match &self.item {
            Some(it) => (
                Some(it.title.clone()),
                Some(it.item_type.clone()),
                it.series_name.clone(),
                it.season,
                it.episode,
            ),
            None => (None, None, None, None, None),
        };
        json!({
            "room_id": self.id,
            "code": self.code,
            "invite_path": format!("/Moonfin/Party/{}", self.code),
            "invite_url": invite_url,
            "phase": self.phase,
            "playback_state": self.playback_state,
            "selection_mode": self.mode,
            "selection_revision": self.revision,
            "selected_content_id": self.content_id,
            "selected_file_id": Value::Null,
            "guest_control_policy": self.policy,
            "is_paused": self.is_paused,
            "anchor_position_seconds": round3(self.anchor),
            "anchor_at": fmt_time(self.anchor_at),
            "generation": self.generation,
            "self_role": if is_host { "host" } else { "guest" },
            "self_can_control_transport": is_host || self.policy != "host_only",
            "self_member_id": me.id,
            "attached_session_id": me.session_id,
            "members": members,
            "has_pin": self.pin.is_some(),
            "content_title": title,
            "content_type": ctype,
            "series_name": sname,
            "season": season,
            "episode": ep,
            "chat_enabled": true,
            "reactions_enabled": true,
            "max_members": MAX_MEMBERS,
            "created_at": fmt_time(self.created_at),
        })
    }

    fn summary(&self, caller: &Caller, now: DateTime<Utc>) -> Value {
        let ordered = self.ordered_indices();
        let preview: Vec<String> = ordered
            .iter()
            .take(3)
            .map(|&i| self.members[i].caller.name.clone())
            .collect();
        let is_member = ordered
            .iter()
            .any(|&i| self.members[i].caller.user_id == caller.user_id);
        let host_name = self
            .host_member()
            .map(|h| h.caller.name.clone())
            .unwrap_or_default();
        let (title, ctype, sname, season, ep) = match &self.item {
            Some(it) => (
                Some(it.title.clone()),
                Some(it.item_type.clone()),
                it.series_name.clone(),
                it.season,
                it.episode,
            ),
            None => (None, None, None, None, None),
        };
        json!({
            "room_id": self.id,
            "host_name": host_name,
            "member_count": ordered.len(),
            "members_preview": preview,
            "phase": self.phase,
            "playback_state": self.playback_state,
            "position_seconds": round3(self.position(now)),
            "selected_content_id": self.content_id,
            "content_title": title,
            "content_type": ctype,
            "series_name": sname,
            "season": season,
            "episode": ep,
            "has_pin": self.pin.is_some(),
            "guest_control_policy": self.policy,
            "selection_mode": self.mode,
            "is_member": is_member,
            "created_at": fmt_time(self.created_at),
        })
    }

    fn batch(&mut self, me_idx: usize, cursor: i64) -> (Value, bool) {
        if cursor <= 0 || cursor > self.seq || cursor < self.dropped_through {
            let room_val = self.render(me_idx);
            let chat_val = json!(self.chat);
            let mut messages = vec![
                json!({ "type": "snapshot", "room": room_val }),
                json!({ "type": "chat_history", "messages": chat_val }),
            ];
            let privs: Vec<Entry> = self.members[me_idx].private.drain(..).collect();
            for p in privs {
                if p.seq > cursor {
                    if let Some(m) = p.msg {
                        messages.push(m);
                    }
                }
            }
            let mut out = json!({
                "cursor": self.seq,
                "messages": messages,
            });
            if cursor > 0 {
                out["reset"] = json!(true);
            }
            return (out, true);
        }

        self.members[me_idx].private.retain(|p| p.seq > cursor);
        let mut entries: Vec<Entry> = self
            .ring
            .iter()
            .filter(|e| e.seq > cursor)
            .cloned()
            .collect();
        entries.extend(self.members[me_idx].private.iter().cloned());
        entries.sort_by_key(|e| e.seq);

        let last_snap = entries.iter().rposition(|e| e.msg.is_none());
        let mut messages = Vec::new();
        for (i, en) in entries.into_iter().enumerate() {
            if let Some(m) = en.msg {
                messages.push(m);
            } else if Some(i) == last_snap {
                messages.push(json!({ "type": "snapshot", "room": self.render(me_idx) }));
            }
        }
        let has_any = !messages.is_empty();
        (
            json!({
                "cursor": self.seq,
                "messages": messages,
            }),
            has_any,
        )
    }

    fn last_word(&mut self, me_idx: usize, cursor: i64) -> Result<Value, Response> {
        if cursor > 0 && cursor <= self.seq && cursor >= self.dropped_through {
            let (batch, any) = self.batch(me_idx, cursor);
            if any {
                return Ok(batch);
            }
        } else {
            let mut last = Vec::new();
            if let Some(f) = &self.members[me_idx].farewell {
                if f.seq > cursor {
                    if let Some(m) = &f.msg {
                        last.push(m.clone());
                    }
                }
            }
            if let Some(f) = &self.farewell {
                if f.seq > cursor {
                    if let Some(m) = &f.msg {
                        last.push(m.clone());
                    }
                }
            }
            if !last.is_empty() {
                return Ok(json!({ "cursor": self.seq, "messages": last }));
            }
        }
        Err(fail("not_found", "That watch party has ended."))
    }

    fn can_send(&self, member_idx: usize, action: &str) -> bool {
        self.members[member_idx].id == self.host_id
            || self.policy == "everyone"
            || (self.policy == "guests_can_pause" && action != "seek")
    }

    fn apply_inbound(&mut self, me_idx: usize, msg: Inbound, now: DateTime<Utc>) {
        match msg.msg_type.as_str() {
            "transport_request" => self.handle_transport_request(me_idx, msg, now),
            "buffering" => {
                self.set_status(me_idx, "buffering");
                if self.members[me_idx].id == self.host_id && self.playback_state == "playing" {
                    let pos = msg
                        .position_seconds
                        .unwrap_or_else(|| self.position(now))
                        .max(0.0);
                    let by = Some((
                        self.members[me_idx].id.clone(),
                        self.members[me_idx].caller.name.clone(),
                    ));
                    self.begin_wait(by, pos, true, now);
                }
            }
            "state_report" => self.handle_state_report(me_idx, msg, now),
            "attach_session" => {
                let sess = msg
                    .session_id
                    .filter(|s| !s.is_empty() && s.len() <= 128);
                if self.members[me_idx].session_id != sess {
                    self.members[me_idx].session_id = sess;
                    self.changed();
                }
            }
            "chat" => {
                let clean = clean_chat(&msg.text);
                if clean.is_empty() {
                    return;
                }
                if !self.members[me_idx].chat.take(now) {
                    self.push_private_error(me_idx, "rate_limited", "Slow down a little.");
                    return;
                }
                let entry = ChatEntry {
                    id: new_id(),
                    member_id: self.members[me_idx].id.clone(),
                    display_name: self.members[me_idx].caller.name.clone(),
                    text: clean,
                    sent_at: fmt_time(now),
                };
                self.chat.push(entry.clone());
                if self.chat.len() > CHAT_HISTORY {
                    self.chat.remove(0);
                }
                self.append_msg(Some(json!({ "type": "chat", "message": entry })));
            }
            "reaction" => {
                if !REACTIONS.contains(&msg.reaction.as_str()) {
                    self.push_private_error(me_idx, "bad_request", "That isn't a reaction.");
                } else if !self.members[me_idx].reaction.take(now) {
                    self.push_private_error(me_idx, "rate_limited", "Slow down a little.");
                } else {
                    let mid = self.members[me_idx].id.clone();
                    let name = self.members[me_idx].caller.name.clone();
                    self.append_msg(Some(json!({
                        "type": "reaction",
                        "member_id": mid,
                        "display_name": name,
                        "reaction": msg.reaction,
                    })));
                }
            }
            _ => {}
        }
    }

    fn handle_transport_request(&mut self, me_idx: usize, msg: Inbound, now: DateTime<Utc>) {
        if !self.members[me_idx].transport.take(now) {
            self.push_private_error(me_idx, "rate_limited", "Slow down a little.");
            return;
        }
        let action = msg.action.as_str();
        if action != "play" && action != "pause" && action != "seek" {
            self.push_private_error(me_idx, "bad_request", "That isn't a playback action.");
            return;
        }
        if self.phase != "playing" || !self.can_send(me_idx, action) {
            self.push_private_error(
                me_idx,
                "not_allowed",
                "You can't control playback in this party.",
            );
            return;
        }
        let mut pos = msg
            .position_seconds
            .unwrap_or_else(|| self.position(now))
            .max(0.0);
        if self.playback_state == "waiting" {
            if action != "seek" || self.wait_host_only {
                self.push_private_error(me_idx, "not_allowed", "Wait for everyone's player first.");
                return;
            }
            let by = self
                .wait_by_id
                .as_ref()
                .and_then(|wid| {
                    self.members
                        .iter()
                        .find(|m| &m.id == wid)
                        .map(|m| (m.id.clone(), m.caller.name.clone()))
                })
                .or_else(|| {
                    Some((
                        self.members[me_idx].id.clone(),
                        self.members[me_idx].caller.name.clone(),
                    ))
                });
            self.begin_wait(by, pos, false, now);
            return;
        }
        if action == "play" && self.playback_state == "paused" {
            pos = self.anchor;
        }
        let delay = if action == "play" && self.is_paused {
            Duration::seconds(1)
        } else {
            Duration::milliseconds(300)
        };
        let execute_at = now + delay;
        if action != "seek" {
            self.is_paused = action == "pause";
        }
        self.playback_state = if self.is_paused {
            "paused".to_string()
        } else {
            "playing".to_string()
        };
        self.anchor = pos;
        self.anchor_at = execute_at;
        let state_str = self.playback_state.clone();
        let by = Some((
            self.members[me_idx].id.clone(),
            self.members[me_idx].caller.name.clone(),
        ));
        info!(
            room_id = %self.id,
            user = %self.members[me_idx].caller.name,
            action,
            pos_secs = round3(pos),
            playback_state = %state_str,
            "WatchParty transport_request"
        );
        self.changed();
        self.emit_command(action, pos, execute_at, &state_str, by, false);
    }

    fn handle_state_report(&mut self, me_idx: usize, msg: Inbound, now: DateTime<Utc>) {
        let mut status = if STATUSES.contains(&msg.status.as_str()) {
            msg.status.clone()
        } else {
            String::new()
        };
        let has_session = msg.session_id.as_deref().is_some_and(|s| !s.is_empty());
        if !has_session {
            if !status.is_empty() {
                self.set_status(me_idx, &status);
            }
            return;
        }
        if self.playback_state == "waiting" {
            if self.wait_host_only {
                if self.members[me_idx].id == self.host_id && status != "buffering" {
                    let s = if status.is_empty() { "in_sync" } else { &status };
                    self.set_status(me_idx, s);
                    if let Some(p) = msg.position_seconds {
                        self.wait_position = p.max(0.0);
                    }
                    self.finish_wait(now);
                    return;
                }
            } else if msg.is_ready == Some(true)
                && (msg.command_id.is_none()
                    || msg.command_id.as_deref() == Some(self.wait_command_id.as_str()))
                && !self.members[me_idx].no_access
            {
                let mid = self.members[me_idx].id.clone();
                self.ready.insert(mid);
                let s = if status.is_empty() { "ready" } else { &status };
                self.set_status(me_idx, s);
                self.check_ready(now);
                return;
            }
        } else if self.phase == "playing" {
            if let Some(pos_secs) = msg.position_seconds {
                if now >= self.anchor_at {
                    let matches = msg.is_paused.is_none() || msg.is_paused == Some(self.is_paused);
                    if self.members[me_idx].id == self.host_id && status != "buffering" {
                        let settled = self
                            .last_command_at
                            .is_none_or(|t| now >= t + Duration::seconds(HOST_SETTLE_SECS));
                        if matches
                            && self.playback_state == "playing"
                            && status != "catching_up"
                            && settled
                        {
                            self.anchor = pos_secs.max(0.0);
                            self.anchor_at = now;
                        }
                        if status.is_empty() {
                            status = "in_sync".to_string();
                        }
                    } else if status.is_empty() {
                        let expected = self.position(now);
                        status = if matches && (pos_secs - expected).abs() <= 2.0 {
                            "in_sync".to_string()
                        } else {
                            "catching_up".to_string()
                        };
                    }
                }
            }
        }
        if !status.is_empty() {
            self.set_status(me_idx, &status);
        }
    }
}

#[derive(Default)]
struct EngineState {
    rooms: HashMap<String, Room>,
}

impl EngineState {
    fn open_room_ids(&self) -> Vec<String> {
        let mut list: Vec<(&String, DateTime<Utc>)> = self
            .rooms
            .iter()
            .filter(|(_, r)| !r.is_closed())
            .map(|(k, r)| (k, r.created_at))
            .collect();
        list.sort_by(|a, b| b.1.cmp(&a.1));
        list.into_iter().map(|(k, _)| k.clone()).collect()
    }

    fn new_code(&self) -> String {
        let mut rng = rand::thread_rng();
        loop {
            let code: String = (0..6)
                .map(|_| CODE_ALPHABET[rng.gen_range(0..CODE_ALPHABET.len())] as char)
                .collect();
            if !self.rooms.values().any(|r| !r.is_closed() && r.code == code) {
                return code;
            }
        }
    }

    fn find_mut(
        &mut self,
        caller: &Caller,
        room_id: &str,
        token: &str,
        lingering: bool,
    ) -> Result<(&mut Room, usize), Response> {
        let key = room_id.to_ascii_lowercase();
        let Some(r) = self.rooms.get_mut(&key) else {
            return Err(fail("not_found", "That watch party has ended."));
        };
        if r.is_closed() && !lingering {
            return Err(fail("not_found", "That watch party has ended."));
        }
        let mine = if token.is_empty() {
            None
        } else {
            r.members.iter().position(|m| m.token == token)
        };
        let Some(me_idx) = mine else {
            return Err(fail("not_allowed", "That room token isn't yours."));
        };
        if r.members[me_idx].caller.user_id != caller.user_id {
            return Err(fail("not_allowed", "That room token isn't yours."));
        }
        if r.members[me_idx].is_gone() && !lingering {
            return Err(fail("not_found", "You're not in this party anymore."));
        }
        Ok((r, me_idx))
    }

    fn check_policy(policy: &str) -> Result<(), Response> {
        if !POLICIES.contains(&policy) {
            return Err(fail(
                "bad_request",
                "guest_control_policy is host_only, guests_can_pause or everyone.",
            ));
        }
        Ok(())
    }

    fn sweep(&mut self, now: DateTime<Utc>) {
        let mut to_delete = Vec::new();
        for (id, r) in self.rooms.iter_mut() {
            if let Some(closed_at) = r.closed_at {
                if (now - closed_at).num_seconds() > LINGER_SECS {
                    to_delete.push(id.clone());
                }
                continue;
            }
            let mut update = false;
            let active = r.active_indices();
            for i in active {
                if r.members[i].polls > 0 {
                    r.members[i].last_seen = now;
                }
                let idle = (now - r.members[i].last_seen).num_seconds();
                if idle > REMOVE_AFTER_SECS {
                    r.depart(i, "", now);
                } else if idle > DISCONNECT_AFTER_SECS && r.members[i].connected {
                    r.members[i].connected = false;
                    update = true;
                }
            }
            r.members.retain(|m| {
                m.gone_at
                    .is_none_or(|g| (now - g).num_seconds() <= LINGER_SECS)
            });
            if r.is_closed() {
                continue;
            }
            if update {
                r.changed();
                r.check_ready(now);
            }
            if r.playback_state == "waiting" {
                if let Some(ws) = r.wait_started {
                    if (now - ws).num_seconds() >= READY_WAIT_SECS {
                        r.finish_wait(now);
                    }
                }
            }
            let runtime = r.item.as_ref().and_then(|it| it.runtime_seconds);
            if r.playback_state == "playing"
                && runtime.is_some_and(|rt| rt > 0.0 && r.position(now) >= rt - END_SLACK_SECONDS)
            {
                let since = *r.ending_since.get_or_insert(now);
                if (now - since).num_seconds() >= END_GRACE_SECS {
                    r.back_to_lobby(now);
                }
            } else {
                r.ending_since = None;
            }
        }
        for id in to_delete {
            self.rooms.remove(&id);
        }
    }
}

// --- Request DTOs ---

#[derive(Debug, Default, Deserialize)]
struct CreateBody {
    #[serde(default)]
    room_id: String,
    #[serde(default)]
    content_id: String,
    pin: Option<String>,
    #[serde(default)]
    guest_control_policy: String,
}

#[derive(Debug, Default, Deserialize)]
struct JoinBody {
    #[serde(default)]
    code: String,
    #[serde(default)]
    room_id: String,
    pin: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct RoomBody {
    #[serde(default)]
    content_id: String,
    position_seconds: Option<f64>,
    #[serde(default)]
    guest_control_policy: String,
    pin: Option<String>,
    voting: Option<bool>,
    voted: Option<bool>,
    #[serde(default)]
    member_id: String,
}

#[derive(Debug, Default, Deserialize)]
struct MessagesBody {
    #[serde(default)]
    messages: Vec<Inbound>,
}

#[derive(Debug, Default, Deserialize)]
struct Inbound {
    #[serde(rename = "type", default)]
    msg_type: String,
    client_sent_at: Option<Value>,
    #[serde(default)]
    action: String,
    position_seconds: Option<f64>,
    is_paused: Option<bool>,
    is_ready: Option<bool>,
    session_id: Option<String>,
    command_id: Option<String>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    text: String,
    #[serde(default)]
    reaction: String,
}

#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    #[serde(default)]
    cursor: i64,
    wait: Option<i64>,
}

// --- HTTP Handlers ---

#[get("/moonfin/watchparty/config")]
pub async fn watchparty_config() -> impl IntoResponse {
    ensure_sweep_started();
    Json(json!({
        "enabled": true,
        "chat": true,
        "reactions": true,
        "alerts": true,
        "everyone_control_allowed": true,
        "max_members": MAX_MEMBERS,
        "version": 1,
    }))
}

#[get("/moonfin/watchparty/time")]
pub async fn watchparty_time(_session: auth::AuthSession) -> impl IntoResponse {
    ensure_sweep_started();
    Json(json!({ "server_time": fmt_time(Utc::now()) }))
}

#[get("/moonfin/watchparty/rooms")]
pub async fn watchparty_rooms(
    session: auth::AuthSession,
    headers: HeaderMap,
) -> impl IntoResponse {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let now = Utc::now();
    let eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let rooms: Vec<Value> = eng
        .open_room_ids()
        .into_iter()
        .filter_map(|id| eng.rooms.get(&id).map(|r| r.summary(&caller, now)))
        .collect();
    Json(json!({ "rooms": rooms }))
}

#[post("/moonfin/watchparty/rooms")]
pub async fn watchparty_create(
    State(state): State<AppState>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: CreateBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);

    let room_id = if req.room_id.is_empty() {
        String::new()
    } else {
        match Uuid::parse_str(req.room_id.trim()) {
            Ok(u) => u.to_string(),
            Err(_) => return fail("bad_request", "room_id has to be a UUID."),
        }
    };
    if let Some(pin) = &req.pin {
        if !is_pin(pin) {
            return fail("bad_request", "A PIN is 4 to 8 digits.");
        }
    }
    let policy = if req.guest_control_policy.is_empty() {
        "host_only".to_string()
    } else {
        req.guest_control_policy.clone()
    };
    if let Err(resp) = EngineState::check_policy(&policy) {
        return resp;
    }

    let item = if !req.content_id.is_empty() {
        match find_item(&state, &req.content_id).await {
            Some(it) => Some(it),
            None => return fail("no_access", "You don't have access to what they're watching."),
        }
    } else {
        None
    };

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let now = Utc::now();

    if !room_id.is_empty() {
        if let Some(existing) = eng.rooms.get_mut(&room_id) {
            if !existing.is_closed() {
                let host_user = existing.host_member().map(|h| h.caller.user_id.clone());
                if host_user.as_deref() == Some(caller.user_id.as_str()) {
                    if let Some(idx) = existing
                        .active_indices()
                        .into_iter()
                        .find(|&i| existing.members[i].is_caller(&caller))
                    {
                        existing.members[idx].remember(&caller);
                        let room_val = existing.render(idx);
                        let tok = existing.members[idx].token.clone();
                        return Json(json!({ "room": room_val, "token": tok })).into_response();
                    }
                }
                return fail("bad_request", "That room id is taken.");
            }
        }
    }

    // Close any previous open room hosted by this user
    let open_ids = eng.open_room_ids();
    for oid in open_ids {
        if let Some(other) = eng.rooms.get_mut(&oid) {
            if other
                .host_member()
                .is_some_and(|h| h.caller.user_id == caller.user_id)
            {
                other.close_room("replaced", now);
            }
        }
    }

    if eng.open_room_ids().len() >= MAX_ROOMS {
        return fail("full", "This server has too many watch parties right now.");
    }

    let final_id = if room_id.is_empty() {
        Uuid::new_v4().to_string()
    } else {
        room_id
    };
    let code = eng.new_code();
    let mut host = Member::new(caller.clone(), now);
    host.status = "ready".to_string();
    let host_id = host.id.clone();
    let host_token = host.token.clone();

    let (signal_tx, signal_rx) = watch::channel(0i64);
    let mut room = Room {
        id: final_id.clone(),
        code: code.clone(),
        created_at: now,
        phase: "lobby".to_string(),
        playback_state: "idle".to_string(),
        mode: "host_pick".to_string(),
        policy,
        revision: 0,
        content_id: None,
        pinned_source_id: None,
        item: None,
        is_paused: true,
        anchor: 0.0,
        anchor_at: now,
        generation: 0,
        host_id,
        pin: req.pin,
        wait_command_id: String::new(),
        wait_started: None,
        wait_position: 0.0,
        wait_host_only: false,
        wait_by_id: None,
        ready: HashSet::new(),
        seq: 0,
        dropped_through: 0,
        ring: Vec::new(),
        chat: Vec::new(),
        suggestions: Vec::new(),
        pin_failures: HashMap::new(),
        members: vec![host],
        closed_at: None,
        ending_since: None,
        last_command_at: None,
        farewell: None,
        signal_tx,
        signal_rx,
    };
    if let Some(it) = item {
        room.select_item(it);
    }
    room.changed();
    let room_val = room.render(0);
    eng.rooms.insert(final_id.clone(), room);
    info!(room_id = %final_id, %code, host = %caller.name, "WatchParty room created");
    Json(json!({ "room": room_val, "token": host_token })).into_response()
}

#[post("/moonfin/watchparty/join")]
pub async fn watchparty_join(
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: JoinBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if req.room_id.is_empty() && req.code.is_empty() {
        return fail("bad_request", "Send a code or a room_id.");
    }
    let norm_code = normalize_code(&req.code);
    let caller = caller_from(&session, &headers);
    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let now = Utc::now();

    let target_key = if !req.room_id.is_empty() {
        Some(req.room_id.to_ascii_lowercase())
    } else if let Some(ref c) = norm_code {
        eng.open_room_ids()
            .into_iter()
            .find(|id| eng.rooms.get(id).is_some_and(|r| r.code == *c))
    } else {
        None
    };

    let Some(key) = target_key else {
        return fail("not_found", "No watch party has that code.");
    };
    let Some(r) = eng.rooms.get_mut(&key) else {
        return fail("not_found", "No watch party has that code.");
    };
    if r.is_closed() {
        return fail("not_found", "No watch party has that code.");
    }

    // Re-joining from the same user+device returns existing membership
    if let Some(idx) = r
        .active_indices()
        .into_iter()
        .find(|&i| r.members[i].is_caller(&caller))
    {
        r.members[idx].remember(&caller);
        r.seen(idx, now);
        let room_val = r.render(idx);
        let tok = r.members[idx].token.clone();
        return Json(json!({ "room": room_val, "token": tok })).into_response();
    }

    // PIN check
    if let Some(expected_pin) = r.pin.clone() {
        let failures = r
            .pin_failures
            .entry(caller.user_id.clone())
            .or_default();
        failures.retain(|t| (now - *t).num_seconds() < PIN_WINDOW_SECS);
        if failures.len() >= MAX_PIN_FAILURES {
            let wait = (PIN_WINDOW_SECS - (now - failures[0]).num_seconds()).max(1);
            return fail_after("too_many_attempts", "Too many tries. Wait a minute.", wait);
        }
        let Some(ref guess) = req.pin else {
            return fail("pin_required", "This watch party needs a PIN.");
        };
        if guess.is_empty() {
            return fail("pin_required", "This watch party needs a PIN.");
        }
        if !constant_time_eq(guess.as_bytes(), expected_pin.as_bytes()) {
            failures.push(now);
            return fail("wrong_pin", "That PIN didn't work.");
        }
    }

    if r.active_indices().len() >= MAX_MEMBERS {
        return fail("full", "This party is full.");
    }

    let m = Member::new(caller.clone(), now);
    let mid = m.id.clone();
    let mtok = m.token.clone();
    r.members.push(m);
    let idx = r.members.len() - 1;
    r.append_msg(Some(Room::notice("joined", &mid, &caller.name, None)));
    r.changed();
    let room_val = r.render(idx);
    info!(room_id = %r.id, user = %caller.name, "WatchParty participant joined");
    Json(json!({ "room": room_val, "token": mtok })).into_response()
}

#[get("/moonfin/watchparty/rooms/{room_id}/events")]
pub async fn watchparty_events(
    Path(room_id): Path<String>,
    Query(query): Query<EventsQuery>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);
    let wait_secs = query.wait.unwrap_or(MAX_WAIT_SECONDS).clamp(0, MAX_WAIT_SECONDS);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(wait_secs as u64);

    let mut polling_member_id: Option<String> = None;

    struct PollGuard {
        room_key: String,
        member_id: Option<String>,
    }
    impl Drop for PollGuard {
        fn drop(&mut self) {
            if let Some(mid) = self.member_id.take() {
                let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(r) = eng.rooms.get_mut(&self.room_key) {
                    if let Some(m) = r.members.iter_mut().find(|m| m.id == mid) {
                        m.polls = m.polls.saturating_sub(1);
                        m.last_seen = Utc::now();
                    }
                }
            }
        }
    }

    let mut guard = PollGuard {
        room_key: room_id.to_ascii_lowercase(),
        member_id: None,
    };

    loop {
        let mut rx = {
            let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
            let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, true) {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            if r.is_closed() || r.members[me_idx].is_gone() {
                return match r.last_word(me_idx, query.cursor) {
                    Ok(v) => Json(v).into_response(),
                    Err(resp) => resp,
                };
            }
            let now = Utc::now();
            r.members[me_idx].remember(&caller);
            r.seen(me_idx, now);
            let (batch, has_any) = r.batch(me_idx, query.cursor);
            let now_inst = tokio::time::Instant::now();
            if has_any || now_inst >= deadline {
                return Json(batch).into_response();
            }
            if polling_member_id.is_none() {
                let mid = r.members[me_idx].id.clone();
                r.members[me_idx].polls += 1;
                polling_member_id = Some(mid.clone());
                guard.member_id = Some(mid);
            }
            let mut rx = r.signal_rx.clone();
            let _ = rx.borrow_and_update();
            rx
        };

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            continue;
        }
        let _ = tokio::time::timeout(remaining, rx.changed()).await;
    }
}

#[post("/moonfin/watchparty/rooms/{room_id}/messages")]
pub async fn watchparty_messages(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: MessagesBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);
    let received_at = Utc::now();

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    r.members[me_idx].last_seen = received_at;
    r.members[me_idx].remember(&caller);

    let mut replies = Vec::new();
    for (i, msg) in req.messages.into_iter().enumerate() {
        if i >= 20 || r.is_closed() || r.members[me_idx].is_gone() {
            break;
        }
        if msg.msg_type == "ping" {
            replies.push(json!({
                "type": "pong",
                "client_sent_at": msg.client_sent_at,
                "server_received_at": fmt_time(received_at),
                "server_sent_at": fmt_time(Utc::now()),
            }));
            continue;
        }
        r.apply_inbound(me_idx, msg, Utc::now());
    }
    Json(json!({ "messages": replies })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/stage")]
pub async fn watchparty_stage(
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if req.content_id.is_empty() {
        return fail("bad_request", "Send a content_id.");
    }
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    // Pre-check host before async DB lookup
    {
        let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        if r.members[me_idx].id != r.host_id {
            return fail("not_host", "Only the host can do that.");
        }
    }

    let Some(item) = find_item(&state, &req.content_id).await else {
        return fail("no_access", "You don't have access to what they're watching.");
    };

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let now = Utc::now();
    r.members[me_idx].last_seen = now;
    r.members[me_idx].remember(&caller);
    let switched = r.phase == "playing" && r.content_id.as_deref() != Some(item.id.as_str());
    let label = item.label();
    r.select_item(item);
    if switched {
        let mid = r.members[me_idx].id.clone();
        let name = r.members[me_idx].caller.name.clone();
        r.append_msg(Some(Room::notice("switched", &mid, &name, Some(&label))));
    }
    r.changed();
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/start")]
pub async fn watchparty_start(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    if r.content_id.is_none() {
        return fail("bad_request", "Pick something to watch first.");
    }
    let now = Utc::now();
    r.members[me_idx].last_seen = now;
    r.members[me_idx].remember(&caller);
    let pos = req.position_seconds.unwrap_or(0.0).max(0.0);
    r.phase = "playing".to_string();
    r.revision += 1;
    r.generation += 1;
    for i in r.active_indices() {
        if !r.members[i].no_access {
            r.members[i].status = "joining".to_string();
        }
    }
    let by = Some((
        r.members[me_idx].id.clone(),
        r.members[me_idx].caller.name.clone(),
    ));
    r.begin_wait(by, pos, false, now);
    info!(room_id = %r.id, host = %caller.name, pos_secs = round3(pos), "WatchParty started");
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/stop")]
pub async fn watchparty_stop(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let now = Utc::now();
    r.members[me_idx].last_seen = now;
    r.members[me_idx].remember(&caller);
    r.back_to_lobby(now);
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/policy")]
pub async fn watchparty_policy(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(resp) = EngineState::check_policy(&req.guest_control_policy) {
        return resp;
    }
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let now = Utc::now();
    r.members[me_idx].last_seen = now;
    r.members[me_idx].remember(&caller);
    if r.policy != req.guest_control_policy {
        r.policy = req.guest_control_policy;
        let mid = r.members[me_idx].id.clone();
        let name = r.members[me_idx].caller.name.clone();
        r.append_msg(Some(Room::notice("policy_changed", &mid, &name, None)));
        r.changed();
    }
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/pin")]
pub async fn watchparty_set_pin(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Some(pin) = &req.pin {
        if !is_pin(pin) {
            return fail("bad_request", "A PIN is 4 to 8 digits.");
        }
    }
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    r.members[me_idx].last_seen = Utc::now();
    r.members[me_idx].remember(&caller);
    r.pin = req.pin;
    r.pin_failures.clear();
    r.changed();
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/voting")]
pub async fn watchparty_voting(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(voting) = req.voting else {
        return fail("bad_request", "Send voting as true or false.");
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    if r.phase != "lobby" {
        return fail("not_allowed", "Voting only works in the lobby.");
    }
    r.members[me_idx].last_seen = Utc::now();
    r.members[me_idx].remember(&caller);
    let mode = if voting { "vote" } else { "host_pick" };
    if r.mode != mode {
        r.mode = mode.to_string();
        if voting {
            if r.content_id.is_some() {
                r.generation += 1;
            }
            r.content_id = None;
            r.item = None;
            for i in r.active_indices() {
                if r.members[i].no_access {
                    r.members[i].no_access = false;
                    r.members[i].status = "ready".to_string();
                }
            }
        } else {
            r.clear_suggestions();
        }
        r.changed();
    }
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[get("/moonfin/watchparty/rooms/{room_id}/suggestions")]
pub async fn watchparty_suggestions(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    r.members[me_idx].last_seen = Utc::now();
    let mid = r.members[me_idx].id.clone();
    Json(json!({ "suggestions": r.suggestion_list(Some(&mid)) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/suggestions")]
pub async fn watchparty_suggest(
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if req.content_id.is_empty() {
        return fail("bad_request", "Send a content_id.");
    }
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    {
        let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        if r.members[me_idx].id != r.host_id {
            return fail("not_host", "Only the host can do that.");
        }
    }

    let Some(item) = find_item(&state, &req.content_id).await else {
        return fail("no_access", "You don't have access to what they're watching.");
    };

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    if r.mode != "vote" {
        return fail("not_allowed", "Turn on voting first.");
    }
    if r.suggestions.iter().any(|s| s.content_id == item.id) {
        return StatusCode::NO_CONTENT.into_response();
    }
    if r.suggestions.len() >= MAX_SUGGESTIONS {
        return fail(
            "bad_request",
            "This room has as many suggestions as it can hold.",
        );
    }
    let subtitle = if item.label() != item.title {
        item.label()
    } else if let Some(y) = item.year {
        y.to_string()
    } else {
        String::new()
    };
    r.suggestions.push(Suggestion {
        id: new_id(),
        content_id: item.id,
        title: item.title,
        subtitle,
        created_at: Utc::now(),
        votes: HashSet::new(),
    });
    r.suggestions_changed();
    StatusCode::NO_CONTENT.into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/suggestions/{suggestion_id}/vote")]
pub async fn watchparty_vote(
    Path((room_id, suggestion_id)): Path<(String, String)>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let mid = r.members[me_idx].id.clone();
    let want = req.voted.unwrap_or(true);
    let Some(s) = r.suggestions.iter_mut().find(|s| s.id == suggestion_id) else {
        return fail("not_found", "That suggestion is gone.");
    };
    let changed = if want {
        s.votes.insert(mid)
    } else {
        s.votes.remove(&mid)
    };
    if changed {
        r.suggestions_changed();
    }
    StatusCode::NO_CONTENT.into_response()
}

#[delete("/moonfin/watchparty/rooms/{room_id}/suggestions/{suggestion_id}")]
pub async fn watchparty_remove_suggestion(
    Path((room_id, suggestion_id)): Path<(String, String)>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let before = r.suggestions.len();
    r.suggestions.retain(|s| s.id != suggestion_id);
    if r.suggestions.len() != before {
        r.suggestions_changed();
    }
    StatusCode::NO_CONTENT.into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/promote")]
pub async fn watchparty_promote(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let Some(t_idx) = r
        .active_indices()
        .into_iter()
        .find(|&i| r.members[i].id == req.member_id)
    else {
        return fail("not_found", "That person isn't in the party.");
    };
    if t_idx != me_idx {
        let tid = r.members[t_idx].id.clone();
        let tname = r.members[t_idx].caller.name.clone();
        r.host_id = tid.clone();
        r.append_msg(Some(Room::notice("host_changed", &tid, &tname, None)));
        r.changed();
    }
    Json(json!({ "room": r.render(me_idx) })).into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/remove")]
pub async fn watchparty_remove(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ensure_sweep_started();
    let req: RoomBody = match parse_optional_json(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    let Some(t_idx) = r
        .active_indices()
        .into_iter()
        .find(|&i| r.members[i].id == req.member_id)
    else {
        return fail("not_found", "That person isn't in the party.");
    };
    if t_idx == me_idx {
        return fail("bad_request", "Leave the party instead.");
    }
    r.depart(t_idx, "removed_by_host", Utc::now());
    StatusCode::NO_CONTENT.into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/close")]
pub async fn watchparty_close(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if r.members[me_idx].id != r.host_id {
        return fail("not_host", "Only the host can do that.");
    }
    r.close_room("ended_by_host", Utc::now());
    StatusCode::NO_CONTENT.into_response()
}

#[post("/moonfin/watchparty/rooms/{room_id}/leave")]
pub async fn watchparty_leave(
    Path(room_id): Path<String>,
    session: auth::AuthSession,
    headers: HeaderMap,
) -> Response {
    ensure_sweep_started();
    let caller = caller_from(&session, &headers);
    let token = room_token_from(&headers);

    let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    let (r, me_idx) = match eng.find_mut(&caller, &room_id, &token, false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    r.depart(me_idx, "", Utc::now());
    StatusCode::NO_CONTENT.into_response()
}

#[cfg(test)]
mod watchparty_stream_hint_tests {
    use super::*;

    #[test]
    fn browser_client_detection_distinguishes_web_from_native() {
        assert!(is_browser_client("Moonfin on Github"));
        assert!(is_browser_client("Jellyfin Web"));
        assert!(is_browser_client("Moonfin Web"));
        assert!(is_browser_client("Chrome"));
        assert!(is_browser_client("Safari"));

        assert!(!is_browser_client("Moonfin for tvOS"));
        assert!(!is_browser_client("Moonfin for iOS"));
        assert!(!is_browser_client("Moonfin for macOS"));
        assert!(!is_browser_client("Moonfin for Android"));
        assert!(!is_browser_client("Infuse-Direct"));
        assert!(!is_browser_client("Swiftfin"));
        assert!(!is_browser_client(""));
    }

    #[test]
    fn stream_hint_reflects_room_members_and_pinned_source() {
        let now = Utc::now();
        let host_uid = Uuid::new_v4();
        let guest_uid = Uuid::new_v4();
        let item_id = Uuid::new_v4();
        let other_item_id = Uuid::new_v4();
        let stream_a = Uuid::new_v4();
        let stream_b = Uuid::new_v4();

        let room_id = format!("test-room-{}", Uuid::new_v4().simple());
        let host_member = Member::new(
            Caller {
                user_id: host_uid.simple().to_string(),
                device_id: "atv-1".to_string(),
                name: "Shambs".to_string(),
                client: "Moonfin for tvOS".to_string(),
                public_base: String::new(),
            },
            now,
        );
        let guest_member = Member::new(
            Caller {
                user_id: guest_uid.simple().to_string(),
                device_id: "web-1".to_string(),
                name: "wulazaga".to_string(),
                client: "Moonfin on Github".to_string(),
                public_base: String::new(),
            },
            now,
        );
        let host_id = host_member.id.clone();
        let (signal_tx, signal_rx) = watch::channel(0i64);
        let mut room = Room {
            id: room_id.clone(),
            code: "TEST01".to_string(),
            created_at: now,
            phase: "playing".to_string(),
            playback_state: "playing".to_string(),
            mode: "host_pick".to_string(),
            policy: "host_only".to_string(),
            revision: 1,
            content_id: Some(item_id.simple().to_string()),
            pinned_source_id: None,
            item: None,
            is_paused: false,
            anchor: 0.0,
            anchor_at: now,
            generation: 1,
            host_id,
            pin: None,
            wait_command_id: String::new(),
            wait_started: None,
            wait_position: 0.0,
            wait_host_only: false,
            wait_by_id: None,
            ready: HashSet::new(),
            seq: 0,
            dropped_through: 0,
            ring: Vec::new(),
            chat: Vec::new(),
            suggestions: Vec::new(),
            pin_failures: HashMap::new(),
            members: vec![host_member, guest_member],
            closed_at: None,
            ending_since: None,
            last_command_at: None,
            farewell: None,
            signal_tx,
            signal_rx,
        };
        room.members[0].connected = true;
        room.members[1].connected = true;

        {
            let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
            eng.rooms.insert(room_id.clone(), room);
        }

        // Mixed room (tvOS + Web): prefer_browser_compatible = true for both
        let h_host = stream_hint_for(host_uid, item_id).expect("host hint");
        assert!(h_host.prefer_browser_compatible);
        assert_eq!(h_host.active_stream_id, None);
        assert_eq!(stream_hint_for(host_uid, other_item_id), None);

        // First record sets pinned_source_id
        record_active_stream(host_uid, item_id, stream_a, false);
        assert_eq!(
            stream_hint_for(guest_uid, item_id).unwrap().active_stream_id,
            Some(stream_a)
        );

        // Guest cannot override existing pin, host with override_existing=true can
        record_active_stream(guest_uid, item_id, stream_b, true);
        assert_eq!(
            stream_hint_for(guest_uid, item_id).unwrap().active_stream_id,
            Some(stream_a)
        );
        record_active_stream(host_uid, item_id, stream_b, true);
        assert_eq!(
            stream_hint_for(guest_uid, item_id).unwrap().active_stream_id,
            Some(stream_b)
        );

        // If the browser member leaves, prefer_browser_compatible flips to false
        {
            let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
            let r = eng.rooms.get_mut(&room_id).unwrap();
            r.members[1].gone_at = Some(now);
        }
        let h_native_only = stream_hint_for(host_uid, item_id).expect("native-only hint");
        assert!(!h_native_only.prefer_browser_compatible);
        assert_eq!(h_native_only.active_stream_id, Some(stream_b));

        // Cleanup
        let mut eng = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        eng.rooms.remove(&room_id);
    }
}

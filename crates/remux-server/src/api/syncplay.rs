use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
};

use axum::{
    Json,
    extract::{Path, State},
    response::IntoResponse,
};
use axum_anyhow::ApiResult as Result;
use chrono::{DateTime, Duration, Utc};
use http::StatusCode;
use remux_macros::{get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::info;
use uuid::Uuid;

use crate::{AppState, db::auth, ws::WsEvent};

const SYNC_LEAD_TIME_MS: i64 = 500;
const DISCONNECT_GRACE_SECS: u64 = 15;

fn serialize_simple_uuid<S>(id: &Uuid, serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(&id.simple().to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupStateType {
    Idle,
    Waiting,
    Paused,
    Playing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct QueueItem {
    #[serde(serialize_with = "serialize_simple_uuid")]
    pub item_id: Uuid,
    pub playlist_item_id: Uuid,
}

#[derive(Debug, Clone)]
struct Participant {
    device_id: String,
    user_id: Uuid,
    username: String,
    ping_ms: i64,
    is_ready: bool,
    ignore_wait: bool,
}

#[derive(Debug, Clone)]
struct SyncPlayGroup {
    id: Uuid,
    name: String,
    state: GroupStateType,
    participants: HashMap<String, Participant>,
    queue: Vec<QueueItem>,
    playing_item_position: i32,
    position_ticks: i64,
    position_updated_at: DateTime<Utc>,
    repeat_mode: String,
    shuffle_mode: String,
    last_updated_at: DateTime<Utc>,
}

impl SyncPlayGroup {
    fn new(name: String, host: Participant) -> Self {
        let now = Utc::now();
        let mut participants = HashMap::new();
        participants.insert(host.device_id.clone(), host);
        Self {
            id: Uuid::new_v4(),
            name,
            state: GroupStateType::Idle,
            participants,
            queue: Vec::new(),
            playing_item_position: -1,
            position_ticks: 0,
            position_updated_at: now,
            repeat_mode: "RepeatNone".to_string(),
            shuffle_mode: "Sorted".to_string(),
            last_updated_at: now,
        }
    }

    fn current_position_ticks(&self, now: DateTime<Utc>) -> i64 {
        if self.state == GroupStateType::Playing {
            let elapsed_ms = (now - self.position_updated_at).num_milliseconds().max(0);
            self.position_ticks + elapsed_ms * 10_000
        } else {
            self.position_ticks
        }
    }

    fn current_playlist_item_id(&self) -> Uuid {
        if self.playing_item_position >= 0 {
            self.queue
                .get(self.playing_item_position as usize)
                .map(|q| q.playlist_item_id)
                .unwrap_or_else(Uuid::nil)
        } else {
            Uuid::nil()
        }
    }

    fn participant_device_ids(&self) -> Vec<String> {
        self.participants.keys().cloned().collect()
    }

    fn info_dto(&self) -> GroupInfoDto {
        let mut names: Vec<String> = self
            .participants
            .values()
            .map(|p| p.username.clone())
            .collect();
        names.sort();
        names.dedup();
        GroupInfoDto {
            group_id: self.id,
            group_name: self.name.clone(),
            state: self.state,
            participants: names,
            last_updated_at: self.last_updated_at,
        }
    }

    fn play_queue_update_data(&self, reason: &str, now: DateTime<Utc>) -> Value {
        json!({
            "Playlist": self.queue,
            "PlayingItemIndex": self.playing_item_position,
            "StartPositionTicks": self.current_position_ticks(now),
            "IsPlaying": matches!(self.state, GroupStateType::Playing | GroupStateType::Waiting),
            "RepeatMode": self.repeat_mode,
            "ShuffleMode": self.shuffle_mode,
            "LastUpdate": now,
            "Reason": reason,
        })
    }

    fn max_ping_ms(&self) -> i64 {
        self.participants
            .values()
            .map(|p| p.ping_ms)
            .max()
            .unwrap_or(0)
            .clamp(0, 2000)
    }

    fn all_ready(&self) -> bool {
        self.participants
            .values()
            .all(|p| p.ignore_wait || p.is_ready)
    }
}

#[derive(Default)]
struct SyncPlayManager {
    groups: HashMap<Uuid, SyncPlayGroup>,
    device_to_group: HashMap<String, Uuid>,
    disconnected_at: HashMap<String, DateTime<Utc>>,
}

static MANAGER: LazyLock<Mutex<SyncPlayManager>> =
    LazyLock::new(|| Mutex::new(SyncPlayManager::default()));

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct GroupInfoDto {
    pub group_id: Uuid,
    pub group_name: String,
    pub state: GroupStateType,
    pub participants: Vec<String>,
    pub last_updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct NewGroupRequest {
    #[serde(alias = "GroupName", alias = "groupName")]
    group_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct JoinGroupRequest {
    #[serde(alias = "GroupId", alias = "groupId")]
    group_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct SetNewQueueRequest {
    #[serde(alias = "PlayingQueue", alias = "playingQueue", default)]
    playing_queue: Vec<Uuid>,
    #[serde(alias = "PlayingItemPosition", alias = "playingItemPosition", default)]
    playing_item_position: i32,
    #[serde(alias = "StartPositionTicks", alias = "startPositionTicks", default)]
    start_position_ticks: i64,
}

#[derive(Debug, Deserialize)]
struct QueueRequest {
    #[serde(alias = "ItemIds", alias = "itemIds", default)]
    item_ids: Vec<Uuid>,
    #[serde(alias = "Mode", alias = "mode")]
    mode: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RemoveFromPlaylistRequest {
    #[serde(alias = "PlaylistItemIds", alias = "playlistItemIds", default)]
    playlist_item_ids: Vec<Uuid>,
    #[serde(alias = "ClearPlaylist", alias = "clearPlaylist", default)]
    clear_playlist: bool,
    #[serde(alias = "ClearPlayingItem", alias = "clearPlayingItem", default)]
    clear_playing_item: bool,
}

#[derive(Debug, Deserialize)]
struct MovePlaylistItemRequest {
    #[serde(alias = "PlaylistItemId", alias = "playlistItemId")]
    playlist_item_id: Uuid,
    #[serde(alias = "NewIndex", alias = "newIndex")]
    new_index: i32,
}

#[derive(Debug, Deserialize)]
struct SetPlaylistItemRequest {
    #[serde(alias = "PlaylistItemId", alias = "playlistItemId")]
    playlist_item_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct ItemNavRequest {
    #[serde(alias = "PlaylistItemId", alias = "playlistItemId")]
    playlist_item_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct SeekRequest {
    #[serde(alias = "PositionTicks", alias = "positionTicks")]
    position_ticks: i64,
}

#[derive(Debug, Deserialize)]
struct BufferRequest {
    #[serde(alias = "When", alias = "when")]
    _when: Option<DateTime<Utc>>,
    #[serde(alias = "PositionTicks", alias = "positionTicks")]
    position_ticks: Option<i64>,
    #[serde(alias = "IsPlaying", alias = "isPlaying")]
    is_playing: Option<bool>,
    #[serde(alias = "PlaylistItemId", alias = "playlistItemId")]
    _playlist_item_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct PingRequest {
    #[serde(alias = "Ping", alias = "ping")]
    ping: i64,
}

#[derive(Debug, Deserialize)]
struct IgnoreWaitRequest {
    #[serde(alias = "IgnoreWait", alias = "ignoreWait")]
    ignore_wait: bool,
}

#[derive(Debug, Deserialize)]
struct RepeatModeRequest {
    #[serde(alias = "Mode", alias = "mode")]
    mode: String,
}

#[derive(Debug, Deserialize)]
struct ShuffleModeRequest {
    #[serde(alias = "Mode", alias = "mode")]
    mode: String,
}

fn send_group_update(
    state: &AppState,
    devices: &[String],
    group_id: Uuid,
    update_type: &str,
    data: Value,
) {
    let payload = json!({
        "GroupId": group_id,
        "Type": update_type,
        "Data": data,
    });
    for device_id in devices {
        let _ = state.ctx.ws_tx.send(WsEvent::SyncPlayGroupUpdate {
            device_id: device_id.clone(),
            data: payload.clone(),
        });
    }
}

fn send_playback_command(
    state: &AppState,
    devices: &[String],
    group_id: Uuid,
    playlist_item_id: Uuid,
    command: &str,
    position_ticks: Option<i64>,
    when: DateTime<Utc>,
    emitted_at: DateTime<Utc>,
) {
    let mut payload = json!({
        "GroupId": group_id,
        "PlaylistItemId": playlist_item_id,
        "When": when,
        "Command": command,
        "EmittedAt": emitted_at,
    });
    if let Some(pos) = position_ticks {
        payload["PositionTicks"] = json!(pos);
    }
    for device_id in devices {
        let _ = state.ctx.ws_tx.send(WsEvent::SyncPlayCommand {
            device_id: device_id.clone(),
            data: payload.clone(),
        });
    }
}

fn leave_group_locked(
    mgr: &mut SyncPlayManager,
    device_id: &str,
) -> Option<(Uuid, String, Vec<String>, bool)> {
    let group_id = mgr.device_to_group.remove(device_id)?;
    let group = mgr.groups.get_mut(&group_id)?;
    let removed = group.participants.remove(device_id);
    let username = removed
        .map(|p| p.username)
        .unwrap_or_else(|| "Unknown".to_string());
    group.last_updated_at = Utc::now();
    let remaining_devices = group.participant_device_ids();
    let empty = remaining_devices.is_empty();
    if empty {
        mgr.groups.remove(&group_id);
    }
    Some((group_id, username, remaining_devices, empty))
}

/// Called by WebSocket connect handler to cancel any pending disconnect grace timer.
pub fn handle_device_connect(device_id: &str) {
    let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
    mgr.disconnected_at.remove(device_id);
}

/// Called by WebSocket disconnect handler so dropped devices leave SyncPlay cleanly
/// after a short grace period (allowing transient Wi-Fi / WireGuard / iOS blips to reconnect).
pub fn handle_device_disconnect(state: &AppState, device_id: &str) {
    let now = Utc::now();
    let in_group = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        if mgr.device_to_group.contains_key(device_id) {
            mgr.disconnected_at.insert(device_id.to_string(), now);
            true
        } else {
            false
        }
    };
    if !in_group {
        return;
    }

    let state_bg = state.clone();
    let dev = device_id.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(DISCONNECT_GRACE_SECS)).await;
        let left = {
            let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
            if mgr.disconnected_at.get(&dev) != Some(&now) {
                return;
            }
            mgr.disconnected_at.remove(&dev);
            leave_group_locked(&mut mgr, &dev)
        };
        if let Some((group_id, username, remaining, _empty)) = left {
            info!(%group_id, device_id = %dev, %username, "SyncPlay participant disconnected (grace expired)");
            if !remaining.is_empty() {
                send_group_update(&state_bg, &remaining, group_id, "UserLeft", json!(username));
            }
        }
    });
}

/// Log client playback progress + drift vs. the SyncPlay group clock when in a group,
/// and work around Moonfin for tvOS's local-only play/pause (Moonfin-Core#2713) by
/// mirroring tvOS pause/resume transitions to the group.
pub fn handle_progress_if_in_group(
    state: &AppState,
    device_id: &str,
    username: &str,
    app_name: &str,
    is_paused: bool,
    was_paused: bool,
    position_ticks: Option<i64>,
) {
    let now = Utc::now();
    enum AutoAction {
        Pause {
            group_id: Uuid,
            devices: Vec<String>,
            item_id: Uuid,
            pos: i64,
        },
        Unpause {
            group_id: Uuid,
            devices: Vec<String>,
            item_id: Uuid,
            pos: i64,
            when: DateTime<Utc>,
        },
    }

    let action = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(device_id) else {
            return;
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return;
        };
        let group_pos_ms = group.current_position_ticks(now) / 10_000;
        let client_pos_ms = position_ticks.map(|t| t / 10_000);
        let drift_ms = client_pos_ms.map(|c| c - group_pos_ms);
        info!(
            %group_id,
            %username,
            %device_id,
            %app_name,
            group_state = ?group.state,
            is_paused,
            was_paused,
            client_pos_ms = ?client_pos_ms,
            group_pos_ms,
            drift_ms = ?drift_ms,
            "SyncPlay progress"
        );

        let is_tvos = app_name.eq_ignore_ascii_case("Moonfin for tvOS");
        let elapsed_since_update_ms = (now - group.last_updated_at).num_milliseconds();
        if is_tvos {
            if group.state == GroupStateType::Playing
                && elapsed_since_update_ms >= 4000
                && is_paused
                && !was_paused
                && drift_ms.unwrap_or(0) <= 500
            {
                let pos = position_ticks
                    .unwrap_or_else(|| group.current_position_ticks(now))
                    .max(0);
                group.position_ticks = pos;
                group.position_updated_at = now;
                group.state = GroupStateType::Paused;
                group.last_updated_at = now;
                Some(AutoAction::Pause {
                    group_id,
                    devices: group.participant_device_ids(),
                    item_id: group.current_playlist_item_id(),
                    pos,
                })
            } else if group.state == GroupStateType::Paused
                && elapsed_since_update_ms >= 3000
                && !is_paused
                && (was_paused || client_pos_ms.is_some_and(|c| c > group_pos_ms + 1500))
            {
                let base_pos = position_ticks
                    .unwrap_or_else(|| group.current_position_ticks(now))
                    .max(0);
                let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
                let pos = base_pos + lead * 10_000;
                let when = now + Duration::milliseconds(lead);
                group.position_ticks = pos;
                group.position_updated_at = when;
                group.state = GroupStateType::Playing;
                group.last_updated_at = now;
                Some(AutoAction::Unpause {
                    group_id,
                    devices: group.participant_device_ids(),
                    item_id: group.current_playlist_item_id(),
                    pos,
                    when,
                })
            } else {
                None
            }
        } else {
            None
        }
    };

    match action {
        Some(AutoAction::Pause {
            group_id,
            devices,
            item_id,
            pos,
        }) => {
            info!(
                %group_id,
                %username,
                %device_id,
                pos_ms = pos / 10_000,
                "SyncPlay auto-Pause from Moonfin tvOS progress workaround"
            );
            send_group_update(
                state,
                &devices,
                group_id,
                "StateUpdate",
                json!({ "State": GroupStateType::Paused, "Reason": "Pause" }),
            );
            send_playback_command(
                state,
                &devices,
                group_id,
                item_id,
                "Pause",
                Some(pos),
                now,
                now,
            );
        }
        Some(AutoAction::Unpause {
            group_id,
            devices,
            item_id,
            pos,
            when,
        }) => {
            info!(
                %group_id,
                %username,
                %device_id,
                pos_ms = pos / 10_000,
                when = %when,
                "SyncPlay auto-Unpause from Moonfin tvOS progress workaround"
            );
            send_group_update(
                state,
                &devices,
                group_id,
                "StateUpdate",
                json!({ "State": GroupStateType::Playing, "Reason": "Unpause" }),
            );
            send_playback_command(
                state,
                &devices,
                group_id,
                item_id,
                "Unpause",
                Some(pos),
                when,
                now,
            );
        }
        None => {}
    }
}

#[get("/syncplay/list")]
pub async fn syncplay_list(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
    let list: Vec<GroupInfoDto> = mgr.groups.values().map(|g| g.info_dto()).collect();
    Ok(Json(list))
}

#[get("/syncplay/{id}")]
pub async fn syncplay_get_group(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    let mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
    match mgr.groups.get(&id) {
        Some(group) => Ok((StatusCode::OK, Json(group.info_dto())).into_response()),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

#[post("/syncplay/new")]
pub async fn syncplay_new(
    State(state): State<AppState>,
    session: auth::AuthSession,
    body: Option<Json<NewGroupRequest>>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let username = session.user.username.clone();
    let group_name = body
        .and_then(|Json(r)| r.group_name)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{}'s Group", username));

    let (prev_left, info_dto) = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let prev = leave_group_locked(&mut mgr, &device_id);
        let host = Participant {
            device_id: device_id.clone(),
            user_id: session.user.id,
            username: username.clone(),
            ping_ms: 0,
            is_ready: true,
            ignore_wait: false,
        };
        let group = SyncPlayGroup::new(group_name, host);
        let group_id = group.id;
        let dto = group.info_dto();
        mgr.groups.insert(group_id, group);
        mgr.device_to_group.insert(device_id.clone(), group_id);
        (prev, dto)
    };

    if let Some((old_id, old_user, remaining, _)) = prev_left {
        if !remaining.is_empty() {
            send_group_update(&state, &remaining, old_id, "UserLeft", json!(old_user));
        }
    }

    info!(group_id = %info_dto.group_id, %username, %device_id, "SyncPlay group created");
    send_group_update(
        &state,
        &[device_id],
        info_dto.group_id,
        "GroupJoined",
        serde_json::to_value(&info_dto).unwrap_or_default(),
    );

    Ok(Json(info_dto))
}

#[post("/syncplay/join")]
pub async fn syncplay_join(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<JoinGroupRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let username = session.user.username.clone();
    let now = Utc::now();

    let result = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        if !mgr.groups.contains_key(&req.group_id) {
            None
        } else {
            let prev = leave_group_locked(&mut mgr, &device_id);
            let group = mgr.groups.get_mut(&req.group_id).unwrap();
            let existing_devices = group.participant_device_ids();
            group.participants.insert(
                device_id.clone(),
                Participant {
                    device_id: device_id.clone(),
                    user_id: session.user.id,
                    username: username.clone(),
                    ping_ms: 0,
                    is_ready: group.state != GroupStateType::Waiting,
                    ignore_wait: false,
                },
            );
            group.last_updated_at = now;
            let dto = group.info_dto();
            let queue_data = if !group.queue.is_empty() {
                Some(group.play_queue_update_data("Join", now))
            } else {
                None
            };
            let group_state = group.state;
            let current_pos = group.current_position_ticks(now);
            let item_id = group.current_playlist_item_id();
            mgr.device_to_group.insert(device_id.clone(), req.group_id);
            Some((
                prev,
                existing_devices,
                dto,
                queue_data,
                group_state,
                current_pos,
                item_id,
            ))
        }
    };

    let Some((prev, existing_devices, dto, queue_data, group_state, current_pos, item_id)) = result
    else {
        send_group_update(
            &state,
            &[device_id],
            req.group_id,
            "GroupDoesNotExist",
            json!("Group does not exist"),
        );
        return Ok(StatusCode::NOT_FOUND);
    };

    if let Some((old_id, old_user, remaining, _)) = prev {
        if !remaining.is_empty() {
            send_group_update(&state, &remaining, old_id, "UserLeft", json!(old_user));
        }
    }

    info!(group_id = %req.group_id, %username, %device_id, "SyncPlay participant joined");
    if !existing_devices.is_empty() {
        send_group_update(
            &state,
            &existing_devices,
            req.group_id,
            "UserJoined",
            json!(username),
        );
    }
    send_group_update(
        &state,
        &[device_id.clone()],
        req.group_id,
        "GroupJoined",
        serde_json::to_value(&dto).unwrap_or_default(),
    );
    if let Some(qdata) = queue_data {
        send_group_update(
            &state,
            &[device_id.clone()],
            req.group_id,
            "PlayQueue",
            qdata,
        );
        send_group_update(
            &state,
            &[device_id.clone()],
            req.group_id,
            "StateUpdate",
            json!({ "State": group_state, "Reason": "Join" }),
        );
        if group_state == GroupStateType::Playing {
            let when = now + Duration::milliseconds(SYNC_LEAD_TIME_MS);
            send_playback_command(
                &state,
                &[device_id],
                req.group_id,
                item_id,
                "Unpause",
                Some(current_pos),
                when,
                now,
            );
        }
    }

    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/leave")]
pub async fn syncplay_leave(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let left = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        leave_group_locked(&mut mgr, &device_id)
    };

    if let Some((group_id, username, remaining, _)) = left {
        info!(%group_id, %username, %device_id, "SyncPlay participant left");
        send_group_update(
            &state,
            &[device_id],
            group_id,
            "GroupLeft",
            json!("GroupLeft"),
        );
        if !remaining.is_empty() {
            send_group_update(&state, &remaining, group_id, "UserLeft", json!(username));
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setnewqueue")]
pub async fn syncplay_set_new_queue(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<SetNewQueueRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        // Cap large TV season queues (e.g. 22 episodes) to a window around the
        // playing item (prev + current + next 2) so joining clients don't stall
        // fetching MediaSources for an entire season in parallel.
        let (sliced_queue, adjusted_pos) = if req.playing_queue.len() > 5 {
            let len = req.playing_queue.len();
            let pos = (req.playing_item_position.clamp(0, (len as i32) - 1)) as usize;
            let start = pos.saturating_sub(1);
            let end = (pos + 3).min(len);
            (req.playing_queue[start..end].to_vec(), (pos - start) as i32)
        } else {
            let pos = if req.playing_queue.is_empty() {
                -1
            } else {
                req.playing_item_position
                    .clamp(0, (req.playing_queue.len() as i32) - 1)
            };
            (req.playing_queue, pos)
        };
        group.queue = sliced_queue
            .into_iter()
            .map(|item_id| QueueItem {
                item_id,
                playlist_item_id: Uuid::new_v4(),
            })
            .collect();
        group.playing_item_position = adjusted_pos;
        group.position_ticks = req.start_position_ticks.max(0);
        group.position_updated_at = now;
        group.state = if group.queue.is_empty() {
            GroupStateType::Idle
        } else {
            GroupStateType::Waiting
        };
        for p in group.participants.values_mut() {
            p.is_ready = false;
        }
        group.last_updated_at = now;
        let devices = group.participant_device_ids();
        let qdata = group.play_queue_update_data("NewPlaylist", now);
        let state_val = group.state;
        (group_id, devices, qdata, state_val)
    };

    let (group_id, devices, qdata, state_val) = update;
    send_group_update(&state, &devices, group_id, "PlayQueue", qdata);
    send_group_update(
        &state,
        &devices,
        group_id,
        "StateUpdate",
        json!({ "State": state_val, "Reason": "NewPlaylist" }),
    );

    // Safety fallback: if a participant never sends /syncplay/ready within 4s,
    // start playback anyway so the group never hangs indefinitely at 0:00.
    if state_val == GroupStateType::Waiting {
        let state_bg = state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            let now_bg = Utc::now();
            let auto_start = {
                let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
                let Some(group) = mgr.groups.get_mut(&group_id) else {
                    return;
                };
                if group.state != GroupStateType::Waiting || group.last_updated_at != now {
                    return;
                }
                for p in group.participants.values_mut() {
                    p.is_ready = true;
                }
                let pos = group.position_ticks;
                let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
                let when = now_bg + Duration::milliseconds(lead);
                group.position_updated_at = when;
                group.state = GroupStateType::Playing;
                group.last_updated_at = now_bg;
                Some((
                    group.participant_device_ids(),
                    group.current_playlist_item_id(),
                    pos,
                    when,
                ))
            };
            if let Some((devs, item_id, pos, when)) = auto_start {
                send_group_update(
                    &state_bg,
                    &devs,
                    group_id,
                    "StateUpdate",
                    json!({ "State": GroupStateType::Playing, "Reason": "Ready" }),
                );
                send_playback_command(
                    &state_bg,
                    &devs,
                    group_id,
                    item_id,
                    "Unpause",
                    Some(pos),
                    when,
                    now_bg,
                );
            }
        });
    }

    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/queue")]
pub async fn syncplay_queue(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<QueueRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let new_items: Vec<QueueItem> = req
            .item_ids
            .into_iter()
            .map(|item_id| QueueItem {
                item_id,
                playlist_item_id: Uuid::new_v4(),
            })
            .collect();
        if req
            .mode
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("QueueNext"))
            && group.playing_item_position >= 0
        {
            let insert_at = ((group.playing_item_position + 1) as usize).min(group.queue.len());
            for (i, item) in new_items.into_iter().enumerate() {
                group.queue.insert(insert_at + i, item);
            }
        } else {
            group.queue.extend(new_items);
        }
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("Queue", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/removefromplaylist")]
pub async fn syncplay_remove_from_playlist(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<RemoveFromPlaylistRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if req.clear_playlist {
            group.queue.clear();
            group.playing_item_position = -1;
            if req.clear_playing_item {
                group.state = GroupStateType::Idle;
            }
        } else {
            group
                .queue
                .retain(|q| !req.playlist_item_ids.contains(&q.playlist_item_id));
            if group.queue.is_empty() {
                group.playing_item_position = -1;
            } else if group.playing_item_position >= group.queue.len() as i32 {
                group.playing_item_position = (group.queue.len() as i32) - 1;
            }
        }
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("RemoveItems", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/moveplaylistitem")]
pub async fn syncplay_move_playlist_item(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<MovePlaylistItemRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if let Some(old_idx) = group
            .queue
            .iter()
            .position(|q| q.playlist_item_id == req.playlist_item_id)
        {
            let item = group.queue.remove(old_idx);
            let new_idx = (req.new_index.max(0) as usize).min(group.queue.len());
            group.queue.insert(new_idx, item);
            group.last_updated_at = now;
        }
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("MoveItem", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setplaylistitem")]
pub async fn syncplay_set_playlist_item(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<SetPlaylistItemRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(idx) = group
            .queue
            .iter()
            .position(|q| q.playlist_item_id == req.playlist_item_id)
        else {
            return Ok(StatusCode::NO_CONTENT);
        };
        group.playing_item_position = idx as i32;
        group.position_ticks = 0;
        group.position_updated_at = now;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("SetCurrentItem", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/nextitem")]
pub async fn syncplay_next_item(
    State(state): State<AppState>,
    session: auth::AuthSession,
    _body: Option<Json<ItemNavRequest>>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if (group.playing_item_position + 1) < (group.queue.len() as i32) {
            group.playing_item_position += 1;
            group.position_ticks = 0;
            group.position_updated_at = now;
            group.last_updated_at = now;
        }
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("NextItem", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/previousitem")]
pub async fn syncplay_previous_item(
    State(state): State<AppState>,
    session: auth::AuthSession,
    _body: Option<Json<ItemNavRequest>>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if group.playing_item_position > 0 {
            group.playing_item_position -= 1;
            group.position_ticks = 0;
            group.position_updated_at = now;
            group.last_updated_at = now;
        }
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("PreviousItem", now),
        )
    };

    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/pause")]
pub async fn syncplay_pause(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if group.state == GroupStateType::Paused
            && (now - group.last_updated_at).num_milliseconds() < 1000
        {
            return Ok(StatusCode::NO_CONTENT);
        }
        let pos = group.current_position_ticks(now);
        group.position_ticks = pos;
        group.position_updated_at = now;
        group.state = GroupStateType::Paused;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.current_playlist_item_id(),
            pos,
        )
    };

    let (group_id, devices, item_id, pos) = update;
    info!(
        %group_id,
        username = %session.user.username,
        %device_id,
        pos_ms = pos / 10_000,
        "SyncPlay Pause"
    );
    send_group_update(
        &state,
        &devices,
        group_id,
        "StateUpdate",
        json!({ "State": GroupStateType::Paused, "Reason": "Pause" }),
    );
    send_playback_command(
        &state,
        &devices,
        group_id,
        item_id,
        "Pause",
        Some(pos),
        now,
        now,
    );
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/unpause")]
pub async fn syncplay_unpause(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if group.state == GroupStateType::Playing
            && (now - group.last_updated_at).num_milliseconds() < 1000
        {
            return Ok(StatusCode::NO_CONTENT);
        }
        let pos = group.current_position_ticks(now);
        let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
        let when = now + Duration::milliseconds(lead);
        group.position_ticks = pos;
        group.position_updated_at = when;
        group.state = GroupStateType::Playing;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.current_playlist_item_id(),
            pos,
            when,
        )
    };

    let (group_id, devices, item_id, pos, when) = update;
    info!(
        %group_id,
        username = %session.user.username,
        %device_id,
        pos_ms = pos / 10_000,
        when = %when,
        "SyncPlay Unpause"
    );
    send_group_update(
        &state,
        &devices,
        group_id,
        "StateUpdate",
        json!({ "State": GroupStateType::Playing, "Reason": "Unpause" }),
    );
    send_playback_command(
        &state,
        &devices,
        group_id,
        item_id,
        "Unpause",
        Some(pos),
        when,
        now,
    );
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/seek")]
pub async fn syncplay_seek(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<SeekRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let pos = req.position_ticks.max(0);
        let was_playing = matches!(
            group.state,
            GroupStateType::Playing | GroupStateType::Waiting
        );
        group.position_ticks = pos;
        group.position_updated_at = now;
        if was_playing {
            group.state = GroupStateType::Waiting;
            for p in group.participants.values_mut() {
                p.is_ready = false;
            }
        }
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.current_playlist_item_id(),
            pos,
            was_playing,
        )
    };

    let (group_id, devices, item_id, pos, was_playing) = update;
    info!(
        %group_id,
        username = %session.user.username,
        %device_id,
        pos_ms = pos / 10_000,
        was_playing,
        "SyncPlay Seek"
    );
    if was_playing {
        send_group_update(
            &state,
            &devices,
            group_id,
            "StateUpdate",
            json!({ "State": GroupStateType::Waiting, "Reason": "Seek" }),
        );
    }
    send_playback_command(
        &state,
        &devices,
        group_id,
        item_id,
        "Seek",
        Some(pos),
        now,
        now,
    );
    if was_playing {
        let state_bg = state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            let now_bg = Utc::now();
            let auto_start = {
                let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
                let Some(group) = mgr.groups.get_mut(&group_id) else {
                    return;
                };
                if group.state != GroupStateType::Waiting || group.last_updated_at != now {
                    return;
                }
                for p in group.participants.values_mut() {
                    p.is_ready = true;
                }
                let p_ticks = group.position_ticks;
                let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
                let when = now_bg + Duration::milliseconds(lead);
                group.position_updated_at = when;
                group.state = GroupStateType::Playing;
                group.last_updated_at = now_bg;
                Some((
                    group.participant_device_ids(),
                    group.current_playlist_item_id(),
                    p_ticks,
                    when,
                ))
            };
            if let Some((devs, pl_id, p_ticks, when)) = auto_start {
                send_group_update(
                    &state_bg,
                    &devs,
                    group_id,
                    "StateUpdate",
                    json!({ "State": GroupStateType::Playing, "Reason": "Ready" }),
                );
                send_playback_command(
                    &state_bg,
                    &devs,
                    group_id,
                    pl_id,
                    "Unpause",
                    Some(p_ticks),
                    when,
                    now_bg,
                );
            }
        });
    }
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/stop")]
pub async fn syncplay_stop(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if group.state == GroupStateType::Idle
            && (now - group.last_updated_at).num_milliseconds() < 1000
        {
            return Ok(StatusCode::NO_CONTENT);
        }
        let item_id = group.current_playlist_item_id();
        group.state = GroupStateType::Idle;
        group.position_ticks = 0;
        group.position_updated_at = now;
        group.last_updated_at = now;
        (group_id, group.participant_device_ids(), item_id)
    };

    let (group_id, devices, item_id) = update;
    send_group_update(
        &state,
        &devices,
        group_id,
        "StateUpdate",
        json!({ "State": GroupStateType::Idle, "Reason": "Stop" }),
    );
    send_playback_command(&state, &devices, group_id, item_id, "Stop", None, now, now);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/buffering")]
pub async fn syncplay_buffering(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<BufferRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if let Some(p) = group.participants.get_mut(&device_id) {
            if p.ignore_wait {
                return Ok(StatusCode::NO_CONTENT);
            }
            p.is_ready = false;
        }
        let pos = req
            .position_ticks
            .unwrap_or_else(|| group.current_position_ticks(now));
        group.position_ticks = pos;
        group.position_updated_at = now;
        group.state = GroupStateType::Waiting;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.current_playlist_item_id(),
            pos,
        )
    };

    let (group_id, devices, item_id, pos) = update;
    info!(
        %group_id,
        username = %session.user.username,
        %device_id,
        pos_ms = pos / 10_000,
        "SyncPlay Buffering"
    );
    send_group_update(
        &state,
        &devices,
        group_id,
        "StateUpdate",
        json!({ "State": GroupStateType::Waiting, "Reason": "Buffer" }),
    );
    send_playback_command(
        &state,
        &devices,
        group_id,
        item_id,
        "Pause",
        Some(pos),
        now,
        now,
    );

    // Safety fallback: never stay stuck in Waiting forever if Buffering overwrote
    // SetNewQueue/Seek's last_updated_at or a client never sends Ready.
    let state_bg = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        let now_bg = Utc::now();
        let auto_start = {
            let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
            let Some(group) = mgr.groups.get_mut(&group_id) else {
                return;
            };
            if group.state != GroupStateType::Waiting || group.last_updated_at != now {
                return;
            }
            for p in group.participants.values_mut() {
                p.is_ready = true;
            }
            let p_ticks = group.position_ticks;
            let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
            let when = now_bg + Duration::milliseconds(lead);
            group.position_updated_at = when;
            group.state = GroupStateType::Playing;
            group.last_updated_at = now_bg;
            Some((
                group.participant_device_ids(),
                group.current_playlist_item_id(),
                p_ticks,
                when,
            ))
        };
        if let Some((devs, pl_id, p_ticks, when)) = auto_start {
            info!(
                %group_id,
                pos_ms = p_ticks / 10_000,
                when = %when,
                "SyncPlay Buffering 4s fallback -> broadcasting Unpause"
            );
            send_group_update(
                &state_bg,
                &devs,
                group_id,
                "StateUpdate",
                json!({ "State": GroupStateType::Playing, "Reason": "Ready" }),
            );
            send_playback_command(
                &state_bg,
                &devs,
                group_id,
                pl_id,
                "Unpause",
                Some(p_ticks),
                when,
                now_bg,
            );
        }
    });
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/ready")]
pub async fn syncplay_ready(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<BufferRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();

    let resume = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        if let Some(p) = group.participants.get_mut(&device_id) {
            p.is_ready = true;
        }
        if group.state == GroupStateType::Waiting && group.all_ready() {
            let pos = group.position_ticks;
            let lead = SYNC_LEAD_TIME_MS + group.max_ping_ms();
            let when = now + Duration::milliseconds(lead);
            group.position_ticks = pos;
            group.position_updated_at = when;
            group.state = GroupStateType::Playing;
            group.last_updated_at = now;
            info!(
                %group_id,
                username = %session.user.username,
                %device_id,
                req_pos_ms = ?req.position_ticks.map(|t| t / 10_000),
                req_is_playing = ?req.is_playing,
                group_pos_ms = pos / 10_000,
                when = %when,
                "SyncPlay Ready -> all ready, broadcasting Unpause"
            );
            Some((
                group_id,
                group.participant_device_ids(),
                group.current_playlist_item_id(),
                pos,
                when,
            ))
        } else if group.state == GroupStateType::Playing {
            info!(
                %group_id,
                username = %session.user.username,
                %device_id,
                req_pos_ms = ?req.position_ticks.map(|t| t / 10_000),
                req_is_playing = ?req.is_playing,
                group_pos_ms = group.position_ticks / 10_000,
                "SyncPlay Ready while Playing -> echoing Unpause to caller"
            );
            // Answer a late joiner's Ready while already Playing with the
            // group's unchanged sync point so it unpauses in lockstep.
            Some((
                group_id,
                vec![device_id.clone()],
                group.current_playlist_item_id(),
                group.position_ticks,
                group.position_updated_at,
            ))
        } else {
            info!(
                %group_id,
                username = %session.user.username,
                %device_id,
                state = ?group.state,
                all_ready = group.all_ready(),
                req_pos_ms = ?req.position_ticks.map(|t| t / 10_000),
                req_is_playing = ?req.is_playing,
                "SyncPlay Ready (still waiting or paused)"
            );
            None
        }
    };

    if let Some((group_id, devices, item_id, pos, when)) = resume {
        send_group_update(
            &state,
            &devices,
            group_id,
            "StateUpdate",
            json!({ "State": GroupStateType::Playing, "Reason": "Ready" }),
        );
        send_playback_command(
            &state,
            &devices,
            group_id,
            item_id,
            "Unpause",
            Some(pos),
            when,
            now,
        );
    }
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/ping")]
pub async fn syncplay_ping(
    State(_state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<PingRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
    mgr.disconnected_at.remove(&device_id);
    if let Some(&group_id) = mgr.device_to_group.get(&device_id) {
        if let Some(group) = mgr.groups.get_mut(&group_id) {
            if let Some(p) = group.participants.get_mut(&device_id) {
                p.ping_ms = req.ping.clamp(0, 5000);
            }
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setignorewait")]
pub async fn syncplay_set_ignore_wait(
    State(_state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<IgnoreWaitRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
    mgr.disconnected_at.remove(&device_id);
    if let Some(&group_id) = mgr.device_to_group.get(&device_id) {
        if let Some(group) = mgr.groups.get_mut(&group_id) {
            if let Some(p) = group.participants.get_mut(&device_id) {
                p.ignore_wait = req.ignore_wait;
            }
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setrepeatmode")]
pub async fn syncplay_set_repeat_mode(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<RepeatModeRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();
    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        group.repeat_mode = req.mode;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("RepeatMode", now),
        )
    };
    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

#[post("/syncplay/setshufflemode")]
pub async fn syncplay_set_shuffle_mode(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<ShuffleModeRequest>,
) -> Result<impl IntoResponse> {
    let device_id = session.device.id.clone();
    let now = Utc::now();
    let update = {
        let mut mgr = MANAGER.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&group_id) = mgr.device_to_group.get(&device_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let Some(group) = mgr.groups.get_mut(&group_id) else {
            return Ok(StatusCode::NO_CONTENT);
        };
        group.shuffle_mode = req.mode;
        group.last_updated_at = now;
        (
            group_id,
            group.participant_device_ids(),
            group.play_queue_update_data("ShuffleMode", now),
        )
    };
    send_group_update(&state, &update.1, update.0, "PlayQueue", update.2);
    Ok(StatusCode::NO_CONTENT)
}

use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::LazyLock,
    time::Duration,
};

use axum::{
    Json,
    extract::{Path, Query, State},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
};
use axum_anyhow::ApiResult as Result;
use http::StatusCode;
use remux_macros::{delete, get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::broadcast;
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use tracing::warn;
use uuid::Uuid;

use crate::{AppState, api, common, db, db::auth, sdks};

static SETTINGS_EVENTS: LazyLock<broadcast::Sender<Uuid>> = LazyLock::new(|| {
    let (tx, _) = broadcast::channel(64);
    tx
});

/// Cached TMDB `/recommendations` ID lists keyed by `("movie" | "tv", tmdb_id)`.
/// Keeps Home ("Since You Watched") and detail-page ("More Like This") loads
/// fast without re-querying TMDB on every refresh.
static TMDB_RECOMMENDATIONS_CACHE: LazyLock<moka::sync::Cache<(&'static str, i64), Vec<i64>>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(12 * 60 * 60))
            .max_capacity(2048)
            .build()
    });

/// Cached TMDB `/discover/movie?with_keywords=...` ID lists keyed by holiday slug.
static TMDB_SEASONAL_CACHE: LazyLock<moka::sync::Cache<&'static str, Vec<i64>>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(12 * 60 * 60))
            .max_capacity(32)
            .build()
    });

pub fn tmdb_recommendations_cache_entry_count() -> u64 {
    TMDB_RECOMMENDATIONS_CACHE.run_pending_tasks();
    TMDB_RECOMMENDATIONS_CACHE.entry_count()
}

fn notify_settings_updated(user_id: Uuid) {
    let _ = SETTINGS_EVENTS.send(user_id);
}

const MOONFIN_SETTINGS_CLIENT: &str = "moonfin";
const MOONFIN_SETTINGS_ID: &str = "settings";
const MOONFIN_COLLECTION_ORDER_CLIENT: &str = "moonfin-collection-order";
const VALID_PROFILES: [&str; 4] = ["global", "desktop", "mobile", "tv"];

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MoonfinPingResponse {
    installed: bool,
    version: &'static str,
    settings_sync_enabled: bool,
    server_name: &'static str,
    seerr_enabled: bool,
    seerr_url: Option<&'static str>,
    mdblist_available: bool,
    tmdb_available: bool,
    tmdb_thumbs_supported: bool,
    tmdb_person_links_supported: bool,
    tmdb_reviews_supported: bool,
    tmdb_details_supported: bool,
    discover_charts_supported: bool,
    messages_supported: bool,
    pin_supported: bool,
    smart_search_enabled: bool,
    incomplete_recordings_supported: bool,
    recording_owners_supported: bool,
    extended_complete_showings_supported: bool,
    recommendations_supported: bool,
    socket_relay: bool,
    calendar_available: bool,
    calendar_days_back: i32,
    calendar_days_ahead: i32,
    calendar_reminders: bool,
    arr_queue_available: bool,
    push_supported: bool,
    default_settings: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct MoonfinSaveRequest {
    #[serde(alias = "Settings")]
    settings: Option<Value>,
    #[serde(alias = "ClientId")]
    client_id: Option<String>,
    #[serde(alias = "MergeMode")]
    merge_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MoonfinProfileSaveRequest {
    #[serde(alias = "Profile")]
    profile: Option<Value>,
    #[serde(alias = "ClientId")]
    client_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MoonfinSaveResponse {
    success: bool,
    created: bool,
    user_id: Uuid,
}

fn deep_merge(base: &mut Value, incoming: Value) {
    match (base, incoming) {
        (Value::Object(base_map), Value::Object(in_map)) => {
            for (k, v) in in_map {
                match base_map.get_mut(&k) {
                    Some(existing) if existing.is_object() && v.is_object() => {
                        deep_merge(existing, v);
                    }
                    _ => {
                        base_map.insert(k, v);
                    }
                }
            }
        }
        (base_slot, incoming_val) => {
            *base_slot = incoming_val;
        }
    }
}

async fn load_pref_json(
    db: &sqlx::SqlitePool,
    user_id: Uuid,
    client: &str,
    id: &str,
) -> Result<Option<Value>> {
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT data FROM jellyfin_display_prefs WHERE user_id = ?1 AND client = ?2 AND id = ?3 LIMIT 1",
    )
    .bind(user_id)
    .bind(client)
    .bind(id)
    .fetch_optional(db)
    .await?;

    match raw {
        Some(text) => Ok(serde_json::from_str::<Value>(&text).ok()),
        None => Ok(None),
    }
}

async fn save_pref_json(
    db: &sqlx::SqlitePool,
    user_id: Uuid,
    client: &str,
    id: &str,
    value: &Value,
) -> Result<()> {
    let serialized = serde_json::to_string(value)?;
    sqlx::query(
        r#"
        INSERT INTO jellyfin_display_prefs (id, user_id, client, data)
        VALUES (?1, ?2, ?3, ?4)
        ON CONFLICT(user_id, client, id) DO UPDATE SET
            data = excluded.data
        "#,
    )
    .bind(id)
    .bind(user_id)
    .bind(client)
    .bind(serialized)
    .execute(db)
    .await?;
    Ok(())
}

async fn delete_pref(
    db: &sqlx::SqlitePool,
    user_id: Uuid,
    client: &str,
    id: &str,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM jellyfin_display_prefs WHERE user_id = ?1 AND client = ?2 AND id = ?3",
    )
    .bind(user_id)
    .bind(client)
    .bind(id)
    .execute(db)
    .await?;
    Ok(())
}

fn now_unix_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Moonfin companion plugin ping endpoint: advertises settings sync, TMDB extras
/// (when a TMDB key is configured), and recommendations while keeping
/// unimplemented optional features (Seerr, games, watchparty, etc.) disabled.
#[get("/moonfin/ping")]
pub async fn moonfin_ping(
    State(state): State<AppState>,
    _session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let tmdb_ok = super::moonfin_tmdb::tmdb_api_key(&state).await.is_some();
    Ok(Json(MoonfinPingResponse {
        installed: true,
        version: "1.0.0.0",
        settings_sync_enabled: true,
        server_name: "Jellyfin",
        seerr_enabled: false,
        seerr_url: None,
        mdblist_available: false,
        tmdb_available: tmdb_ok,
        tmdb_thumbs_supported: tmdb_ok,
        tmdb_person_links_supported: tmdb_ok,
        tmdb_reviews_supported: tmdb_ok,
        tmdb_details_supported: tmdb_ok,
        discover_charts_supported: false,
        messages_supported: false,
        pin_supported: false,
        smart_search_enabled: false,
        incomplete_recordings_supported: false,
        recording_owners_supported: false,
        extended_complete_showings_supported: false,
        recommendations_supported: true,
        socket_relay: false,
        calendar_available: false,
        calendar_days_back: 14,
        calendar_days_ahead: 90,
        calendar_reminders: false,
        arr_queue_available: false,
        push_supported: false,
        default_settings: None,
    }))
}

#[get("/moonfin/defaults")]
pub async fn moonfin_defaults(_session: auth::AuthSession) -> Result<impl IntoResponse> {
    Ok(Json(json!({})))
}

/// Real-time Server-Sent Events stream notifying connected Moonfin clients
/// whenever the authenticated user's settings change.
#[get("/moonfin/settings/stream")]
pub async fn moonfin_settings_stream(
    session: auth::AuthSession,
) -> Result<Sse<impl tokio_stream::Stream<Item = std::result::Result<Event, Infallible>>>> {
    let user_id = session.user.id;
    let rx = SETTINGS_EVENTS.subscribe();
    let initial = tokio_stream::once(Ok(Event::default().comment("connected")));
    let updates = BroadcastStream::new(rx).filter_map(move |msg| match msg {
        Ok(uid) if uid == user_id => Some(Ok(Event::default().data(r#"{"type":"settingsUpdated"}"#))),
        _ => None,
    });
    Ok(Sse::new(initial.chain(updates)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(30))
            .text("keepalive"),
    ))
}

#[get("/moonfin/settings")]
pub async fn get_moonfin_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    let existing = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?;

    match existing {
        Some(val) => Ok((StatusCode::OK, Json(val)).into_response()),
        None => Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "Error": "No settings found for user",
                "UserId": session.user.id,
            })),
        )
            .into_response()),
    }
}

#[post("/moonfin/settings")]
pub async fn save_moonfin_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Json(req): Json<MoonfinSaveRequest>,
) -> Result<impl IntoResponse> {
    let Some(incoming) = req.settings else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Settings are required" })),
        )
            .into_response());
    };
    let existing = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?;
    let created = existing.is_none();

    let replace = req
        .merge_mode
        .as_deref()
        .is_some_and(|m| m.eq_ignore_ascii_case("replace"));

    let mut next = if replace {
        incoming
    } else if let Some(mut base) = existing {
        deep_merge(&mut base, incoming);
        base
    } else {
        incoming
    };

    if let Value::Object(ref mut obj) = next {
        obj.entry("schemaVersion".to_string())
            .or_insert_with(|| json!(2));
        obj.insert("lastUpdated".to_string(), json!(now_unix_ms()));
        if let Some(cid) = req.client_id {
            obj.insert("lastUpdatedBy".to_string(), json!(cid));
        }
    }

    save_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
        &next,
    )
    .await?;
    notify_settings_updated(session.user.id);

    Ok((
        StatusCode::OK,
        Json(MoonfinSaveResponse {
            success: true,
            created,
            user_id: session.user.id,
        }),
    )
        .into_response())
}

#[delete("/moonfin/settings")]
pub async fn delete_moonfin_settings(
    State(state): State<AppState>,
    session: auth::AuthSession,
) -> Result<impl IntoResponse> {
    delete_pref(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?;
    notify_settings_updated(session.user.id);

    Ok(Json(json!({
        "success": true,
        "message": "Settings deleted",
    })))
}

#[get("/moonfin/settings/resolved/{profile}")]
pub async fn get_moonfin_resolved_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
) -> Result<impl IntoResponse> {
    let profile_key = profile.to_ascii_lowercase();
    if !VALID_PROFILES.contains(&profile_key.as_str()) {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": format!("Invalid profile: {profile}") })),
        )
            .into_response());
    }

    let Some(envelope) = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?
    else {
        return Ok((
            StatusCode::NOT_FOUND,
            Json(json!({ "Error": "No settings found" })),
        )
            .into_response());
    };

    let mut resolved = Value::Object(Map::new());
    if let Some(global) = envelope.get("global").cloned() {
        deep_merge(&mut resolved, global);
    }
    if profile_key != "global" {
        if let Some(device_profile) = envelope.get(&profile_key).cloned() {
            deep_merge(&mut resolved, device_profile);
        }
    }

    Ok((StatusCode::OK, Json(resolved)).into_response())
}

#[post("/moonfin/settings/profile/{profile}")]
pub async fn save_moonfin_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
    Json(req): Json<MoonfinProfileSaveRequest>,
) -> Result<impl IntoResponse> {
    let profile_key = profile.to_ascii_lowercase();
    if !VALID_PROFILES.contains(&profile_key.as_str()) {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": format!("Invalid profile: {profile}") })),
        )
            .into_response());
    }
    let Some(incoming_profile) = req.profile else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Profile settings are required" })),
        )
            .into_response());
    };

    let existing = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?;
    let created = existing.is_none();

    let mut envelope = existing.unwrap_or_else(|| {
        json!({
            "schemaVersion": 2,
            "syncEnabled": true,
        })
    });

    if let Value::Object(ref mut obj) = envelope {
        match obj.get_mut(&profile_key) {
            Some(existing_profile) if existing_profile.is_object() && incoming_profile.is_object() => {
                deep_merge(existing_profile, incoming_profile);
            }
            _ => {
                obj.insert(profile_key, incoming_profile);
            }
        }
        obj.insert("lastUpdated".to_string(), json!(now_unix_ms()));
        if let Some(cid) = req.client_id {
            obj.insert("lastUpdatedBy".to_string(), json!(cid));
        }
    }

    save_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
        &envelope,
    )
    .await?;
    notify_settings_updated(session.user.id);

    Ok((
        StatusCode::OK,
        Json(MoonfinSaveResponse {
            success: true,
            created,
            user_id: session.user.id,
        }),
    )
        .into_response())
}

#[delete("/moonfin/settings/profile/{profile}")]
pub async fn delete_moonfin_profile(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(profile): Path<String>,
) -> Result<impl IntoResponse> {
    let profile_key = profile.to_ascii_lowercase();
    if !VALID_PROFILES.contains(&profile_key.as_str()) || profile_key == "global" {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": format!("Invalid device profile: {profile}") })),
        )
            .into_response());
    }

    if let Some(mut envelope) = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_SETTINGS_CLIENT,
        MOONFIN_SETTINGS_ID,
    )
    .await?
    {
        if let Value::Object(ref mut obj) = envelope {
            obj.remove(&profile_key);
            obj.insert("lastUpdated".to_string(), json!(now_unix_ms()));
        }
        save_pref_json(
            &state.ctx.db,
            session.user.id,
            MOONFIN_SETTINGS_CLIENT,
            MOONFIN_SETTINGS_ID,
            &envelope,
        )
        .await?;
    }

    Ok((
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": "Profile deleted",
        })),
    )
        .into_response())
}

#[get("/moonfin/collections/{collection_id}/order")]
pub async fn get_moonfin_collection_order(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(collection_id): Path<String>,
) -> Result<impl IntoResponse> {
    let key = collection_id.to_ascii_lowercase();
    let existing = load_pref_json(
        &state.ctx.db,
        session.user.id,
        MOONFIN_COLLECTION_ORDER_CLIENT,
        &key,
    )
    .await?;

    let order: Vec<String> = existing
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();

    Ok(Json(order))
}

#[post("/moonfin/collections/{collection_id}/order")]
pub async fn save_moonfin_collection_order(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(collection_id): Path<String>,
    Json(item_ids): Json<Vec<String>>,
) -> Result<impl IntoResponse> {
    let key = collection_id.to_ascii_lowercase();
    if item_ids.is_empty() {
        delete_pref(
            &state.ctx.db,
            session.user.id,
            MOONFIN_COLLECTION_ORDER_CLIENT,
            &key,
        )
        .await?;
    } else {
        save_pref_json(
            &state.ctx.db,
            session.user.id,
            MOONFIN_COLLECTION_ORDER_CLIENT,
            &key,
            &Value::from(item_ids),
        )
        .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
pub struct MoonfinSimilarQuery {
    pub limit: Option<u32>,
    #[serde(alias = "userId")]
    #[allow(dead_code)]
    pub user_id: Option<Uuid>,
}

/// Resolve a requested item ID to the primary `(media_id, kind, tmdb_id)` target
/// for recommendations. Episodes and Seasons resolve to their parent Series.
async fn resolve_recommendation_target(
    db: &sqlx::SqlitePool,
    item_id: Uuid,
) -> Result<Option<(Uuid, db::MediaKind, Option<i64>)>> {
    #[derive(sqlx::FromRow)]
    struct TargetRow {
        id: Uuid,
        kind: String,
        parent_id: Option<Uuid>,
        grandparent_id: Option<Uuid>,
        tmdb_id: Option<i64>,
    }

    let Some(row) = sqlx::query_as::<_, TargetRow>(
        "SELECT id, kind, parent_id, grandparent_id, \
                CAST(json_extract(external_ids, '$.tmdb') AS INTEGER) AS tmdb_id \
         FROM media WHERE id = ?1 LIMIT 1",
    )
    .bind(item_id)
    .fetch_optional(db)
    .await?
    else {
        return Ok(None);
    };

    let Ok(kind) = row.kind.parse::<db::MediaKind>() else {
        return Ok(None);
    };

    match kind {
        db::MediaKind::Movie | db::MediaKind::Series => Ok(Some((row.id, kind, row.tmdb_id))),
        db::MediaKind::Season | db::MediaKind::Episode => {
            let Some(series_id) = row.grandparent_id.or(row.parent_id) else {
                return Ok(None);
            };
            let series_row = sqlx::query_as::<_, (Uuid, String, Option<i64>)>(
                "SELECT id, kind, CAST(json_extract(external_ids, '$.tmdb') AS INTEGER) \
                 FROM media WHERE id = ?1 LIMIT 1",
            )
            .bind(series_id)
            .fetch_optional(db)
            .await?;
            match series_row {
                Some((sid, skind, stmdb)) if skind == "series" => {
                    Ok(Some((sid, db::MediaKind::Series, stmdb)))
                }
                _ => Ok(None),
            }
        }
        _ => Ok(None),
    }
}

/// Fetch ordered TMDB recommendation IDs (up to 2 pages = ~40 items),
/// backed by `TMDB_RECOMMENDATIONS_CACHE` (12h TTL).
async fn fetch_tmdb_recommendation_ids(
    state: &AppState,
    kind: db::MediaKind,
    tmdb_id: i64,
) -> Vec<i64> {
    let media_type = match kind {
        db::MediaKind::Movie => "movie",
        db::MediaKind::Series => "tv",
        _ => return Vec::new(),
    };
    let cache_key = (media_type, tmdb_id);
    if let Some(cached) = TMDB_RECOMMENDATIONS_CACHE.get(&cache_key) {
        crate::telemetry::record_tmdb_recs_cache_hit();
        return cached;
    }
    crate::telemetry::record_tmdb_recs_cache_miss();

    let Ok(config) = db::Settings::get_config(&state.ctx.db).await else {
        return Vec::new();
    };
    let Some(client) = common::tmdb_client_from_config(&config, &state.ctx.config.tmdb_base_url)
    else {
        return Vec::new();
    };

    let make_endpoint = |page: u32| match kind {
        db::MediaKind::Movie => sdks::tmdb::RecommendationsEndpoint::movie(tmdb_id, page),
        db::MediaKind::Series => sdks::tmdb::RecommendationsEndpoint::tv(tmdb_id, page),
        _ => sdks::tmdb::RecommendationsEndpoint::movie(tmdb_id, page),
    };

    let page1 = match client.execute(make_endpoint(1)).await {
        Ok(resp) => resp,
        Err(err) => {
            warn!(
                tmdb_id,
                ?kind,
                error = %err,
                "TMDB recommendations page 1 failed; falling back to genre similarity"
            );
            return Vec::new();
        }
    };

    let mut seen = HashSet::with_capacity(48);
    let mut ids = Vec::with_capacity(40);
    for item in page1.results {
        if item.id != tmdb_id && seen.insert(item.id) {
            ids.push(item.id);
        }
    }

    if page1.total_pages >= 2 {
        match client.execute(make_endpoint(2)).await {
            Ok(page2) => {
                for item in page2.results {
                    if item.id != tmdb_id && seen.insert(item.id) {
                        ids.push(item.id);
                    }
                }
            }
            Err(err) => {
                warn!(
                    tmdb_id,
                    ?kind,
                    error = %err,
                    "TMDB recommendations page 2 failed; using page 1 results"
                );
            }
        }
    }

    TMDB_RECOMMENDATIONS_CACHE.insert(cache_key, ids.clone());
    ids
}

/// Moonbase-compatible server-side recommendations endpoint.
/// Uses cached TMDB `/recommendations` matched against playable items in Remux's
/// library (preserving TMDB rank order), then backfills remaining slots with
/// local genre similarity so the row stays populated even after watched filtering.
#[get("/moonfin/items/{id}/similar")]
pub async fn moonfin_items_similar(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<MoonfinSimilarQuery>,
) -> Result<impl IntoResponse> {
    let limit = q.limit.unwrap_or(20).clamp(1, 100) as usize;

    let Some((target_id, target_kind, tmdb_id)) =
        resolve_recommendation_target(&state.ctx.db, id).await?
    else {
        return Ok(Json(json!({
            "Items": [],
            "TotalRecordCount": 0,
            "StartIndex": 0,
        })));
    };

    let mut ordered_ids: Vec<Uuid> = Vec::with_capacity(limit);
    let mut seen_ids: HashSet<Uuid> = HashSet::with_capacity(limit);
    seen_ids.insert(target_id);

    // 1. TMDB recommendations intersected with playable local library items.
    if let Some(tid) = tmdb_id {
        let tmdb_ids = fetch_tmdb_recommendation_ids(&state, target_kind.clone(), tid).await;
        if !tmdb_ids.is_empty() {
            let matched = db::Media::find_ids_by_tmdb_ids(
                &state.ctx.db,
                &target_kind,
                &tmdb_ids,
                &target_id,
                &session.user,
            )
            .await?;

            let tmdb_to_media: HashMap<i64, Uuid> = matched.into_iter().collect();
            for rec_tmdb_id in tmdb_ids {
                if ordered_ids.len() >= limit {
                    break;
                }
                if let Some(&media_id) = tmdb_to_media.get(&rec_tmdb_id) {
                    if seen_ids.insert(media_id) {
                        ordered_ids.push(media_id);
                    }
                }
            }
        }
    }

    // 2. Backfill remaining slots with genre similarity so Moonfin's client-side
    //    watched/rating filters still have plenty of candidates.
    if ordered_ids.len() < limit {
        let fetch_count = (limit + ordered_ids.len()).min(100) as u32;
        let (genre_scored, _) = db::Media::get_similar_by_genres(
            &state.ctx.db,
            &target_id,
            &session.user,
            fetch_count,
            0,
        )
        .await?;
        for (media_id, _) in genre_scored {
            if ordered_ids.len() >= limit {
                break;
            }
            if seen_ids.insert(media_id) {
                ordered_ids.push(media_id);
            }
        }
    }

    if ordered_ids.is_empty() {
        return Ok(Json(json!({
            "Items": [],
            "TotalRecordCount": 0,
            "StartIndex": 0,
        })));
    }

    let filter = db::MediaFilter {
        id: Some(ordered_ids.clone()),
        user_id: Some(session.user.id),
        include_user_state: true,
        include_relations: true,
        include_people: Some(false),
        include_tags: Some(false),
        ..Default::default()
    };
    let result = db::Media::get_by_filter(&state.ctx.db, &filter).await?;

    let rank_map: HashMap<Uuid, usize> = ordered_ids
        .iter()
        .enumerate()
        .map(|(idx, &mid)| (mid, idx))
        .collect();

    let mut items: Vec<api::BaseItemDto> = result
        .records
        .into_iter()
        .map(|m| api::db_media_to_item_for_list(m, false, None))
        .collect();
    items.sort_by_key(|item| rank_map.get(&item.id).copied().unwrap_or(usize::MAX));

    let total = items.len();
    Ok(Json(json!({
        "Items": api::items::serialize_item_list(&items, None),
        "TotalRecordCount": total,
        "StartIndex": 0,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MoonfinSeasonalQuery {
    #[serde(default)]
    pub country: Option<String>,
    #[serde(default, alias = "allyear")]
    pub all_year: Option<bool>,
}

struct SeasonalSpec {
    holiday: &'static str,
    tmdb_keywords: &'static str,
    title_terms: &'static [&'static str],
}

fn active_seasonal_spec(today: chrono::NaiveDate, all_year: bool) -> Option<SeasonalSpec> {
    use chrono::Datelike;
    let (m, d) = (today.month(), today.day());
    let spec = match (m, d) {
        (12, 1..=26) => Some(SeasonalSpec {
            holiday: "christmas",
            tmdb_keywords: "207317",
            title_terms: &["christmas", "santa", "elf", "grinch", "scrooge", "home alone"],
        }),
        (12, 27..=31) | (1, 1..=3) => Some(SeasonalSpec {
            holiday: "new_year",
            tmdb_keywords: "613",
            title_terms: &["new year"],
        }),
        (2, 7..=15) => Some(SeasonalSpec {
            holiday: "valentines",
            tmdb_keywords: "160488",
            title_terms: &["valentine"],
        }),
        (3, 20..=31) | (4, 1..=15) => Some(SeasonalSpec {
            holiday: "easter",
            tmdb_keywords: "207268",
            title_terms: &["easter"],
        }),
        (6, 28..=30) | (7, 1..=5) => Some(SeasonalSpec {
            holiday: "independence_day",
            tmdb_keywords: "10085",
            title_terms: &["independence day", "fourth of july"],
        }),
        (10, 1..=31) | (11, 1..=2) => Some(SeasonalSpec {
            holiday: "halloween",
            tmdb_keywords: "3335",
            title_terms: &["halloween", "trick 'r treat", "hocus pocus", "nightmare before"],
        }),
        (11, 15..=30) => Some(SeasonalSpec {
            holiday: "thanksgiving",
            tmdb_keywords: "4543",
            title_terms: &["thanksgiving"],
        }),
        _ => None,
    };

    if spec.is_some() || !all_year {
        return spec;
    }

    Some(match m {
        12 | 1 | 2 => SeasonalSpec {
            holiday: "winter",
            tmdb_keywords: "6054|207317",
            title_terms: &["winter", "snow"],
        },
        3 | 4 | 5 => SeasonalSpec {
            holiday: "spring",
            tmdb_keywords: "18035",
            title_terms: &["spring"],
        },
        6 | 7 | 8 => SeasonalSpec {
            holiday: "summer",
            tmdb_keywords: "13088",
            title_terms: &["summer"],
        },
        _ => SeasonalSpec {
            holiday: "autumn",
            tmdb_keywords: "10683",
            title_terms: &["autumn", "fall"],
        },
    })
}

async fn fetch_tmdb_seasonal_movie_ids(state: &AppState, spec: &SeasonalSpec) -> Vec<i64> {
    if let Some(cached) = TMDB_SEASONAL_CACHE.get(&spec.holiday) {
        return cached;
    }

    let Ok(config) = db::Settings::get_config(&state.ctx.db).await else {
        return Vec::new();
    };
    let Some(client) = common::tmdb_client_from_config(&config, &state.ctx.config.tmdb_base_url)
    else {
        return Vec::new();
    };

    let mut ids: Vec<i64> = Vec::with_capacity(60);
    let mut seen: HashSet<i64> = HashSet::with_capacity(60);
    for page in 1..=3u32 {
        let ep = sdks::tmdb::DiscoverMovieEndpoint {
            query: sdks::tmdb::DiscoverQuery {
                with_keywords: Some(spec.tmdb_keywords.to_string()),
                sort_by: Some("popularity.desc".to_string()),
                vote_count_gte: Some(100),
                include_adult: Some(false),
                page: Some(page),
                ..Default::default()
            },
        };
        match client.execute(ep).await {
            Ok(resp) => {
                if resp.results.is_empty() {
                    break;
                }
                for m in resp.results {
                    if seen.insert(m.id) {
                        ids.push(m.id);
                    }
                }
            }
            Err(e) => {
                if page == 1 {
                    warn!(holiday = spec.holiday, error = %e, "TMDB seasonal discover fetch failed");
                }
                break;
            }
        }
    }

    if !ids.is_empty() {
        TMDB_SEASONAL_CACHE.insert(spec.holiday, ids.clone());
    }
    ids
}

/// Moonbase-compatible Seasonal Home row (`GET /Moonfin/Seasonal/Row`).
/// Matches TMDB holiday keyword discover results (12h RAM cache) against playable
/// movies in Remux's library, with a lightweight local title/tag backfill.
#[get("/moonfin/seasonal/row")]
pub async fn moonfin_seasonal_row(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<MoonfinSeasonalQuery>,
) -> Result<impl IntoResponse> {
    let country = q
        .country
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("US")
        .to_ascii_uppercase();
    let all_year = q.all_year.unwrap_or(false);
    let today = chrono::Utc::now().date_naive();

    let Some(spec) = active_seasonal_spec(today, all_year) else {
        return Ok(Json(json!({
            "holiday": null,
            "country": country,
            "items": [],
            "suggestions": [],
        })));
    };

    const LIMIT: usize = 24;
    let mut ordered_ids: Vec<Uuid> = Vec::with_capacity(LIMIT);
    let mut seen_ids: HashSet<Uuid> = HashSet::with_capacity(LIMIT);

    // 1. TMDB Discover holiday keywords intersected with Remux library.
    let tmdb_ids = fetch_tmdb_seasonal_movie_ids(&state, &spec).await;
    if !tmdb_ids.is_empty() {
        let matched = db::Media::find_ids_by_tmdb_ids(
            &state.ctx.db,
            &db::MediaKind::Movie,
            &tmdb_ids,
            &Uuid::nil(),
            &session.user,
        )
        .await?;

        let tmdb_to_media: HashMap<i64, Uuid> = matched.into_iter().collect();
        for tid in tmdb_ids {
            if ordered_ids.len() >= LIMIT {
                break;
            }
            if let Some(&mid) = tmdb_to_media.get(&tid) {
                if seen_ids.insert(mid) {
                    ordered_ids.push(mid);
                }
            }
        }
    }

    // 2. Local title fallback if the trending catalogs hold few holiday titles.
    if ordered_ids.len() < LIMIT && !spec.title_terms.is_empty() {
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT id FROM media WHERE kind = 'movie' AND (",
        );
        for (idx, term) in spec.title_terms.iter().enumerate() {
            if idx > 0 {
                qb.push(" OR ");
            }
            qb.push("LOWER(title) LIKE ");
            qb.push_bind(format!("%{term}%"));
        }
        qb.push(") ORDER BY COALESCE(popularity, 0) DESC LIMIT ");
        qb.push_bind(LIMIT as i64);

        if let Ok(local_ids) = qb.build_query_scalar::<Uuid>().fetch_all(&state.ctx.db).await {
            for mid in local_ids {
                if ordered_ids.len() >= LIMIT {
                    break;
                }
                if seen_ids.insert(mid) {
                    ordered_ids.push(mid);
                }
            }
        }
    }

    if ordered_ids.is_empty() {
        return Ok(Json(json!({
            "holiday": spec.holiday,
            "country": country,
            "items": [],
            "suggestions": [],
        })));
    }

    let filter = db::MediaFilter {
        id: Some(ordered_ids.clone()),
        user_id: Some(session.user.id),
        include_user_state: true,
        include_relations: true,
        include_people: Some(false),
        include_tags: Some(false),
        ..Default::default()
    };
    let result = db::Media::get_by_filter(&state.ctx.db, &filter).await?;

    let rank_map: HashMap<Uuid, usize> = ordered_ids
        .iter()
        .enumerate()
        .map(|(idx, &mid)| (mid, idx))
        .collect();

    let mut items: Vec<api::BaseItemDto> = result
        .records
        .into_iter()
        .map(|m| api::db_media_to_item_for_list(m, false, None))
        .collect();
    items.sort_by_key(|item| rank_map.get(&item.id).copied().unwrap_or(usize::MAX));

    Ok(Json(json!({
        "holiday": spec.holiday,
        "country": country,
        "items": api::items::serialize_item_list(&items, None),
        "suggestions": [],
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integration_test::{auth_header_with_token, authenticated_server};

    #[tokio::test]
    async fn moonfin_ping_settings_and_collection_order_roundtrip() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Unauthenticated ping is rejected.
        server
            .get("/moonfin/ping")
            .expect_failure()
            .await
            .assert_status(StatusCode::UNAUTHORIZED);

        // Authenticated ping advertises settingsSyncEnabled = true.
        let ping: Value = server
            .get("/moonfin/ping")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(ping["installed"], json!(true));
        assert_eq!(ping["settingsSyncEnabled"], json!(true));
        assert_eq!(ping["recommendationsSupported"], json!(true));
        assert_eq!(ping["seerrEnabled"], json!(false));

        // No settings initially -> 404.
        server
            .get("/moonfin/settings")
            .add_header("Authorization", &auth)
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        // Save global settings envelope.
        let save_resp: Value = server
            .post("/moonfin/settings")
            .add_header("Authorization", &auth)
            .json(&json!({
                "settings": {
                    "global": { "showClock": true, "navbarPosition": "top" }
                },
                "clientId": "moonfin-ios"
            }))
            .await
            .json();
        assert_eq!(save_resp["success"], json!(true));
        assert_eq!(save_resp["created"], json!(true));

        // Save TV profile override.
        server
            .post("/moonfin/settings/profile/tv")
            .add_header("Authorization", &auth)
            .json(&json!({
                "profile": { "navbarPosition": "left" },
                "clientId": "moonfin-tvos"
            }))
            .await
            .assert_status(StatusCode::OK);

        // Resolved TV profile inherits global + overrides navbarPosition.
        let resolved: Value = server
            .get("/moonfin/settings/resolved/tv")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(resolved["showClock"], json!(true));
        assert_eq!(resolved["navbarPosition"], json!("left"));

        // Delete TV profile -> falls back to global.
        server
            .delete("/moonfin/settings/profile/tv")
            .add_header("Authorization", &auth)
            .await
            .assert_status(StatusCode::OK);
        let resolved_after: Value = server
            .get("/moonfin/settings/resolved/tv")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(resolved_after["navbarPosition"], json!("top"));

        // Collection order defaults to [] and persists round-trip.
        let cid = "af8ca704a02840fc8e87a588c2cdc444";
        let empty_order: Vec<String> = server
            .get(&format!("/moonfin/collections/{cid}/order"))
            .add_header("Authorization", &auth)
            .await
            .json();
        assert!(empty_order.is_empty());

        server
            .post(&format!("/moonfin/collections/{cid}/order"))
            .add_header("Authorization", &auth)
            .json(&json!(["item-2", "item-1"]))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        let saved_order: Vec<String> = server
            .get(&format!("/moonfin/collections/{cid}/order"))
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(saved_order, vec!["item-2".to_string(), "item-1".to_string()]);

        // Clearing order via empty array removes it.
        server
            .post(&format!("/moonfin/collections/{cid}/order"))
            .add_header("Authorization", &auth)
            .json(&json!([]))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        let cleared_order: Vec<String> = server
            .get(&format!("/moonfin/collections/{cid}/order"))
            .add_header("Authorization", &auth)
            .await
            .json();
        assert!(cleared_order.is_empty());

        // Delete settings -> 404 again.
        server
            .delete("/moonfin/settings")
            .add_header("Authorization", &auth)
            .await
            .assert_status(StatusCode::OK);
        server
            .get("/moonfin/settings")
            .add_header("Authorization", &auth)
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn moonfin_items_similar_uses_cached_tmdb_order_and_handles_missing() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Missing item returns empty Items cleanly (200).
        let missing_id = Uuid::new_v4();
        let empty_resp: Value = server
            .get(&format!("/moonfin/items/{missing_id}/similar?limit=10"))
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(empty_resp["Items"], json!([]));
        assert_eq!(empty_resp["TotalRecordCount"], json!(0));

        // Insert 3 movies with TMDB IDs into the test DB.
        let src_id = Uuid::new_v4();
        let rec1_id = Uuid::new_v4();
        let rec2_id = Uuid::new_v4();
        let now = chrono::Utc::now().naive_utc();
        for (id, title, tmdb_id) in [
            (src_id, "Source Movie", 900_001_i64),
            (rec1_id, "Second Ranked Rec", 900_002_i64),
            (rec2_id, "First Ranked Rec", 900_003_i64),
        ] {
            let mut m = db::Media {
                id,
                title: title.to_string(),
                kind: db::MediaKind::Movie,
                external_ids: db::ExternalIds {
                    tmdb: Some(tmdb_id),
                    ..Default::default()
                },
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            m.save(&guard.0.db).await.unwrap();
        }

        // Prime TMDB recommendations cache with rec2 ranked BEFORE rec1, plus a missing TMDB ID.
        TMDB_RECOMMENDATIONS_CACHE.insert(("movie", 900_001), vec![999_999, 900_003, 900_002]);

        let resp: Value = server
            .get(&format!("/moonfin/items/{src_id}/similar?limit=10"))
            .add_header("Authorization", &auth)
            .await
            .json();
        let items = resp["Items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["Name"], json!("First Ranked Rec"));
        assert_eq!(items[1]["Name"], json!("Second Ranked Rec"));
        assert_eq!(resp["TotalRecordCount"], json!(2));

        TMDB_RECOMMENDATIONS_CACHE.invalidate(&("movie", 900_001));
    }

    #[test]
    fn active_seasonal_spec_matches_holidays_and_all_year() {
        let d = |m, day| chrono::NaiveDate::from_ymd_opt(2026, m, day).unwrap();
        assert_eq!(active_seasonal_spec(d(12, 13), false).unwrap().holiday, "christmas");
        assert_eq!(active_seasonal_spec(d(12, 31), false).unwrap().holiday, "new_year");
        assert_eq!(active_seasonal_spec(d(10, 31), false).unwrap().holiday, "halloween");
        assert_eq!(active_seasonal_spec(d(11, 25), false).unwrap().holiday, "thanksgiving");
        assert_eq!(active_seasonal_spec(d(2, 14), false).unwrap().holiday, "valentines");
        assert!(active_seasonal_spec(d(8, 10), false).is_none());
        assert_eq!(active_seasonal_spec(d(8, 10), true).unwrap().holiday, "summer");
    }

    #[tokio::test]
    async fn moonfin_seasonal_row_returns_cached_tmdb_items_in_order() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let now = chrono::Utc::now().naive_utc();

        let Some(spec) = active_seasonal_spec(chrono::Utc::now().date_naive(), true) else {
            return;
        };

        let m1 = Uuid::new_v4();
        let m2 = Uuid::new_v4();
        for (id, title, tmdb) in [(m1, "Holiday First", 910_001), (m2, "Holiday Second", 910_002)] {
            let mut m = db::Media {
                id,
                title: title.to_string(),
                kind: db::MediaKind::Movie,
                external_ids: db::ExternalIds {
                    tmdb: Some(tmdb),
                    ..Default::default()
                },
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            m.save(&guard.0.db).await.unwrap();
        }

        TMDB_SEASONAL_CACHE.insert(spec.holiday, vec![910_002, 910_001]);
        let resp: Value = server
            .get("/moonfin/seasonal/row?country=US&allYear=true")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(resp["holiday"], json!(spec.holiday));
        assert_eq!(resp["country"], json!("US"));
        let items = resp["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["Name"], json!("Holiday Second"));
        assert_eq!(items[1]["Name"], json!("Holiday First"));

        TMDB_SEASONAL_CACHE.invalidate(&spec.holiday);
    }
}

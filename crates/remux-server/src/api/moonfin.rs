use std::{convert::Infallible, sync::LazyLock, time::Duration};

use axum::{
    Json,
    extract::{Path, State},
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
use uuid::Uuid;

use crate::{AppState, db::auth};

static SETTINGS_EVENTS: LazyLock<broadcast::Sender<Uuid>> = LazyLock::new(|| {
    let (tx, _) = broadcast::channel(64);
    tx
});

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

/// Moonfin companion plugin ping endpoint: advertises settings sync support while
/// keeping unimplemented optional features (Seerr, games, watchparty, etc.) disabled.
#[get("/moonfin/ping")]
pub async fn moonfin_ping(_session: auth::AuthSession) -> Result<impl IntoResponse> {
    Ok(Json(MoonfinPingResponse {
        installed: true,
        version: "1.0.0.0",
        settings_sync_enabled: true,
        server_name: "Jellyfin",
        seerr_enabled: false,
        seerr_url: None,
        mdblist_available: false,
        tmdb_available: false,
        tmdb_thumbs_supported: false,
        tmdb_person_links_supported: false,
        tmdb_reviews_supported: false,
        tmdb_details_supported: false,
        discover_charts_supported: false,
        messages_supported: false,
        pin_supported: false,
        smart_search_enabled: false,
        incomplete_recordings_supported: false,
        recording_owners_supported: false,
        extended_complete_showings_supported: false,
        recommendations_supported: false,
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
        Ok(uid) if uid == user_id => Some(Ok(Event::default().data(r#"{"type":"settings_updated"}"#))),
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
}

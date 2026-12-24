use std::{sync::LazyLock, time::Duration};

use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
    response::IntoResponse,
};
use axum_anyhow::ApiResult as Result;
use http::{StatusCode, header};
use remux_macros::get;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{AppState, db, db::auth};

static TMDB_HTTP: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .user_agent("Moonfin/1.0")
        .build()
        .expect("build tmdb http client")
});

static EPISODE_RATING_CACHE: LazyLock<moka::sync::Cache<String, TmdbEpisodeRatingResponse>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(4096)
            .build()
    });

static SEASON_RATINGS_CACHE: LazyLock<moka::sync::Cache<String, TmdbSeasonRatingsResponse>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(1024)
            .build()
    });

static NEXT_EPISODE_CACHE: LazyLock<moka::sync::Cache<String, TmdbNextEpisodeResponse>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(6 * 60 * 60))
            .max_capacity(1024)
            .build()
    });

static PERSON_LINKS_CACHE: LazyLock<moka::sync::Cache<String, TmdbPersonLinksResponse>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(2048)
            .build()
    });

static REVIEWS_CACHE: LazyLock<moka::sync::Cache<String, TmdbReviewsResponse>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(1024)
            .build()
    });

static STUDIO_COMPANIES_CACHE: LazyLock<moka::sync::Cache<String, Vec<StudioCompanyInfo>>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(2048)
            .build()
    });

/// Maps company/network ID (negative for TV networks) -> (name, TMDB logo_path).
static STUDIO_META_CACHE: LazyLock<moka::sync::Cache<i64, (String, String)>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(7 * 24 * 60 * 60))
            .max_capacity(4096)
            .build()
    });

/// Cached studio/network PNG bytes keyed by company/network ID.
static STUDIO_IMAGE_CACHE: LazyLock<moka::sync::Cache<i64, Bytes>> = LazyLock::new(|| {
    moka::sync::Cache::builder()
        .time_to_live(Duration::from_secs(24 * 60 * 60))
        .max_capacity(512)
        .build()
});

static THUMB_PATH_CACHE: LazyLock<moka::sync::Cache<String, String>> = LazyLock::new(|| {
    moka::sync::Cache::builder()
        .time_to_live(Duration::from_secs(24 * 60 * 60))
        .max_capacity(2048)
        .build()
});

static TITLE_DETAILS_CACHE: LazyLock<moka::sync::Cache<String, TmdbTitleDetails>> =
    LazyLock::new(|| {
        moka::sync::Cache::builder()
            .time_to_live(Duration::from_secs(24 * 60 * 60))
            .max_capacity(1024)
            .build()
    });

// ===== Response & Query Models =====

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbEpisodeRatingResponse {
    pub success: bool,
    pub error: Option<String>,
    pub vote_average: Option<f32>,
    pub vote_count: Option<i64>,
    pub name: Option<String>,
    pub air_date: Option<String>,
    pub season_number: Option<i32>,
    pub episode_number: Option<i32>,
    pub still_path: Option<String>,
}

impl TmdbEpisodeRatingResponse {
    fn err(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(msg.into()),
            vote_average: None,
            vote_count: None,
            name: None,
            air_date: None,
            season_number: None,
            episode_number: None,
            still_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbSeasonRatingsResponse {
    pub success: bool,
    pub error: Option<String>,
    pub season_name: Option<String>,
    pub episodes: Vec<TmdbEpisodeRatingResponse>,
}

impl TmdbSeasonRatingsResponse {
    fn err(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(msg.into()),
            season_name: None,
            episodes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbNextEpisodeResponse {
    pub success: bool,
    pub error: Option<String>,
    pub air_date: Option<String>,
    pub season_number: Option<i32>,
    pub episode_number: Option<i32>,
    pub name: Option<String>,
}

impl TmdbNextEpisodeResponse {
    fn err(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(msg.into()),
            air_date: None,
            season_number: None,
            episode_number: None,
            name: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbPersonLinksResponse {
    pub success: bool,
    pub error: Option<String>,
    pub imdb_id: Option<String>,
    pub homepage: Option<String>,
    pub instagram: Option<String>,
    pub twitter: Option<String>,
    pub facebook: Option<String>,
    pub tiktok: Option<String>,
    pub youtube: Option<String>,
}

impl TmdbPersonLinksResponse {
    fn err(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(msg.into()),
            imdb_id: None,
            homepage: None,
            instagram: None,
            twitter: None,
            facebook: None,
            tiktok: None,
            youtube: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbReview {
    pub id: String,
    pub author: String,
    pub rating: Option<f64>,
    pub content: String,
    pub created_at: Option<String>,
    pub avatar_url: Option<String>,
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbReviewsResponse {
    pub success: bool,
    pub error: Option<String>,
    pub total_results: i64,
    pub reviews: Vec<TmdbReview>,
}

impl TmdbReviewsResponse {
    fn err(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error: Some(msg.into()),
            total_results: 0,
            reviews: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StudioCompanyInfo {
    pub id: i64,
    pub name: String,
    pub has_logo: bool,
    pub logo_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StudioCompaniesResponse {
    pub success: bool,
    pub error: Option<String>,
    pub companies: Vec<StudioCompanyInfo>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TmdbTitleDetails {
    pub overview: Option<String>,
    pub rating: Option<f64>,
    pub genres: Vec<String>,
    pub run_time_ticks: Option<i64>,
    pub backdrop_path: Option<String>,
    pub logo_path: Option<String>,
    pub trailer_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EpisodeRatingQuery {
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<String>,
    #[serde(alias = "Season")]
    season: Option<i32>,
    #[serde(alias = "Episode")]
    episode: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct SeasonRatingsQuery {
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<String>,
    #[serde(alias = "Season")]
    season: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct TmdbIdQuery {
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ReviewsQuery {
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<String>,
    #[serde(rename = "type", alias = "Type")]
    media_type: Option<String>,
    #[serde(alias = "Language")]
    language: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ProductionCompaniesQuery {
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<String>,
    #[serde(rename = "type", alias = "Type")]
    media_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ThumbOrDetailsQuery {
    #[serde(rename = "type", alias = "Type")]
    media_type: Option<String>,
    #[serde(alias = "tmdbId", alias = "TmdbId")]
    tmdb_id: Option<i64>,
    #[serde(alias = "imdbId", alias = "ImdbId")]
    imdb_id: Option<String>,
    #[serde(alias = "Scheme")]
    scheme: Option<String>,
}

// ===== Helpers =====

pub(crate) async fn tmdb_api_key(state: &AppState) -> Option<String> {
    let config = db::Settings::get_config(&state.ctx.db).await.ok()?;
    let key = config.get_tmdb_key().trim();
    if key.is_empty() {
        None
    } else {
        Some(key.to_string())
    }
}

fn parse_tmdb_id(raw: Option<&str>) -> Option<i64> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    let id = trimmed.parse::<i64>().ok()?;
    if id > 0 { Some(id) } else { None }
}

fn normalize_media_type(raw: Option<&str>) -> &'static str {
    if raw
        .map(str::trim)
        .is_some_and(|t| t.eq_ignore_ascii_case("tv") || t.eq_ignore_ascii_case("series"))
    {
        "tv"
    } else {
        "movie"
    }
}

fn normalize_language(raw: Option<&str>) -> String {
    let Some(lang) = raw.map(str::trim) else {
        return "en-US".to_string();
    };
    let valid = match lang.split_once('-') {
        Some((a, b)) => {
            a.len() == 2
                && a.bytes().all(|c| c.is_ascii_lowercase())
                && b.len() == 2
                && b.bytes().all(|c| c.is_ascii_uppercase())
        }
        None => lang.len() == 2 && lang.bytes().all(|c| c.is_ascii_lowercase()),
    };
    if valid {
        lang.to_string()
    } else {
        "en-US".to_string()
    }
}

async fn tmdb_get_json(
    state: &AppState,
    path_and_query: &str,
    api_key: &str,
) -> std::result::Result<Value, (Option<u16>, String)> {
    let base = state.ctx.config.tmdb_base_url.trim_end_matches('/');
    let mut url = format!("{base}/{path}", path = path_and_query.trim_start_matches('/'));
    let mut req = if api_key.starts_with("eyJ") {
        TMDB_HTTP.get(&url).bearer_auth(api_key)
    } else {
        let sep = if url.contains('?') { '&' } else { '?' };
        url.push(sep);
        url.push_str("api_key=");
        url.push_str(api_key);
        TMDB_HTTP.get(&url)
    };
    req = req.header(header::ACCEPT, "application/json");

    let resp = req
        .send()
        .await
        .map_err(|e| (None, format!("Failed to fetch from TMDB: {e}")))?;
    let status = resp.status().as_u16();
    if status == 429 {
        return Err((Some(429), "TMDB rate limit reached. Try again later.".to_string()));
    }
    if !resp.status().is_success() {
        return Err((Some(status), format!("TMDB returned status {status}")));
    }
    resp.json::<Value>()
        .await
        .map_err(|e| (Some(status), format!("Failed to parse TMDB response: {e}")))
}

fn json_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn valid_handle(raw: Option<String>) -> Option<String> {
    let s = raw?;
    let body = s.strip_prefix('@').unwrap_or(&s);
    if !body.is_empty()
        && body.len() <= 100
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        Some(s)
    } else {
        None
    }
}

fn valid_imdb_person(raw: Option<String>) -> Option<String> {
    let s = raw?;
    let digits = s.strip_prefix("nm")?;
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        Some(s)
    } else {
        None
    }
}

fn valid_http_url(raw: Option<String>) -> Option<String> {
    let s = raw?;
    if s.starts_with("https://") || s.starts_with("http://") {
        Some(s)
    } else {
        None
    }
}

fn parse_episode_obj(v: &Value) -> TmdbEpisodeRatingResponse {
    TmdbEpisodeRatingResponse {
        success: true,
        error: None,
        vote_average: v.get("vote_average").and_then(|x| x.as_f64()).map(|f| f as f32),
        vote_count: v.get("vote_count").and_then(|x| x.as_i64()),
        name: json_str(v, "name"),
        air_date: json_str(v, "air_date"),
        season_number: v
            .get("season_number")
            .and_then(|x| x.as_i64())
            .map(|n| n as i32),
        episode_number: v
            .get("episode_number")
            .and_then(|x| x.as_i64())
            .map(|n| n as i32),
        still_path: json_str(v, "still_path"),
    }
}

fn clean_review_content(raw: &str) -> String {
    let s = raw
        .replace("\r\n", "\n")
        .replace("<br/>", "\n")
        .replace("<br />", "\n")
        .replace("<br>", "\n")
        .replace("<BR>", "\n")
        .replace("</p>", "\n\n")
        .replace("<p>", "");
    // Strip remaining simple HTML tags conservatively.
    let mut out = String::with_capacity(s.len());
    let mut in_tag = false;
    for ch in s.chars() {
        match ch {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out.trim().to_string()
}

fn parse_avatar_url(raw: Option<String>) -> Option<String> {
    let path = raw?;
    if let Some(stripped) = path.strip_prefix("/http://") {
        return Some(format!("http://{stripped}"));
    }
    if let Some(stripped) = path.strip_prefix("/https://") {
        return Some(format!("https://{stripped}"));
    }
    if path.starts_with("http://") || path.starts_with("https://") {
        return Some(path);
    }
    if path.starts_with('/') {
        return Some(format!("https://image.tmdb.org/t/p/w185{path}"));
    }
    None
}

async fn resolve_tmdb_id_from_imdb(
    state: &AppState,
    media_type: &str,
    imdb_id: &str,
    api_key: &str,
) -> Option<i64> {
    let trimmed = imdb_id.trim();
    if !trimmed.starts_with("tt") || !trimmed[2..].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let data = tmdb_get_json(
        state,
        &format!("find/{trimmed}?external_source=imdb_id"),
        api_key,
    )
    .await
    .ok()?;
    let key = if media_type == "tv" {
        "tv_results"
    } else {
        "movie_results"
    };
    data.get(key)?
        .as_array()?
        .first()?
        .get("id")?
        .as_i64()
}

// ===== Endpoints =====

#[get("/moonfin/tmdb/episoderating")]
pub async fn get_tmdb_episode_rating(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<EpisodeRatingQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };
    let season = q.season.unwrap_or(0);
    let episode = q.episode.unwrap_or(0);
    if season < 0 || episode < 0 {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Invalid season or episode" })),
        )
            .into_response());
    }

    let cache_key = format!("{tmdb_id}:{season}:{episode}");
    if let Some(cached) = EPISODE_RATING_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(TmdbEpisodeRatingResponse::err("No TMDB API key configured.")),
        )
            .into_response());
    };

    match tmdb_get_json(
        &state,
        &format!("tv/{tmdb_id}/season/{season}/episode/{episode}"),
        &api_key,
    )
    .await
    {
        Ok(data) => {
            let result = parse_episode_obj(&data);
            EPISODE_RATING_CACHE.insert(cache_key, result.clone());
            Ok((StatusCode::OK, Json(result)).into_response())
        }
        Err((_, msg)) => Ok((StatusCode::OK, Json(TmdbEpisodeRatingResponse::err(msg))).into_response()),
    }
}

#[get("/moonfin/tmdb/seasonratings")]
pub async fn get_tmdb_season_ratings(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<SeasonRatingsQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };
    let season = q.season.unwrap_or(0);
    if season < 0 {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Invalid season" })),
        )
            .into_response());
    }

    let cache_key = format!("{tmdb_id}:{season}");
    if let Some(cached) = SEASON_RATINGS_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(TmdbSeasonRatingsResponse::err("No TMDB API key configured.")),
        )
            .into_response());
    };

    match tmdb_get_json(&state, &format!("tv/{tmdb_id}/season/{season}"), &api_key).await {
        Ok(data) => {
            let mut episodes = Vec::new();
            if let Some(arr) = data.get("episodes").and_then(|e| e.as_array()) {
                for ep in arr {
                    let parsed = parse_episode_obj(ep);
                    if let Some(ep_num) = parsed.episode_number {
                        EPISODE_RATING_CACHE
                            .insert(format!("{tmdb_id}:{season}:{ep_num}"), parsed.clone());
                    }
                    episodes.push(parsed);
                }
            }
            let result = TmdbSeasonRatingsResponse {
                success: true,
                error: None,
                season_name: json_str(&data, "name"),
                episodes,
            };
            SEASON_RATINGS_CACHE.insert(cache_key, result.clone());
            Ok((StatusCode::OK, Json(result)).into_response())
        }
        Err((_, msg)) => Ok((StatusCode::OK, Json(TmdbSeasonRatingsResponse::err(msg))).into_response()),
    }
}

#[get("/moonfin/tmdb/nextepisode")]
pub async fn get_tmdb_next_episode(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<TmdbIdQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };

    let cache_key = tmdb_id.to_string();
    if let Some(cached) = NEXT_EPISODE_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(TmdbNextEpisodeResponse::err("No TMDB API key configured.")),
        )
            .into_response());
    };

    match tmdb_get_json(&state, &format!("tv/{tmdb_id}"), &api_key).await {
        Ok(data) => {
            let next_ep = data.get("next_episode_to_air").filter(|v| v.is_object());
            let result = match next_ep {
                Some(ep) => TmdbNextEpisodeResponse {
                    success: true,
                    error: None,
                    air_date: json_str(ep, "air_date"),
                    season_number: ep
                        .get("season_number")
                        .and_then(|x| x.as_i64())
                        .map(|n| n as i32),
                    episode_number: ep
                        .get("episode_number")
                        .and_then(|x| x.as_i64())
                        .map(|n| n as i32),
                    name: json_str(ep, "name"),
                },
                None => TmdbNextEpisodeResponse {
                    success: false,
                    error: None,
                    air_date: None,
                    season_number: None,
                    episode_number: None,
                    name: None,
                },
            };
            NEXT_EPISODE_CACHE.insert(cache_key, result.clone());
            Ok((StatusCode::OK, Json(result)).into_response())
        }
        Err((_, msg)) => Ok((StatusCode::OK, Json(TmdbNextEpisodeResponse::err(msg))).into_response()),
    }
}

#[get("/moonfin/tmdb/personlinks")]
pub async fn get_tmdb_person_links(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<TmdbIdQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };

    let cache_key = tmdb_id.to_string();
    if let Some(cached) = PERSON_LINKS_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(TmdbPersonLinksResponse::err("No TMDB API key configured.")),
        )
            .into_response());
    };

    match tmdb_get_json(
        &state,
        &format!("person/{tmdb_id}?append_to_response=external_ids"),
        &api_key,
    )
    .await
    {
        Ok(data) => {
            let ids = data.get("external_ids").unwrap_or(&Value::Null);
            let result = TmdbPersonLinksResponse {
                success: true,
                error: None,
                imdb_id: valid_imdb_person(json_str(&data, "imdb_id").or_else(|| json_str(ids, "imdb_id"))),
                homepage: valid_http_url(json_str(&data, "homepage")),
                instagram: valid_handle(json_str(ids, "instagram_id")),
                twitter: valid_handle(json_str(ids, "twitter_id")),
                facebook: valid_handle(json_str(ids, "facebook_id")),
                tiktok: valid_handle(json_str(ids, "tiktok_id")),
                youtube: valid_handle(json_str(ids, "youtube_id")),
            };
            PERSON_LINKS_CACHE.insert(cache_key, result.clone());
            Ok((StatusCode::OK, Json(result)).into_response())
        }
        Err((_, msg)) => Ok((StatusCode::OK, Json(TmdbPersonLinksResponse::err(msg))).into_response()),
    }
}

async fn fetch_reviews_page(
    state: &AppState,
    media_type: &str,
    tmdb_id: i64,
    lang: &str,
    api_key: &str,
) -> TmdbReviewsResponse {
    match tmdb_get_json(
        state,
        &format!("{media_type}/{tmdb_id}/reviews?language={lang}"),
        api_key,
    )
    .await
    {
        Ok(data) => {
            let total_results = data
                .get("total_results")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let mut reviews = Vec::new();
            if let Some(arr) = data.get("results").and_then(|v| v.as_array()) {
                for r in arr {
                    let Some(id) = json_str(r, "id") else {
                        continue;
                    };
                    let content = json_str(r, "content")
                        .map(|c| clean_review_content(&c))
                        .unwrap_or_default();
                    if content.is_empty() {
                        continue;
                    }
                    let details = r.get("author_details").unwrap_or(&Value::Null);
                    let author = json_str(r, "author")
                        .or_else(|| json_str(details, "name"))
                        .or_else(|| json_str(details, "username"))
                        .unwrap_or_else(|| "TMDB User".to_string());
                    reviews.push(TmdbReview {
                        id,
                        author,
                        rating: details.get("rating").and_then(|x| x.as_f64()),
                        content,
                        created_at: json_str(r, "created_at"),
                        avatar_url: parse_avatar_url(json_str(details, "avatar_path")),
                        url: valid_http_url(json_str(r, "url")),
                    });
                }
            }
            TmdbReviewsResponse {
                success: true,
                error: None,
                total_results,
                reviews,
            }
        }
        Err((_, msg)) => TmdbReviewsResponse::err(msg),
    }
}

#[get("/moonfin/tmdb/reviews")]
pub async fn get_tmdb_reviews(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<ReviewsQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };
    let media_type = normalize_media_type(q.media_type.as_deref());
    let lang = normalize_language(q.language.as_deref());
    let cache_key = format!("{media_type}:{tmdb_id}:{lang}");
    if let Some(cached) = REVIEWS_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(TmdbReviewsResponse::err("No TMDB API key configured.")),
        )
            .into_response());
    };

    let mut result = fetch_reviews_page(&state, media_type, tmdb_id, &lang, &api_key).await;
    if result.success && result.total_results == 0 && !lang.starts_with("en") {
        result = fetch_reviews_page(&state, media_type, tmdb_id, "en-US", &api_key).await;
    }
    if result.success {
        REVIEWS_CACHE.insert(cache_key, result.clone());
    }
    Ok((StatusCode::OK, Json(result)).into_response())
}

#[get("/moonfin/tmdb/productioncompanies")]
pub async fn get_tmdb_production_companies(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<ProductionCompaniesQuery>,
) -> Result<impl IntoResponse> {
    let Some(tmdb_id) = parse_tmdb_id(q.tmdb_id.as_deref()) else {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({ "Error": "Missing or invalid required parameter: tmdbId" })),
        )
            .into_response());
    };
    let media_type = normalize_media_type(q.media_type.as_deref());
    let cache_key = format!("{media_type}:{tmdb_id}");
    if let Some(companies) = STUDIO_COMPANIES_CACHE.get(&cache_key) {
        return Ok((
            StatusCode::OK,
            Json(StudioCompaniesResponse {
                success: true,
                error: None,
                companies,
            }),
        )
            .into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok((
            StatusCode::OK,
            Json(StudioCompaniesResponse {
                success: false,
                error: Some("No TMDB API key configured.".to_string()),
                companies: Vec::new(),
            }),
        )
            .into_response());
    };

    match tmdb_get_json(&state, &format!("{media_type}/{tmdb_id}"), &api_key).await {
        Ok(data) => {
            let mut companies = Vec::new();
            let mut push_list = |arr_opt: Option<&Vec<Value>>, negate_id: bool| {
                let Some(arr) = arr_opt else {
                    return;
                };
                for c in arr {
                    let Some(raw_id) = c.get("id").and_then(|v| v.as_i64()) else {
                        continue;
                    };
                    let Some(name) = json_str(c, "name") else {
                        continue;
                    };
                    let id = if negate_id { -raw_id } else { raw_id };
                    let logo_path = json_str(c, "logo_path");
                    let has_logo = logo_path.is_some();
                    if let Some(lp) = logo_path {
                        STUDIO_META_CACHE.insert(id, (name.clone(), lp));
                    }
                    companies.push(StudioCompanyInfo {
                        id,
                        name,
                        has_logo,
                        logo_url: has_logo.then(|| format!("/Moonfin/Tmdb/StudioImage/{id}")),
                    });
                }
            };

            if media_type == "tv" {
                push_list(data.get("networks").and_then(|v| v.as_array()), true);
            }
            push_list(
                data.get("production_companies").and_then(|v| v.as_array()),
                false,
            );

            STUDIO_COMPANIES_CACHE.insert(cache_key, companies.clone());
            Ok((
                StatusCode::OK,
                Json(StudioCompaniesResponse {
                    success: true,
                    error: None,
                    companies,
                }),
            )
                .into_response())
        }
        Err((_, msg)) => Ok((
            StatusCode::OK,
            Json(StudioCompaniesResponse {
                success: false,
                error: Some(msg),
                companies: Vec::new(),
            }),
        )
            .into_response()),
    }
}

#[get("/moonfin/tmdb/studiologos")]
pub async fn get_tmdb_studio_logos(_session: auth::AuthSession) -> Result<impl IntoResponse> {
    let companies: Vec<StudioCompanyInfo> = STUDIO_META_CACHE
        .iter()
        .map(|(id, (name, _))| StudioCompanyInfo {
            id: *id,
            name,
            has_logo: true,
            logo_url: Some(format!("/Moonfin/Tmdb/StudioImage/{}", *id)),
        })
        .collect();
    Ok((
        StatusCode::OK,
        Json(StudioCompaniesResponse {
            success: true,
            error: None,
            companies,
        }),
    ))
}

/// Publicly readable studio/network logo proxy (no `AuthSession`), matching
/// Jellyfin `/Items/{id}/Images/*` so client image loaders (`AsyncImage`,
/// `Nuke`, `<img>`) can fetch `logoUrl` without Authorization headers.
#[get("/moonfin/tmdb/studioimage/{company_id}")]
pub async fn get_tmdb_studio_image(
    State(state): State<AppState>,
    Path(company_id): Path<i64>,
) -> Result<impl IntoResponse> {
    if let Some(bytes) = STUDIO_IMAGE_CACHE.get(&company_id) {
        return Ok((
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "image/png"),
                (header::CACHE_CONTROL, "public,max-age=31536000,immutable"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            bytes,
        )
            .into_response());
    }

    let logo_path = match STUDIO_META_CACHE.get(&company_id) {
        Some((_, path)) => Some(path),
        None => {
            if let Some(api_key) = tmdb_api_key(&state).await {
                let endpoint = if company_id < 0 {
                    format!("network/{}", -company_id)
                } else {
                    format!("company/{company_id}")
                };
                tmdb_get_json(&state, &endpoint, &api_key)
                    .await
                    .ok()
                    .and_then(|d| {
                        let lp = json_str(&d, "logo_path")?;
                        let name = json_str(&d, "name").unwrap_or_default();
                        STUDIO_META_CACHE.insert(company_id, (name, lp.clone()));
                        Some(lp)
                    })
            } else {
                None
            }
        }
    };

    let Some(logo_path) = logo_path else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let img_url = format!("https://image.tmdb.org/t/p/w500{logo_path}");
    let Ok(resp) = TMDB_HTTP.get(&img_url).send().await else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    if !resp.status().is_success() {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let Ok(bytes) = resp.bytes().await else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    STUDIO_IMAGE_CACHE.insert(company_id, bytes.clone());
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::CACHE_CONTROL, "public,max-age=31536000,immutable"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response())
}

#[get("/moonfin/tmdb/thumb")]
pub async fn get_tmdb_thumb(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<ThumbOrDetailsQuery>,
) -> Result<impl IntoResponse> {
    let media_type = normalize_media_type(q.media_type.as_deref());
    let image_scheme = if q
        .scheme
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("http"))
    {
        "http"
    } else {
        "https"
    };

    let cache_key = format!(
        "{media_type}:{}:{}",
        q.tmdb_id.unwrap_or(0),
        q.imdb_id.as_deref().unwrap_or("")
    );
    if let Some(path) = THUMB_PATH_CACHE.get(&cache_key) {
        let loc = format!("{image_scheme}://image.tmdb.org/t/p/w1280{path}");
        return Ok((
            StatusCode::FOUND,
            [
                (header::LOCATION, loc),
                (header::CACHE_CONTROL, "public,max-age=86400".to_string()),
            ],
        )
            .into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let tmdb_id = match q.tmdb_id.filter(|&id| id > 0) {
        Some(id) => Some(id),
        None => match q.imdb_id.as_deref() {
            Some(imdb) => resolve_tmdb_id_from_imdb(&state, media_type, imdb, &api_key).await,
            None => None,
        },
    };
    let Some(tmdb_id) = tmdb_id else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let Ok(data) = tmdb_get_json(&state, &format!("{media_type}/{tmdb_id}"), &api_key).await else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let Some(path) = json_str(&data, "backdrop_path").or_else(|| json_str(&data, "poster_path"))
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    THUMB_PATH_CACHE.insert(cache_key, path.clone());
    let loc = format!("{image_scheme}://image.tmdb.org/t/p/w1280{path}");
    Ok((
        StatusCode::FOUND,
        [
            (header::LOCATION, loc),
            (header::CACHE_CONTROL, "public,max-age=86400".to_string()),
        ],
    )
        .into_response())
}

#[get("/moonfin/tmdb/details")]
pub async fn get_tmdb_details(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Query(q): Query<ThumbOrDetailsQuery>,
) -> Result<impl IntoResponse> {
    let media_type = normalize_media_type(q.media_type.as_deref());
    let cache_key = format!(
        "{media_type}:{}:{}",
        q.tmdb_id.unwrap_or(0),
        q.imdb_id.as_deref().unwrap_or("")
    );
    if let Some(cached) = TITLE_DETAILS_CACHE.get(&cache_key) {
        return Ok((StatusCode::OK, Json(cached)).into_response());
    }

    let Some(api_key) = tmdb_api_key(&state).await else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let tmdb_id = match q.tmdb_id.filter(|&id| id > 0) {
        Some(id) => Some(id),
        None => match q.imdb_id.as_deref() {
            Some(imdb) => resolve_tmdb_id_from_imdb(&state, media_type, imdb, &api_key).await,
            None => None,
        },
    };
    let Some(tmdb_id) = tmdb_id else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let Ok(data) = tmdb_get_json(
        &state,
        &format!(
            "{media_type}/{tmdb_id}?append_to_response=images,videos&include_image_language=en,null"
        ),
        &api_key,
    )
    .await
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let minutes = data
        .get("runtime")
        .and_then(|v| v.as_i64())
        .or_else(|| {
            data.get("episode_run_time")
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.iter().find_map(|x| x.as_i64()))
        })
        .unwrap_or(0);
    let run_time_ticks = (minutes > 0).then_some(minutes * 600_000_000);

    let genres = data
        .get("genres")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|g| json_str(g, "name"))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let images = data.get("images").unwrap_or(&Value::Null);
    let backdrop_path = images
        .get("backdrops")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|b| b.get("iso_639_1").is_none_or(|l| l.is_null()))
                .and_then(|b| json_str(b, "file_path"))
        })
        .or_else(|| json_str(&data, "backdrop_path"));

    let logo_path = images.get("logos").and_then(|v| v.as_array()).and_then(|arr| {
        let usable: Vec<(Option<String>, String)> = arr
            .iter()
            .filter_map(|l| {
                let path = json_str(l, "file_path")?;
                if path.to_ascii_lowercase().ends_with(".svg") {
                    return None;
                }
                Some((json_str(l, "iso_639_1"), path))
            })
            .collect();
        usable
            .iter()
            .find(|(lang, _)| lang.as_deref() == Some("en"))
            .or_else(|| usable.iter().find(|(lang, _)| lang.is_none()))
            .or_else(|| usable.first())
            .map(|(_, path)| path.clone())
    });

    let trailer_url = data
        .get("videos")
        .and_then(|v| v.get("results"))
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            let mut candidates: Vec<(u8, u8, String)> = arr
                .iter()
                .filter_map(|v| {
                    if !json_str(v, "site")
                        .as_deref()
                        .is_some_and(|s| s.eq_ignore_ascii_case("YouTube"))
                    {
                        return None;
                    }
                    let key = json_str(v, "key")?;
                    let type_rank = match json_str(v, "type").as_deref() {
                        Some("Trailer") => 0,
                        Some("Teaser") => 1,
                        _ => return None,
                    };
                    let official_rank = if v.get("official").and_then(|o| o.as_bool()) == Some(true)
                    {
                        0
                    } else {
                        1
                    };
                    Some((type_rank, official_rank, key))
                })
                .collect();
            candidates.sort_by_key(|(t, o, _)| (*t, *o));
            candidates
                .into_iter()
                .next()
                .map(|(_, _, key)| format!("https://www.youtube.com/watch?v={key}"))
        });

    let result = TmdbTitleDetails {
        overview: json_str(&data, "overview"),
        rating: data.get("vote_average").and_then(|v| v.as_f64()),
        genres,
        run_time_ticks,
        backdrop_path,
        logo_path,
        trailer_url,
    };
    TITLE_DETAILS_CACHE.insert(cache_key, result.clone());
    Ok((StatusCode::OK, Json(result)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integration_test::{AUTH_HEADER, auth_header_with_token, new_test_server_with_config};
    use httpmock::prelude::*;

    #[tokio::test]
    async fn moonfin_tmdb_extras_endpoints_and_caching() {
        let tmdb = MockServer::start();
        let (server, guard) = new_test_server_with_config(crate::Config {
            database_url: Some("sqlite::memory:".into()),
            torrent_http_port: None,
            torrent_peer_port: None,
            disable_dht: true,
            disable_startup_tasks: true,
            tmdb_base_url: tmdb.base_url(),
            ..Default::default()
        })
        .await
        .unwrap();
        let login: Value = server
            .post("/users/authenticatebyname")
            .add_header(http::header::AUTHORIZATION, http::HeaderValue::from_static(AUTH_HEADER))
            .json(&json!({ "Username": "test", "Pw": "test" }))
            .await
            .json();
        let token = login["AccessToken"].as_str().unwrap().to_string();
        let auth = auth_header_with_token(&token);

        // Configure a TMDB key in settings so endpoints & ping are enabled.
        let mut cfg = db::Settings::get_config_or_default(&guard.0.db).await;
        cfg.tmdb_api_key = Some("test-tmdb-key".to_string());
        db::Settings::set_config(&guard.0.db, &cfg).await.unwrap();

        // 1. Ping advertises TMDB support.
        let ping: Value = server
            .get("/moonfin/ping")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(ping["tmdbAvailable"], json!(true));
        assert_eq!(ping["tmdbThumbsSupported"], json!(true));
        assert_eq!(ping["tmdbPersonLinksSupported"], json!(true));
        assert_eq!(ping["tmdbReviewsSupported"], json!(true));
        assert_eq!(ping["tmdbDetailsSupported"], json!(true));

        // 2. NextEpisode
        let next_mock = tmdb.mock(|when, then| {
            when.method(GET).path("/tv/55501");
            then.status(200).json_body(json!({
                "id": 55501,
                "name": "Test Show",
                "next_episode_to_air": {
                    "air_date": "2026-12-25",
                    "season_number": 2,
                    "episode_number": 5,
                    "name": "Holiday Special"
                }
            }));
        });
        let next_resp: Value = server
            .get("/moonfin/tmdb/nextepisode?tmdbId=55501")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(next_resp["success"], json!(true));
        assert_eq!(next_resp["airDate"], json!("2026-12-25"));
        assert_eq!(next_resp["seasonNumber"], json!(2));
        assert_eq!(next_resp["episodeNumber"], json!(5));
        assert_eq!(next_resp["name"], json!("Holiday Special"));
        // Second call hits RAM cache (mock called once).
        let _cached: Value = server
            .get("/moonfin/tmdb/nextepisode?tmdbId=55501")
            .add_header("Authorization", &auth)
            .await
            .json();
        next_mock.assert_hits(1);

        // 3. SeasonRatings also warms EpisodeRating cache.
        let season_mock = tmdb.mock(|when, then| {
            when.method(GET).path("/tv/55501/season/1");
            then.status(200).json_body(json!({
                "name": "Season 1",
                "episodes": [{
                    "name": "Pilot",
                    "vote_average": 8.4,
                    "vote_count": 120,
                    "air_date": "2025-01-01",
                    "season_number": 1,
                    "episode_number": 1,
                    "still_path": "/pilot.jpg"
                }]
            }));
        });
        let season_resp: Value = server
            .get("/moonfin/tmdb/seasonratings?tmdbId=55501&season=1")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(season_resp["success"], json!(true));
        assert_eq!(season_resp["episodes"][0]["name"], json!("Pilot"));
        season_mock.assert_hits(1);

        let ep_resp: Value = server
            .get("/moonfin/tmdb/episoderating?tmdbId=55501&season=1&episode=1")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(ep_resp["success"], json!(true));
        assert_eq!(ep_resp["name"], json!("Pilot"));

        // 4. ProductionCompanies (movie)
        let _comp_mock = tmdb.mock(|when, then| {
            when.method(GET).path("/movie/55502");
            then.status(200).json_body(json!({
                "id": 55502,
                "production_companies": [
                    { "id": 42, "name": "A24", "logo_path": "/a24.png" },
                    { "id": 43, "name": "NoLogo", "logo_path": null }
                ]
            }));
        });
        let comp_resp: Value = server
            .get("/moonfin/tmdb/productioncompanies?tmdbId=55502&type=movie")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(comp_resp["success"], json!(true));
        assert_eq!(comp_resp["companies"][0]["name"], json!("A24"));
        assert_eq!(comp_resp["companies"][0]["hasLogo"], json!(true));
        assert_eq!(
            comp_resp["companies"][0]["logoUrl"],
            json!("/Moonfin/Tmdb/StudioImage/42")
        );
        assert_eq!(comp_resp["companies"][1]["hasLogo"], json!(false));

        // 5. PersonLinks & Reviews
        let _person_mock = tmdb.mock(|when, then| {
            when.method(GET).path("/person/55503");
            then.status(200).json_body(json!({
                "imdb_id": "nm0000123",
                "homepage": "https://example.com",
                "external_ids": { "instagram_id": "actor_ig", "twitter_id": "../bad" }
            }));
        });
        let person_resp: Value = server
            .get("/moonfin/tmdb/personlinks?tmdbId=55503")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(person_resp["imdbId"], json!("nm0000123"));
        assert_eq!(person_resp["instagram"], json!("actor_ig"));
        assert_eq!(person_resp["twitter"], Value::Null);

        let _rev_mock = tmdb.mock(|when, then| {
            when.method(GET).path("/movie/55502/reviews");
            then.status(200).json_body(json!({
                "total_results": 1,
                "results": [{
                    "id": "r1",
                    "author": "Jane",
                    "content": "<b>Great</b> movie!",
                    "created_at": "2026-01-01T00:00:00Z",
                    "url": "https://www.themoviedb.org/review/r1",
                    "author_details": { "rating": 9.0, "avatar_path": "/ava.jpg" }
                }]
            }));
        });
        let rev_resp: Value = server
            .get("/moonfin/tmdb/reviews?tmdbId=55502&type=movie")
            .add_header("Authorization", &auth)
            .await
            .json();
        assert_eq!(rev_resp["success"], json!(true));
        assert_eq!(rev_resp["totalResults"], json!(1));
        assert_eq!(rev_resp["reviews"][0]["content"], json!("Great movie!"));
        assert_eq!(
            rev_resp["reviews"][0]["avatarUrl"],
            json!("https://image.tmdb.org/t/p/w185/ava.jpg")
        );

        // Clean up static test cache keys.
        NEXT_EPISODE_CACHE.invalidate("55501");
        SEASON_RATINGS_CACHE.invalidate("55501:1");
        EPISODE_RATING_CACHE.invalidate("55501:1:1");
        STUDIO_COMPANIES_CACHE.invalidate("movie:55502");
        STUDIO_META_CACHE.invalidate(&42);
        PERSON_LINKS_CACHE.invalidate("55503");
        REVIEWS_CACHE.invalidate("movie:55502:en-US");
    }
}

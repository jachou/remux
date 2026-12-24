//! Daily TMDB Discover sync for merged "New on Streaming" and per-service
//! "New on <Service>" collections (combining Movies + Series + returning
//! seasons from the last 30 days, sorted by TMDB popularity).

use std::{collections::HashSet, sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use serde::Deserialize;
use tracing::{info, warn};
use uuid::Uuid;

use super::{ProgressReporter, Task, TaskCategory, TaskService, catalog_import_shared};
use crate::{
    AppContext,
    addons::{CatalogCompleteness, CatalogStream, ResolvedCatalog},
    db,
};

/// Deterministic namespace UUID for all "New on ..." smart collections so
/// collection IDs remain stable across restarts and Moonfin Home row pins.
pub const NEW_ON_STREAMING_NS: Uuid =
    Uuid::from_u128(0x9b7e_4c2a_8f1d_4e6b_a3c5_7d2e_1f4b_8a90);

const LOOKBACK_DAYS: i64 = 45;
const MAX_ITEMS_PER_COLLECTION: usize = 30;
const MIN_VOTE_COUNT: u32 = 5;
/// Exclude Kids (10762), News (10763), Reality (10764), Soap (10766), and
/// Talk Shows (10767) from TV Discover results.
const EXCLUDED_TV_GENRES: &str = "10762,10763,10764,10766,10767";

pub struct StreamingFeedSpec {
    pub slug: &'static str,
    pub title: &'static str,
    /// Pipe-separated TMDB US watch provider IDs.
    pub providers: &'static str,
}

pub const STREAMING_FEEDS: &[StreamingFeedSpec] = &[
    StreamingFeedSpec {
        slug: "new_on_streaming",
        title: "New on Streaming",
        providers: "8|350|1899|337|9|15|386|387|531|2303|2616",
    },
    StreamingFeedSpec {
        slug: "new_on_netflix",
        title: "New on Netflix",
        providers: "8",
    },
    StreamingFeedSpec {
        slug: "new_on_apple_tv",
        title: "New on Apple TV+",
        providers: "350",
    },
    StreamingFeedSpec {
        slug: "new_on_hbo_max",
        title: "New on HBO Max",
        providers: "1899",
    },
    StreamingFeedSpec {
        slug: "new_on_disney_plus",
        title: "New on Disney+",
        providers: "337",
    },
    StreamingFeedSpec {
        slug: "new_on_prime_video",
        title: "New on Prime Video",
        providers: "9",
    },
    StreamingFeedSpec {
        slug: "new_on_hulu",
        title: "New on Hulu",
        providers: "15",
    },
    StreamingFeedSpec {
        slug: "new_on_peacock",
        title: "New on Peacock",
        providers: "386|387",
    },
    StreamingFeedSpec {
        slug: "new_on_paramount_plus",
        title: "New on Paramount+",
        providers: "531|2303|2616",
    },
];

pub fn collection_id_for(slug: &str) -> Uuid {
    Uuid::new_v5(&NEW_ON_STREAMING_NS, slug.as_bytes())
}

#[derive(Debug, Deserialize)]
struct TmdbDiscoverResponse {
    #[serde(default)]
    results: Vec<TmdbDiscoverItem>,
}

#[derive(Debug, Deserialize)]
struct TmdbDiscoverItem {
    id: i64,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    popularity: f64,
}

#[derive(Debug, Clone)]
struct RankedDiscoverItem {
    kind: db::MediaKind,
    tmdb_id: i64,
    title: String,
    popularity: f64,
}

fn merge_and_rank(
    movies: Vec<TmdbDiscoverItem>,
    series: Vec<TmdbDiscoverItem>,
    max_items: usize,
) -> Vec<db::Media> {
    let mut combined: Vec<RankedDiscoverItem> = Vec::with_capacity(movies.len() + series.len());
    let mut seen: HashSet<(u8, i64)> = HashSet::new();

    for m in movies {
        if m.id <= 0 {
            continue;
        }
        let title = m.title.or(m.name).unwrap_or_default().trim().to_string();
        if title.is_empty() || !seen.insert((0, m.id)) {
            continue;
        }
        combined.push(RankedDiscoverItem {
            kind: db::MediaKind::Movie,
            tmdb_id: m.id,
            title,
            popularity: if m.popularity.is_finite() {
                m.popularity
            } else {
                0.0
            },
        });
    }

    for s in series {
        if s.id <= 0 {
            continue;
        }
        let title = s.name.or(s.title).unwrap_or_default().trim().to_string();
        if title.is_empty() || !seen.insert((1, s.id)) {
            continue;
        }
        combined.push(RankedDiscoverItem {
            kind: db::MediaKind::Series,
            tmdb_id: s.id,
            title,
            popularity: if s.popularity.is_finite() {
                s.popularity
            } else {
                0.0
            },
        });
    }

    combined.sort_by(|a, b| {
        b.popularity
            .total_cmp(&a.popularity)
            .then_with(|| a.tmdb_id.cmp(&b.tmdb_id))
    });
    combined.truncate(max_items);

    combined
        .into_iter()
        .map(|item| {
            let id = crate::common::stable_media_uuid(
                &item.kind,
                &format!("tmdb:{}", item.tmdb_id),
            );
            db::Media {
                id,
                kind: item.kind,
                title: item.title,
                external_ids: db::ExternalIds {
                    tmdb: Some(item.tmdb_id),
                    ..Default::default()
                },
                ..Default::default()
            }
        })
        .collect()
}

async fn fetch_discover(
    http: &reqwest::Client,
    tmdb_base_url: &str,
    api_key: &str,
    media_type: &str,
    providers: &str,
    since_str: &str,
    today_str: &str,
) -> Result<Vec<TmdbDiscoverItem>> {
    let base = tmdb_base_url.trim_end_matches('/');
    let url = format!("{base}/discover/{media_type}");
    let is_bearer = api_key.starts_with("eyJ");
    let mut params: Vec<(&str, String)> = vec![
        ("language", "en-US".to_string()),
        ("watch_region", "US".to_string()),
        ("with_watch_providers", providers.to_string()),
        ("with_watch_monetization_types", "flatrate".to_string()),
        ("sort_by", "popularity.desc".to_string()),
        ("vote_count.gte", MIN_VOTE_COUNT.to_string()),
        ("include_adult", "false".to_string()),
        ("page", "1".to_string()),
    ];
    if !is_bearer {
        params.push(("api_key", api_key.to_string()));
    }
    if media_type == "movie" {
        params.push(("primary_release_date.gte", since_str.to_string()));
        params.push(("primary_release_date.lte", today_str.to_string()));
    } else {
        // Use `first_air_date` so only genuinely new series premiered in the
        // lookback window appear (instead of 30-year-old weekly shows like
        // The Simpsons / Law & Order / Jeopardy!).
        params.push(("first_air_date.gte", since_str.to_string()));
        params.push(("first_air_date.lte", today_str.to_string()));
        params.push(("without_genres", EXCLUDED_TV_GENRES.to_string()));
    }

    let full_url = url::Url::parse_with_params(&url, &params)?;
    let mut req = http
        .get(full_url)
        .header(reqwest::header::ACCEPT, "application/json");
    if is_bearer {
        req = req.bearer_auth(api_key);
    }
    let resp = req.send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("TMDB discover/{media_type} returned {}", resp.status());
    }
    let body: TmdbDiscoverResponse = resp.json().await?;
    Ok(body.results)
}

pub struct SyncNewOnStreamingTask;

#[async_trait]
impl Task for SyncNewOnStreamingTask {
    fn key(&self) -> &str {
        "sync_new_on_streaming"
    }

    fn name(&self) -> &str {
        "Sync New on Streaming"
    }

    fn description(&self) -> &str {
        "Refreshes 'New on Streaming' and per-service 'New on <Service>' collections (Movies + Series + returning seasons from the last 30 days, sorted by popularity) via TMDB Discover."
    }

    fn short_description(&self) -> &str {
        "Refresh 'New on ...' streaming collections via TMDB Discover"
    }

    fn category(&self) -> TaskCategory {
        TaskCategory::Library
    }

    async fn run(
        &self,
        ctx: AppContext,
        _tasks: Arc<TaskService>,
        progress: ProgressReporter,
    ) -> Result<()> {
        let config = db::Settings::get_config(&ctx.db).await?;
        let api_key = config.get_tmdb_key().trim().to_string();
        if api_key.is_empty() {
            warn!("skipping SyncNewOnStreamingTask: no TMDB API key configured");
            return Ok(());
        }

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;

        let today = Utc::now().date_naive();
        let since = today - chrono::Duration::days(LOOKBACK_DAYS);
        let today_str = today.format("%Y-%m-%d").to_string();
        let since_str = since.format("%Y-%m-%d").to_string();

        let total_feeds = STREAMING_FEEDS.len();
        for (idx, spec) in STREAMING_FEEDS.iter().enumerate() {
            progress.report(idx, total_feeds);

            let (movies_res, series_res) = tokio::join!(
                fetch_discover(
                    &http,
                    &ctx.config.tmdb_base_url,
                    &api_key,
                    "movie",
                    spec.providers,
                    &since_str,
                    &today_str,
                ),
                fetch_discover(
                    &http,
                    &ctx.config.tmdb_base_url,
                    &api_key,
                    "tv",
                    spec.providers,
                    &since_str,
                    &today_str,
                ),
            );

            let movies = match movies_res {
                Ok(v) => v,
                Err(e) => {
                    warn!(feed = spec.slug, error = %e, "TMDB discover/movie failed");
                    Vec::new()
                }
            };
            let series = match series_res {
                Ok(v) => v,
                Err(e) => {
                    warn!(feed = spec.slug, error = %e, "TMDB discover/tv failed");
                    Vec::new()
                }
            };

            let stubs = merge_and_rank(movies, series, MAX_ITEMS_PER_COLLECTION);
            if stubs.is_empty() {
                warn!(feed = spec.slug, "no TMDB discover results; skipping collection update");
                continue;
            }

            let collection_id = collection_id_for(spec.slug);
            let mut collection = db::Media::get_by_id(&ctx.db, &collection_id)
                .await
                .ok()
                .flatten()
                .unwrap_or_else(|| db::Media {
                    id: collection_id,
                    kind: db::MediaKind::Collection,
                    title: spec.title.to_string(),
                    collection_media_kind: Some(db::CollectionMediaKind::Mixed),
                    ..Default::default()
                });
            collection.title = spec.title.to_string();
            collection.kind = db::MediaKind::Collection;
            collection.collection_kind = Some(db::CollectionKind::Smart);
            collection.collection_media_kind = Some(db::CollectionMediaKind::Mixed);
            collection.collection_smart_filter = Some(remux_sdks::remux::CollectionFilter {
                match_mode: remux_sdks::remux::FilterMatchMode::All,
                groups: vec![remux_sdks::remux::FilterGroup {
                    match_mode: remux_sdks::remux::FilterMatchMode::All,
                    rules: vec![remux_sdks::remux::FilterRule::Catalog {
                        op: remux_sdks::remux::SetOp::In,
                        catalog_ids: vec![collection_id],
                    }],
                }],
            });
            collection.collection_default_sort =
                Some(vec![remux_sdks::remux::ItemSortBy::CatalogOrder]);
            collection.collection_default_sort_order =
                Some(vec![remux_sdks::remux::SortOrder::Ascending]);
            collection.save(&ctx.db).await?;

            let catalog_id = format!("addon:{NEW_ON_STREAMING_NS}:{}", spec.slug);
            let resolved = ResolvedCatalog {
                provider_catalog_id: spec.slug.to_string(),
                catalog_id: catalog_id.clone(),
                collection_id,
                name: spec.title.to_string(),
                media_kind: None,
                collection_media_kind: Some(db::CollectionMediaKind::Mixed),
                enabled: true,
                max_items: Some(MAX_ITEMS_PER_COLLECTION as i64),
                tags: vec![],
            };

            let stream = CatalogStream::new(
                Box::pin(futures::stream::iter(stubs)),
                CatalogCompleteness::default(),
            );
            let sub_progress = ProgressReporter::new(Default::default());
            let (counts, new_counts) = catalog_import_shared::import_catalog_items(
                &ctx,
                &resolved,
                &catalog_id,
                MAX_ITEMS_PER_COLLECTION,
                stream,
                &sub_progress,
            )
            .await?;

            info!(
                feed = spec.slug,
                collection_id = %collection_id,
                counts = ?counts,
                new_counts = ?new_counts,
                "synced New on Streaming collection"
            );
        }

        progress.report(total_feeds, total_feeds);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_ids_are_stable_and_unique() {
        let mut ids = HashSet::new();
        for spec in STREAMING_FEEDS {
            let id = collection_id_for(spec.slug);
            assert_eq!(id, collection_id_for(spec.slug));
            assert!(ids.insert(id), "duplicate collection id for {}", spec.slug);
        }
        assert_eq!(ids.len(), 9);
    }

    #[test]
    fn merge_and_rank_sorts_mixed_movies_and_series_by_popularity_and_dedups() {
        let movies = vec![
            TmdbDiscoverItem { id: 10, title: Some("Movie Low".into()), name: None, popularity: 20.0 },
            TmdbDiscoverItem { id: 10, title: Some("Movie Low Dup".into()), name: None, popularity: 99.0 },
            TmdbDiscoverItem { id: 20, title: Some("Movie High".into()), name: None, popularity: 85.5 },
            TmdbDiscoverItem { id: 0, title: Some("Bad ID".into()), name: None, popularity: 100.0 },
        ];
        let series = vec![
            TmdbDiscoverItem { id: 10, title: None, name: Some("Series Same TMDB ID".into()), popularity: 95.0 },
            TmdbDiscoverItem { id: 30, title: None, name: Some("Series Mid".into()), popularity: 50.0 },
        ];

        let out = merge_and_rank(movies, series, 3);
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].title, "Series Same TMDB ID");
        assert_eq!(out[0].kind, db::MediaKind::Series);
        assert_eq!(out[1].title, "Movie High");
        assert_eq!(out[1].kind, db::MediaKind::Movie);
        assert_eq!(out[2].title, "Series Mid");
        assert_eq!(out[2].kind, db::MediaKind::Series);
    }
}

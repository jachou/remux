use crate::{
    AppContext, api,
    common::{TickUnit, ToRunTimeTicks},
    db,
    db::PreProbeQualityExt,
    device_profile::SourceRankingContext,
    playback::probe::{
        ProbeDataExt, ProbeOutcome, is_reusable_probe_cache, probe_stream, resolve_stream_root,
    },
};
use remux_sdks::{
    remux::{MediaStreamType, StreamFilter, VideoRangeType},
    remuxdb,
};
use tracing::{debug, warn};
use uuid::Uuid;

/// Result of probing a single stream candidate.
pub(crate) struct ProbeResult {
    /// Probed source info with id/name/path/remux already stamped.
    pub source: api::MediaSourceInfo,
    /// Original candidate stream (needed for RTSP check, subtitle extraction).
    pub stream: db::Media,
    /// Effective stream post-fallback (may differ from `stream` if probe failed over).
    pub effective_stream: db::Media,
    /// Whether on-demand subtitle extraction is feasible for `effective_stream`.
    pub allow_subtitle_extraction: bool,
    /// Addon subtitles fetched for `effective_stream`'s release, alongside its
    /// probe. Empty for candidates that were not probed.
    pub external_subtitles: Vec<crate::addons::SubtitleInfo>,
}

/// What a subtitle addon needs to match subtitles to this exact release.
fn subtitle_query_for(stream: &db::Media) -> crate::addons::SubtitleQuery {
    let info = stream
        .stream_info
        .as_ref();
    crate::addons::SubtitleQuery {
        filename: info.and_then(|info| {
            info.filename
                .clone()
        }),
        video_size: info.and_then(|info| info.size),
    }
}

fn is_bitmap_subtitle_codec(codec: Option<&str>) -> bool {
    matches!(
        codec.map(|c| c.to_ascii_lowercase()).as_deref(),
        Some(
            "pgssub"
                | "hdmv_pgs_subtitle"
                | "dvdsub"
                | "dvd_subtitle"
                | "vobsub"
                | "dvbsub"
                | "dvb_subtitle"
                | "xsub"
        )
    )
}

/// Checks whether a media source (or probed stream) already contains playable, non-forced
/// text embedded subtitle tracks covering ALL of the user's configured preferred subtitle languages.
/// Returns false when `preferred_languages` is empty (default "show all subtitles") so external
/// subtitles are never suppressed by an unrelated embedded language track.
/// Bitmap tracks (PGS/DVD/DVB) and forced-only tracks do not satisfy full-subtitle coverage.
pub(crate) fn has_matching_embedded_subtitles(
    source: &api::MediaSourceInfo,
    preferred_languages: &[String],
) -> bool {
    has_matching_embedded_subtitles_for_profile(source, preferred_languages, None)
}

/// Profile-aware check: when a `DeviceProfile` is provided (e.g. HTML5 browser), only
/// counts embedded subtitle tracks whose codec the profile actually supports via `Embed`,
/// so browser clients playing HTTP MKVs never lose external subtitles when embedded tracks
/// will later be stripped by `keeps_embedded_subtitle`.
pub(crate) fn has_matching_embedded_subtitles_for_profile(
    source: &api::MediaSourceInfo,
    preferred_languages: &[String],
    device_profile: Option<&remux_sdks::remux::DeviceProfile>,
) -> bool {
    if preferred_languages.is_empty() {
        return false;
    }
    preferred_languages.iter().all(|pref| {
        let pref_norm = crate::subtitle_selection::normalized_language(Some(pref.as_str()));
        source.media_streams.iter().any(|stream| {
            if stream.type_ != Some(MediaStreamType::Subtitle)
                || stream.is_external
                || stream.is_forced
                || crate::subtitle_selection::has_subtitle_marker(
                    stream.title.as_deref(),
                    crate::subtitle_selection::SubtitleMarker::Forced,
                )
                || is_bitmap_subtitle_codec(stream.codec.as_deref())
            {
                return false;
            }
            if let Some(dp) = device_profile {
                let codec = stream
                    .codec
                    .as_deref()
                    .and_then(|c| c.parse::<remux_sdks::remux::SubtitleCodec>().ok());
                let embeds = codec.as_ref().is_some_and(|c| {
                    crate::device_profile::profile_embeds_subtitle_codec(Some(dp), c)
                });
                if !embeds {
                    return false;
                }
            }
            crate::subtitle_selection::normalized_language(stream.language.as_deref()) == pref_norm
        })
    })
}

impl StreamService {
    /// The add-on subtitles for one stream's release: what PlaybackInfo
    /// advertises and what the subtitle download endpoint resolves an index
    /// against, so both ask with the same query and share a cache entry.
    pub(crate) async fn subtitles_for_stream(
        ctx: &AppContext,
        item: &mut db::Media,
        stream: &db::Media,
        background: bool,
        user_id: Option<Uuid>,
    ) -> Vec<crate::addons::SubtitleInfo> {
        ctx.addons
            .fetch_subtitles(
                item,
                &subtitle_query_for(stream),
                ctx,
                background,
                user_id,
            )
            .await
    }
}

/// Result of `StreamService::probe_candidates`.
pub(crate) struct ProbedStreams {
    pub results: Vec<ProbeResult>,
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

/// The inputs `MediaSourceInfo::resolve_default_streams` takes, so ranking
/// judges each source by the audio/subtitle tracks the caller will actually
/// resolve for it (e.g. a subtitle default that would need burn-in).
#[derive(Clone, Copy)]
pub(crate) struct DefaultStreamPrefs<'a> {
    pub user_cfg: &'a api::UserConfiguration,
    pub server_metadata_language: Option<&'a str>,
    pub original_language: Option<&'a str>,
    pub requested_audio: Option<i64>,
    pub requested_subtitle: Option<i64>,
    pub remembered_audio: Option<i64>,
    pub remembered_subtitle: Option<i64>,
    pub remembered_languages: &'a remux_sdks::remux::RememberedLanguages,
}

pub(crate) struct StreamServiceConfig {
    pub ctx: AppContext,
    pub item_id: Uuid,
    pub requested_id: Option<Uuid>,
    pub show_ungrouped: bool,
    pub stream_filter: Option<StreamFilter>,
    pub user_id: Option<Uuid>,
}

/// Central service for stream selection on a single playback request.
///
/// Construct with `new()`, then call `resolve()` to do all async work (group detection,
/// stream loading, policy filtering). After that the selection and ID-mapping methods
/// are available with no further parameters.
pub(crate) struct StreamService {
    ctx: AppContext,
    pub item_id: Uuid,
    pub requested_id: Option<Uuid>,
    show_ungrouped: bool,
    stream_filter: Option<StreamFilter>,
    user_id: Option<Uuid>,
    /// Rank group representatives too (`stream_groups_auto_sort`); read in `load`.
    sort_groups: bool,
    // Populated by resolve()
    group: Option<(Uuid, String, Vec<db::Media>)>,
    stream: Option<db::Media>,
    pub streams: Vec<db::Media>,
}

pub(crate) fn quality_ordered_probe_pool(streams: &[db::Media]) -> Vec<db::Media> {
    let mut pool = streams.to_vec();
    pool.sort_by_cached_key(|stream| std::cmp::Reverse(stream.quality_weight()));
    pool
}

/// `streams` in the same order, except that releases whose probe failed
/// recently go last (see `probe_failed_recently`), so neither auto-play nor a
/// group's pick starts with one.
fn below_failed_probes(
    streams: Vec<db::Media>,
    store: &remux_utils::Store,
) -> Vec<db::Media> {
    let (failed, rest): (Vec<_>, Vec<_>) = streams
        .into_iter()
        .partition(|s| crate::playback::probe::probe_failed_recently(store, &s.id));
    rest.into_iter()
        .chain(failed)
        .collect()
}

/// A track PlaybackInfo listed for a session.
#[derive(Clone)]
struct AdvertisedTrack {
    index: i64,
    kind: api::MediaStreamType,
    language: Option<String>,
}

/// How long a playback session may go without a report and still count as the
/// one a PlaybackInfo continues.
const RUNNING_RELEASE_WINDOW: chrono::Duration = chrono::Duration::minutes(5);

impl StreamService {
    pub fn quality_ordered_probe_pool(streams: &[db::Media]) -> Vec<db::Media> {
        quality_ordered_probe_pool(streams)
    }
    /// Capability-ranks `items` best-first. `describe` yields each item's
    /// `MediaSourceInfo` and whether on-demand subtitle extraction is
    /// feasible for it (only ever true for a local source) — the one place
    /// that per-source flag is applied, so every caller ranks the same way.
    /// Stable, so `SortMediaSourcesMode::Disabled` keeps the input order.
    pub fn rank_sources<T>(
        items: &mut [T],
        ranking: crate::device_profile::SourceRankingContext<'_>,
        describe: impl Fn(&T) -> (api::MediaSourceInfo, bool),
    ) {
        items.sort_by_cached_key(|item| {
            let (info, allow_subtitle_extraction) = describe(item);
            std::cmp::Reverse(ranking.sort_key(&info, allow_subtitle_extraction))
        });
    }

    /// Whether on-demand subtitle extraction is feasible for each source,
    /// keyed by source ID. Looked up concurrently.
    pub async fn subtitle_extraction_by_id(
        db: &sqlx::SqlitePool,
        sources: &[db::Media],
    ) -> std::collections::HashMap<Uuid, bool> {
        futures::future::join_all(
            sources
                .iter()
                .map(|source| async {
                    (
                        source.id,
                        source
                            .allows_subtitle_extraction(db)
                            .await,
                    )
                }),
        )
        .await
        .into_iter()
        .collect()
    }

    /// Capability-ranks `sources` in place, best first, as PlaybackInfo and
    /// the item detail page both list them. Each source is judged on what is
    /// known without probing (cached probe data or a filename guess), after
    /// dropping embedded subtitles it cannot deliver and resolving its default
    /// streams — the same steps PlaybackInfo applies before its transcode
    /// decision. Leaves the order alone with sorting disabled, fewer than two
    /// sources, or stream-group representatives (admin-authored order) unless
    /// `include_groups`.
    ///
    /// Returns the subtitle-extraction flags it looked up (empty when it did
    /// not rank), so callers need not query them again.
    pub async fn rank_media_sources(
        db: &sqlx::SqlitePool,
        sources: &mut [db::Media],
        ranking: SourceRankingContext<'_>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> std::collections::HashMap<Uuid, bool> {
        Self::rank_media_sources_with_groups(db, sources, ranking, prefs, false).await
    }

    /// [`Self::rank_media_sources`], optionally ranking stream-group
    /// representatives too (`include_groups`, the `stream_groups_auto_sort`
    /// setting). Each representative is its group's best stream, so it is
    /// judged like any other source. Without it a list holding a group keeps
    /// the admin-set group order.
    pub async fn rank_media_sources_with_groups(
        db: &sqlx::SqlitePool,
        sources: &mut [db::Media],
        ranking: SourceRankingContext<'_>,
        prefs: DefaultStreamPrefs<'_>,
        include_groups: bool,
    ) -> std::collections::HashMap<Uuid, bool> {
        if ranking.mode == remux_sdks::remux::SortMediaSourcesMode::Disabled
            || sources.len() < 2
            || (!include_groups
                && sources
                    .iter()
                    .any(|source| {
                        source
                            .group_id
                            .is_some()
                    }))
        {
            if sources.len() >= 2 {
                sources.sort_by_key(|s| {
                    s.stream_info
                        .as_ref()
                        .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
                });
            }
            return Default::default();
        }
        let extraction = Self::subtitle_extraction_by_id(db, sources).await;
        Self::rank_sources(sources, ranking, |source| {
            let allow_subtitle_extraction = extraction
                .get(&source.id)
                .copied()
                .unwrap_or(false);
            let mut info = api::MediaSourceInfo::from(source.clone());
            crate::conversions::apply_filename_guess(&mut info, source);
            info.media_streams
                .retain(|s| {
                    crate::device_profile::keeps_embedded_subtitle(
                        s,
                        ranking.device_profile,
                        allow_subtitle_extraction,
                        ranking.subtitle_mode,
                    )
                });
            info.resolve_default_streams_remembering(
                prefs.user_cfg,
                prefs.server_metadata_language,
                prefs.original_language,
                prefs.requested_audio,
                prefs.requested_subtitle,
                prefs.remembered_audio,
                prefs.remembered_subtitle,
                prefs.remembered_languages,
            );
            (info, allow_subtitle_extraction)
        });
        sources.sort_by_key(|s| {
            s.stream_info
                .as_ref()
                .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
        });
        extraction
    }

    pub fn new(cfg: StreamServiceConfig) -> Self {
        Self {
            ctx: cfg.ctx,
            item_id: cfg.item_id,
            requested_id: cfg.requested_id,
            show_ungrouped: cfg.show_ungrouped,
            stream_filter: cfg.stream_filter,
            user_id: cfg.user_id,
            sort_groups: false,
            group: None,
            stream: None,
            streams: vec![],
        }
    }

    /// Load the service from a pre-fetched media item (playbackinfo path).
    ///
    /// Populates `self.group`, `self.stream`, and `self.streams`. Must be called
    /// before any of the selection or ID-mapping methods.
    pub async fn load(
        &mut self,
        media: db::Media,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<()> {
        self.load_with_opts(media, ranking, prefs, false).await
    }

    pub async fn load_with_opts(
        &mut self,
        media: db::Media,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
        skip_addon_refresh: bool,
    ) -> anyhow::Result<()> {
        self.sort_groups = db::Settings::get_config_or_default(
            &self
                .ctx
                .db,
        )
        .await
        .stream_groups_auto_sort
        .unwrap_or(false);
        if media.kind == db::MediaKind::StreamGroup {
            if !skip_addon_refresh {
                if let Ok(Some(mut parent)) = db::Media::get_by_id(
                    &self
                        .ctx
                        .db,
                    &self.item_id,
                )
                .await
                {
                    self.ctx
                        .addons
                        .refresh_streams(&mut parent, &self.ctx, self.user_id)
                        .await
                        .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
                }
            }
            self.resolve_stream_group(media, ranking, prefs)
                .await?;
            return Ok(());
        }

        let mut root = resolve_stream_root(
            &media,
            self.item_id,
            &self
                .ctx
                .db,
        )
        .await;

        if !skip_addon_refresh {
            self.ctx
                .addons
                .refresh_streams(&mut root, &self.ctx, self.user_id)
                .await
                .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
        }

        let root_kind = root
            .kind
            .clone();
        let db_streams = root
            .streams(
                &self
                    .ctx
                    .db,
            )
            .await?;
        let raw = if db_streams.is_empty() {
            // Root item can be the stream itself (e.g. locally-imported files)
            // but only when it carries a URL. Addon content uses the root as a
            // container — falling back to it when the addon returned no streams
            // would queue a probe against an item with no stream_info.
            if root
                .stream_info
                .is_some()
            {
                vec![root]
            } else {
                vec![]
            }
        } else {
            db_streams
        };

        // Best first before grouping, so a group's representative (its first
        // match) is its best stream for this device.
        let raw = self
            .ranked(raw, ranking, prefs)
            .await;
        let raw = below_failed_probes(
            raw,
            &self
                .ctx
                .store,
        );
        let streams = db::StreamGroup::filter_sources(
            &self
                .ctx
                .db,
            raw,
            self.show_ungrouped,
        )
        .await;
        let streams = if let Some(sf) = self
            .stream_filter
            .as_ref()
            .filter(|sf| {
                !sf.rules
                    .is_empty()
            })
            .filter(|_| {
                matches!(root_kind, db::MediaKind::Movie | db::MediaKind::Episode)
            }) {
            let before = streams.len();
            let filtered = db::apply_stream_filter(sf, streams);
            debug!(
                streams_before = before,
                streams_after = filtered.len(),
                rules = sf
                    .rules
                    .len(),
                "stream filter applied"
            );
            filtered
        } else {
            debug!(
                has_filter = self
                    .stream_filter
                    .is_some(),
                "stream filter skipped"
            );
            streams
        };

        if streams.is_empty() {
            return Ok(());
        }
        self.stream = streams
            .first()
            .cloned();
        self.streams = streams;
        Ok(())
    }

    /// One-shot lookup for handlers that only need a single resolved stream (subtitles, video).
    ///
    /// Handles StreamGroup → best candidate, device preference, and explicit stream UUID.
    /// Returns the concrete `db::Media` to stream.
    pub async fn lookup(
        ctx: &AppContext,
        item_id: Uuid,
        requested_id: Option<Uuid>,
        device_key: Option<&str>,
        user_id: Option<Uuid>,
    ) -> anyhow::Result<db::Media> {
        let lookup_id = requested_id.unwrap_or(item_id);
        // Resolve the id the way PlaybackInfo does: `resolve_item` is
        // `get_by_id` plus the synthetic-id path (search/catalog ids that have
        // no row yet), so a client playing such an item reaches its streams.
        let media = crate::services::MediaResolveService::resolve_item(lookup_id, ctx)
            .await?
            .ok_or_else(|| anyhow::anyhow!("stream not found: {}", lookup_id))?;
        Self::dispatch_lookup(ctx, item_id, requested_id, device_key, user_id, media)
            .await
    }

    async fn dispatch_lookup(
        ctx: &AppContext,
        item_id: Uuid,
        requested_id: Option<Uuid>,
        device_key: Option<&str>,
        user_id: Option<Uuid>,
        media: db::Media,
    ) -> anyhow::Result<db::Media> {
        match media.kind {
            db::MediaKind::StreamGroup => {
                let gid = media.id;
                let mut candidates =
                    db::StreamGroup::streams_for(&ctx.db, &gid, &item_id).await?;
                if candidates.is_empty() {
                    return Err(anyhow::anyhow!(
                        "no streams available for group {}",
                        gid
                    ));
                }
                let cascade =
                    db::StreamGroup::streams_for_groups_after(&ctx.db, &gid, &item_id)
                        .await
                        .unwrap_or_default();
                candidates.extend(cascade);
                let best = candidates
                    .iter()
                    .position(|s| {
                        !s.stream_info
                            .as_ref()
                            .map_or(false, |si| si.descriptor.is_known_dead())
                    })
                    .unwrap_or(0);
                Ok(candidates.remove(best))
            }
            db::MediaKind::Movie
            | db::MediaKind::Episode
            | db::MediaKind::Track
            | db::MediaKind::TvChannel
            | db::MediaKind::TvProgram => {
                let mut media = media;
                let media_id = media.id;
                if media.is_unreleased(&ctx.db).await {
                    return Err(anyhow::anyhow!("episode is unreleased"));
                }
                let _ = ctx
                    .addons
                    .refresh_streams(&mut media, ctx, user_id)
                    .await
                    .inspect_err(|e| tracing::error!("refresh_streams failed: {e:#}"));
                let sources = media
                    .streams(&ctx.db)
                    .await?;
                // Always order candidate sources by quality matching quality_ordered_probe_pool
                // so auto-play selects the exact same candidate that preemptive probing and PlaybackInfo prioritize!
                let mut sources = quality_ordered_probe_pool(&sources);
                sources.sort_by_key(|s| {
                    s.stream_info
                        .as_ref()
                        .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
                });
                // Here `requested_id` resolved to a Movie/Episode/Track, so it
                // is an *item* id (auto-play, or the PlaybackInfo rewrite of
                // source[0].Id — the sibling item's UUID when duplicate items
                // share one IMDB id). An item's id is never one of its stream
                // ids, so matching it against `sources` can only fail; treat it
                // as auto-play and fall through to preference / first source.
                let is_not_known_dead = |s: &db::Media| {
                    if let Some(si) = &s.stream_info {
                        if let crate::stream::StreamDescriptor::Http { url, .. } = &si.descriptor {
                            if crate::stream::STREAM_LIVENESS_CACHE.get(url).is_some_and(|e| !e.alive) {
                                return false;
                            }
                        }
                    }
                    true
                };
                let specific_stream =
                    requested_id.filter(|&sid| sid != item_id && sid != media_id);
                if let Some(sid) = specific_stream {
                    sources
                        .into_iter()
                        .find(|s| s.id == sid)
                        .ok_or_else(|| anyhow::anyhow!("stream not found: {}", sid))
                } else if let Some(key) = device_key {
                    let saved = ctx
                        .store
                        .get::<Uuid>(&format!("pstream:{}:{}", item_id, key));
                    let by_pref = saved.and_then(|sid| {
                        sources
                            .iter()
                            .find(|s| s.id == *sid && is_not_known_dead(s))
                            .cloned()
                    });
                    by_pref
                        .or_else(|| {
                            sources
                                .iter()
                                .find(|s| is_not_known_dead(s))
                                .cloned()
                        })
                        .or_else(|| {
                            sources
                                .into_iter()
                                .next()
                        })
                        .ok_or_else(|| {
                            anyhow::anyhow!("no playable sources for {}", item_id)
                        })
                } else {
                    sources
                        .iter()
                        .find(|s| is_not_known_dead(s))
                        .cloned()
                        .or_else(|| {
                            sources
                                .into_iter()
                                .next()
                        })
                        .ok_or_else(|| {
                            anyhow::anyhow!("no playable sources for {}", item_id)
                        })
                }
            }
            _ => Ok(media),
        }
    }

    /// `streams` best first by the media source sort mode, or as given when
    /// there is no ranking context (or sorting is disabled).
    async fn ranked(
        &self,
        mut streams: Vec<db::Media>,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> Vec<db::Media> {
        if let Some(ranking) = ranking {
            Self::rank_media_sources(
                &self
                    .ctx
                    .db,
                &mut streams,
                ranking,
                prefs,
            )
            .await;
        }
        streams
    }

    async fn resolve_stream_group(
        &mut self,
        media: db::Media,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<()> {
        let gid = media.id;
        let gtitle = media
            .title
            .clone();
        let mut candidates = db::StreamGroup::streams_for(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
        )
        .await?;
        if candidates.is_empty() {
            return Err(anyhow::anyhow!("no streams available for group {}", gid));
        }
        let cascade = db::StreamGroup::streams_per_group_after(
            &self
                .ctx
                .db,
            &gid,
            &self.item_id,
        )
        .await
        .unwrap_or_default();
        // The group's own streams best first, then those of each later group,
        // ranked within their own group so the fallback still goes group by
        // group, in the admin's order.
        let mut candidates = self
            .ranked(candidates, ranking, prefs)
            .await;
        for later in cascade {
            candidates.extend(
                self.ranked(later, ranking, prefs)
                    .await,
            );
        }
        candidates.sort_by_key(|s| {
            s.stream_info
                .as_ref()
                .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
        });
        self.stream = Some(candidates[0].clone());
        self.group = Some((gid, gtitle, candidates));
        Ok(())
    }

    /// The concrete resolved stream. Panics if called before `resolve()`.
    pub fn candidate(&self) -> &db::Media {
        self.stream
            .as_ref()
            .expect("StreamService::load() must be called first")
    }

    /// The StreamGroup context, if the request was for a group.
    pub fn group(&self) -> Option<&(Uuid, String, Vec<db::Media>)> {
        self.group
            .as_ref()
    }

    /// UUID the client should see in `MediaSources[0].Id` and `TranscodingUrl MediaSourceId`.
    pub fn client_facing_id(&self) -> Uuid {
        self.group
            .as_ref()
            .map(|(gid, _, _)| *gid)
            .unwrap_or_else(|| {
                self.candidate()
                    .id
            })
    }

    /// UUID for `MediaSources[idx].Id`, using the probe-fallback effective stream.
    pub fn source_id_for(&self, effective: &db::Media) -> Uuid {
        self.group
            .as_ref()
            .map(|(gid, _, _)| *gid)
            .unwrap_or(effective.id)
    }

    /// Display name for `MediaSources[idx].Name`.
    pub fn source_name_for(&self, effective: &db::Media) -> String {
        self.group
            .as_ref()
            .map(|(_, t, _)| t.clone())
            .unwrap_or_else(|| {
                effective
                    .title
                    .clone()
            })
    }

    fn candidates(&self) -> &[db::Media] {
        self.group
            .as_ref()
            .map(|(_, _, c)| c.as_slice())
            .unwrap_or(&[])
    }

    /// Partition `self.streams` into candidate/probe lists and compute selection flags.
    pub(crate) fn select_streams(&self) -> StreamSelection {
        let all_streams = self
            .streams
            .clone();
        let item_id = self.item_id;
        let requested_id = self.requested_id;

        let specific_requested = self
            .group
            .is_some()
            || requested_id
                .map(|sid| {
                    sid != item_id
                        && all_streams
                            .iter()
                            .any(|s| s.id == sid)
                })
                .unwrap_or(false);

        if self
            .group
            .is_some()
        {
            return StreamSelection {
                candidates: vec![
                    self.candidate()
                        .clone(),
                ],
                probe_pool: self
                    .candidates()
                    .to_vec(),
                restrict_resolution: false,
                specific_requested: true,
            };
        }

        let mut probe_pool = all_streams.clone();

        let candidates = if specific_requested {
            let sid = requested_id.unwrap();
            all_streams
                .into_iter()
                .filter(|s| s.id == sid)
                .collect()
        } else {
            // No specific stream requested — either no ID at all, or
            // media_source_id == item_id (Android TV auto-play sends this
            // instead of omitting the field; specific_requested is already
            // false for it, so source[0].id still gets overridden to item_id
            // by the caller). Both cases mean the same thing: let capability
            // ranking pick the best version, not just whichever happened to
            // be first in DB order — that used to be special-cased to
            // truncate to `all_streams[0]` unranked, which raced ahead of
            // playback.rs's post-probe SourceRankingContext sort by leaving
            // it nothing else to rank.
            //
            // Return all versions for the selection UI. `probe_candidates`
            // real-probes the one PlaybackInfo will list first, since that
            // is the one auto-play plays. Probe fallback tries siblings best
            // filename quality first.
            probe_pool = quality_ordered_probe_pool(&all_streams);
            all_streams
        };

        StreamSelection {
            candidates,
            probe_pool,
            restrict_resolution: true,
            specific_requested,
        }
    }

    /// Puts `candidates` in the order PlaybackInfo lists them: addon order
    /// without `ranking`, else `rank_media_sources`. Also returns the
    /// subtitle-extraction flags ranking looked up.
    async fn rank_candidates(
        &self,
        mut candidates: Vec<db::Media>,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> (Vec<db::Media>, std::collections::HashMap<Uuid, bool>) {
        let extraction = match ranking {
            Some(ranking) => {
                Self::rank_media_sources_with_groups(
                    &self
                        .ctx
                        .db,
                    &mut candidates,
                    ranking,
                    prefs,
                    self.sort_groups,
                )
                .await
            }
            None => Default::default(),
        };
        (candidates, extraction)
    }

    /// Probe all stream candidates and return stamped results.
    ///
    /// Internally calls `select_streams()`, loads probe config, then invokes `probe_stream`
    /// for each candidate. Results come back in the order PlaybackInfo lists
    /// them (see `rank_candidates`; `ranking` is `None` for addon order).
    /// Without a specific request only the first one, the source auto-play
    /// plays, gets a real probe. Source ID/name/path/remux are stamped before
    /// returning so the handler only deals with playback-decision work.
    pub async fn probe_candidates(
        &self,
        ranking: Option<SourceRankingContext<'_>>,
        prefs: DefaultStreamPrefs<'_>,
    ) -> anyhow::Result<ProbedStreams> {
        let mut sel = self.select_streams();
        let (mut candidates, extraction) = self
            .rank_candidates(std::mem::take(&mut sel.candidates), ranking, prefs)
            .await;
        // Partition known-dead streams to the end so a dead candidate is never
        // chosen as the primary auto-play candidate.
        candidates.sort_by_key(|s| {
            s.stream_info
                .as_ref()
                .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
        });
        sel.candidates = candidates;
        let preferred_probe_id = if sel.specific_requested {
            None
        } else {
            sel.candidates
                .first()
                .map(|s| s.id)
        };

        let probe_cfg = db::Settings::get_config_or_default(
            &self
                .ctx
                .db,
        )
        .await;
        let dedup_subtitles = probe_cfg.deduplicate_subtitle_tracks.unwrap_or(true);
        let timeout = probe_cfg
            .probe_timeout_secs
            .unwrap_or(20) as u64;
        let timeout_p2p = probe_cfg
            .probe_timeout_p2p_secs
            .unwrap_or(60) as u64;
        let auto_next = probe_cfg
            .auto_next_stream_on_probe_fail
            .unwrap_or(true);
        let max_retries = probe_cfg
            .max_probe_fallback_streams
            .unwrap_or(3) as usize;
        let port = self
            .ctx
            .config
            .port;
        // Alias-aware: search and catalog ids resolve to a persisted item.
        let mut item =
            crate::services::MediaResolveService::resolve_item(self.item_id, &self.ctx)
                .await
                .ok()
                .flatten();
        if let Some(ref mut it) = item {
            it.grandparent(
                &self
                    .ctx
                    .db,
            )
            .await
            .ok();
        }

        // Fetch addon subtitles at most ONCE per PlaybackInfo — for the primary
        // candidate that will actually be probed/played (`preferred_probe_id`, or
        // the first candidate needing external subtitles). All other candidates
        // reuse `cached_external_subtitles` below instead of fanning out N
        // concurrent subtitle addon requests with per-release cache keys (which
        // stalled PlaybackInfo >1s and burned 7–14x Wyzie quota per play).
        // If a user explicitly selects an alternate source, `preferred_probe_id`
        // points to that source and fetches its release-specific subtitles.
        let dp_ref = ranking.and_then(|r| r.device_profile);
        let sub_langs = probe_cfg
            .subtitle_languages
            .clone()
            .unwrap_or_default();

        let primary_sub_candidate = sel
            .candidates
            .iter()
            .find(|stream| {
                let is_preferred = preferred_probe_id.map_or(true, |preferred| stream.id == preferred);
                if !is_preferred {
                    return false;
                }
                if dedup_subtitles {
                    if let Some(ref pd) = stream.probe_data {
                        if is_reusable_probe_cache(pd)
                            && has_matching_embedded_subtitles_for_profile(pd, &sub_langs, dp_ref)
                        {
                            tracing::debug!(
                                stream_id = %stream.id,
                                "Primary stream has matching embedded subtitles in DB cache; skipping external subtitle fetch"
                            );
                            return false;
                        }
                    }
                }
                true
            });

        let mut subtitle_fetches: std::collections::HashMap<
            Uuid,
            tokio::task::JoinHandle<Vec<crate::addons::SubtitleInfo>>,
        > = primary_sub_candidate
            .into_iter()
            .filter_map(|stream| {
                let mut media = item
                    .clone()
                    .filter(|it| !it.is_live())?;
                let ctx = self
                    .ctx
                    .clone();
                let user_id = self.user_id;
                let stream = stream.clone();
                Some((
                    stream.id,
                    tokio::spawn(async move {
                        Self::subtitles_for_stream(
                            &ctx, &mut media, &stream, false, user_id,
                        )
                        .await
                    }),
                ))
            })
            .collect();

        let mut results = Vec::with_capacity(
            sel.candidates
                .len(),
        );
        let mut cached_external_subtitles: Option<Vec<crate::addons::SubtitleInfo>> = None;
        for stream in sel
            .candidates
            .into_iter()
        {
            let url_opt = stream
                .stream_info
                .as_ref()
                .map(|si| {
                    si.descriptor
                        .server_input(stream.id, port)
                });
            // Ranking already ran on what was known before probing, so a probe
            // of any other candidate could not change the order — only the
            // one auto-play plays is probed. A stale H.264 result elsewhere
            // gets its refresh when a client requests that stream directly.
            let skip_probe =
                preferred_probe_id.is_some_and(|preferred| stream.id != preferred);
            let timeout_secs = if stream
                .stream_info
                .as_ref()
                .map_or(false, |si| si.is_p2p())
            {
                timeout_p2p
            } else {
                timeout
            };
            let probed = probe_stream(
                &stream,
                url_opt,
                skip_probe,
                timeout_secs,
                auto_next,
                max_retries,
                &sel.probe_pool,
                sel.restrict_resolution,
                port,
                &self
                    .ctx
                    .db,
                &self
                    .ctx
                    .store,
            )
            .await;
            let (mut source, effective_stream, outcome) = match probed {
                Ok(res) => res,
                Err(e) => {
                    tracing::warn!(
                        id = %stream.id,
                        error = ?e,
                        "probe failed for stream candidate; skipping to next candidate"
                    );
                    continue;
                }
            };
            let mut external_subtitles = match subtitle_fetches.remove(&stream.id) {
                Some(fetch) => {
                    let subs = fetch
                        .await
                        .unwrap_or_default();
                    if cached_external_subtitles.is_none() {
                        cached_external_subtitles = Some(subs.clone());
                    }
                    subs
                }
                None => cached_external_subtitles
                    .as_ref()
                    .cloned()
                    .unwrap_or_default(),
            };

            // Smart check:
            // 1. If external subtitles were NOT fetched, and the primary/probed source turns out
            //    to have NO matching embedded subtitles, fetch on demand (only if subtitle addons exist).
            //    Never stall PlaybackInfo on skipped alternate candidates when the primary already
            //    has embedded subtitles.
            if !skip_probe
                && external_subtitles.is_empty()
                && cached_external_subtitles.is_none()
                && self.ctx.addons.has_subtitle_addons()
                && !has_matching_embedded_subtitles_for_profile(&source, &sub_langs, dp_ref)
            {
                if let Some(mut media) = item
                    .clone()
                    .filter(|it| !it.is_live())
                {
                    tracing::info!(
                        id = %stream.id,
                        "Probed stream has no matching embedded subtitles; fetching external subtitles on demand"
                    );
                    let subs = Self::subtitles_for_stream(
                        &self.ctx,
                        &mut media,
                        &effective_stream,
                        false,
                        self.user_id,
                    )
                    .await;
                    cached_external_subtitles = Some(subs.clone());
                    external_subtitles = subs;
                } else {
                    cached_external_subtitles = Some(Vec::new());
                }
            } else if dedup_subtitles
                && !external_subtitles.is_empty()
                && has_matching_embedded_subtitles_for_profile(&source, &sub_langs, dp_ref)
            {
                // 2. If external subtitles were pre-fetched, but the probed source already contains
                //    native embedded subtitles, discard external subtitles to keep the menu clean!
                tracing::debug!(
                    id = %stream.id,
                    "Probed stream contains native embedded subtitles; discarding redundant external subtitles"
                );
                external_subtitles.clear();
            } else if effective_stream.id != stream.id
                && subtitle_query_for(&effective_stream) != subtitle_query_for(&stream)
            {
                // The probe failed over to another release, whose subtitles are
                // for a different file than the ones just fetched.
                if let Some(mut media) = item
                    .clone()
                    .filter(|it| !it.is_live())
                {
                    external_subtitles = Self::subtitles_for_stream(
                        &self.ctx,
                        &mut media,
                        &effective_stream,
                        false,
                        self.user_id,
                    )
                    .await;
                }
            }

            // Use the StreamGroup UUID when this candidate is a group representative
            // (group_id is set by filter_sources). This ensures the client sends back
            // the stable group UUID, not a stream UUID that can change after a refresh.
            let (cid, name) = if let Some(gid) = stream.group_id {
                (
                    gid,
                    stream
                        .title
                        .clone(),
                )
            } else {
                (
                    self.source_id_for(&effective_stream),
                    self.source_name_for(&effective_stream),
                )
            };
            source.id = cid;
            source.e_tag = cid;
            source.name = Some(name);
            source.has_segments = true;
            // Include the release filename's stem when available (same
            // convention as MediaSourceInfo::from(db::Media) in
            // conversions.rs) so clients that surface `Path` as a display
            // field show the real release name instead of a bare UUID.
            // This path previously always dropped it, even when the addon
            // supplied behaviorHints.filename and it was sitting right
            // there in effective_stream.stream_info.
            let stem = effective_stream
                .stream_info
                .as_ref()
                .and_then(|si| {
                    si.filename
                        .as_deref()
                })
                .and_then(|f| {
                    std::path::Path::new(f)
                        .file_stem()
                        .and_then(|s| s.to_str())
                });
            source.path = Some(match stem {
                Some(s) => format!("/remux/{}/{}", effective_stream.id, s),
                None => format!("/remux/{}", effective_stream.id),
            });
            source.is_remote = false;
            // Re-apply binge-group headers — ffmpeg probing produces a fresh
            // MediaSourceInfo and would otherwise drop provider hints. Must
            // preserve whatever probe_source tag probe_stream() already set
            // (Ffprobe from a real probe, or carried over from cached data) —
            // a blanket ..Default::default() here would silently erase it.
            let probe_source = source
                .remux
                .as_ref()
                .and_then(|r| r.source);
            source.remux = Some(api::MediaSourceRemuxInfo {
                provider_info: effective_stream
                    .stream_info
                    .as_ref()
                    .and_then(|si| si.to_public_json()),
                source: probe_source,
            });

            let remuxdb_enabled = probe_cfg
                .remuxdb_enabled
                .unwrap_or(true);
            let is_remuxdb_kind = item
                .as_ref()
                .map_or(false, |it| {
                    matches!(it.kind, db::MediaKind::Movie | db::MediaKind::Episode)
                });
            let item_runtime = item
                .as_ref()
                .and_then(|it| it.runtime);
            if outcome == ProbeOutcome::Cached {
                debug!(id = %effective_stream.id, "remuxdb: skipping (cached probe or filename guess)");
            } else if !remuxdb_enabled {
                debug!(id = %effective_stream.id, "remuxdb: skipping (disabled)");
            } else if !is_remuxdb_kind {
                debug!(id = %effective_stream.id, kind = ?item.as_ref().map(|it| &it.kind), "remuxdb: skipping (not movie/episode)");
            } else if source.is_filename_guess() {
                debug!(id = %effective_stream.id, "remuxdb: skipping (filename guess, not a real probe)");
            } else if effective_stream
                .stream_info
                .as_ref()
                .is_some_and(|si| si.is_other_file(source.size))
            {
                debug!(id = %effective_stream.id, "remuxdb: skipping (probed file is not the listed release)");
            } else if implausible_runtime(item_runtime, source.run_time_ticks) {
                debug!(id = %effective_stream.id, runtime_secs = ?item_runtime, probed_ticks = ?source.run_time_ticks, "remuxdb: skipping (probed duration implausible for the item)");
            } else if let Some(url) = self
                .ctx
                .config
                .remuxdb_url
                .clone()
            {
                match media_info_from_probe(&source, &effective_stream, item.as_ref()) {
                    Ok(mi) => {
                        if mi.tracks.is_empty() {
                            debug!(id = %effective_stream.id, "remuxdb: skipping submission: no tracks extracted from probe");
                        } else {
                            debug!(id = %effective_stream.id, url = %crate::playback::probe::redact_url(&url), "remuxdb: submitting mediainfo");
                            let token = probe_cfg
                                .remuxdb_token
                                .clone();
                            tokio::spawn(mi.submit(url, token));
                        }
                    }
                    Err(reason) => {
                        warn!(id = %effective_stream.id, reason, "remuxdb: skipping submission");
                    }
                }
            }

            let allow_subtitle_extraction = match extraction.get(&effective_stream.id) {
                Some(allow) => *allow,
                None => {
                    effective_stream
                        .allows_subtitle_extraction(
                            &self
                                .ctx
                                .db,
                        )
                        .await
                }
            };
            results.push(ProbeResult {
                source,
                stream,
                effective_stream,
                allow_subtitle_extraction,
                external_subtitles,
            });
        }

        Ok(ProbedStreams {
            results,
            specific_requested: sel.specific_requested,
        })
    }

    /// Remember which stream a PlaybackInfo answer told the client to play,
    /// after probe fallback and ordering. Clients may request the item ID
    /// (auto-play: PlaybackInfo rewrites `MediaSources[0].Id` to it), a
    /// stream-group ID, or the originally selected stream ID even after
    /// PlaybackInfo returned a fallback. Keying by the play session and that
    /// requested ID makes every playback endpoint serve the stream whose media
    /// info was returned to the client.
    ///
    /// `stream_id` is the candidate as listed; `effective_stream_id` is the
    /// stream probed for it (they differ after a probe fallback).
    pub fn save_selected_stream(
        &self,
        play_session_id: &str,
        device_id: &str,
        specific_requested: bool,
        stream_id: Uuid,
        effective_stream_id: Uuid,
    ) {
        let source_id = match &self.group {
            Some((gid, _, _)) => *gid,
            None if specific_requested => self
                .requested_id
                .unwrap_or(self.item_id),
            None => self.item_id,
        };
        self.ctx
            .store
            .save(
                Self::selected_stream_key(play_session_id, source_id),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
        // A client continuing playback (audio switch) asks again by item id,
        // so the release must be findable under it as well as under the
        // release id the answer carried.
        if self
            .group
            .is_none()
            && source_id != self.item_id
        {
            self.ctx
                .store
                .save(
                    Self::selected_stream_key(play_session_id, self.item_id),
                    effective_stream_id,
                    std::time::Duration::from_secs(24 * 3600),
                );
        }
        // Infuse's direct stream URL has MediaSourceId but no PlaySessionId or
        // DeviceId query parameter, and subtitle downloads carry no
        // PlaySessionId either. Keep a mapping for those requests too, keyed
        // by the device its access token belongs to, for as long as a
        // playback can run; the next PlaybackInfo replaces it. Deduped: for a
        // specific-stream request, source_id and the listed candidate's own id
        // are frequently identical.
        let device_source_ids: std::collections::HashSet<Uuid> = [source_id, stream_id]
            .into_iter()
            .collect();
        for device_source_id in device_source_ids {
            Self::save_device_selection(
                &self.ctx,
                device_id,
                self.item_id,
                device_source_id,
                effective_stream_id,
            );
        }
        self.ctx
            .store
            .save(
                format!("pstream:{}:{}", self.item_id, device_id),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// The device-keyed mapping for `source_id`; see `save_selected_stream`.
    /// Also used for the source ids PlaybackInfo puts in subtitle URLs, which
    /// may differ from the ones above and must not keep an older selection.
    pub fn save_device_selection(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        source_id: Uuid,
        effective_stream_id: Uuid,
    ) {
        ctx.store
            .save(
                Self::device_selected_stream_key(device_id, item_id, source_id),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// Records stream selection for both play session and device.
    pub fn record_stream_selection(
        ctx: &AppContext,
        device_id: Option<&str>,
        item_id: Uuid,
        source_id: Uuid,
        effective_stream_id: Uuid,
        play_session_id: Option<&str>,
    ) {
        if let Some(psid) = play_session_id {
            ctx.store.save(
                Self::selected_stream_key(psid, source_id),
                effective_stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
        }
        if let Some(dev_id) = device_id {
            Self::save_device_selection(ctx, dev_id, item_id, source_id, effective_stream_id);
            Self::save_device_selection(ctx, dev_id, item_id, item_id, effective_stream_id);
        }
    }

    /// The stream PlaybackInfo selected when it answered `play_session_id`
    /// with `source_id` (item, group, or stream ID), if any.
    pub fn selected_stream_for(
        ctx: &AppContext,
        play_session_id: &str,
        source_id: Uuid,
    ) -> Option<Uuid> {
        ctx.store
            .get::<Uuid>(Self::selected_stream_key(play_session_id, source_id))
            .map(|id| *id)
    }

    /// The release played by `play_session_id` for `item_id` / `media_source_id`, if known.
    pub fn played_release(
        ctx: &AppContext,
        play_session_id: &str,
        item_id: Uuid,
        media_source_id: Option<&str>,
    ) -> Option<Uuid> {
        Self::selected_stream_for(ctx, play_session_id, item_id).or_else(|| {
            let source = media_source_id.and_then(|id| Uuid::parse_str(id).ok())?;
            Self::selected_stream_for(ctx, play_session_id, source).or(Some(source))
        })
    }

    /// Fallback for clients that omit PlaySessionId from the stream URL.
    /// Scoped by device, not user: two devices of one user can call
    /// PlaybackInfo for the same item with different capabilities, and each
    /// must get its own selection. A device belongs to one user, so this
    /// also never answers another user's request.
    pub fn device_selected_stream_for(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        source_id: Uuid,
    ) -> Option<Uuid> {
        ctx.store
            .get::<Uuid>(Self::device_selected_stream_key(
                device_id, item_id, source_id,
            ))
            .map(|id| *id)
    }

    /// The stream a playback request for `item_id` / `media_source_id` must
    /// serve, as selected by the PlaybackInfo that answered it: looked up by
    /// play session when the request carries one, otherwise by the requesting
    /// device's recent request. A request with a PlaySessionId PlaybackInfo
    /// never answered for this source resolves on its own terms — a recent
    /// selection from an earlier session must not override it.
    pub fn selected_stream_id(
        ctx: &AppContext,
        device_id: Option<&str>,
        item_id: Uuid,
        media_source_id: Option<Uuid>,
        play_session_id: Option<&str>,
    ) -> Option<Uuid> {
        let source_id = media_source_id.unwrap_or(item_id);
        match play_session_id {
            Some(psid) => Self::selected_stream_for(ctx, psid, source_id),
            None => device_id.and_then(|device_id| {
                Self::device_selected_stream_for(ctx, device_id, item_id, source_id)
            }),
        }
    }

    /// Remember the audio/subtitle language the user just switched to, so the
    /// next play (of any release or title) starts with it. Only an explicit
    /// change counts: a report that merely repeats the track the session
    /// started on, or names one for the first time, may be the server's own
    /// default echoed back and must not turn into the user's choice.
    pub async fn remember_track_choice(
        ctx: &AppContext,
        user: &db::User,
        before: &crate::playback_session::PlaybackSession,
        report: &api::PlaybackInfo,
    ) {
        let cfg = user
            .configuration
            .as_ref()
            .map(|c| {
                c.0.clone()
            })
            .unwrap_or_default();
        let changed =
            |before: Option<i32>, reported: Option<i32>| match (before, reported) {
                (Some(before), Some(reported)) if before != reported => Some(reported),
                _ => None,
            };
        let audio = changed(before.audio_stream_index, report.audio_stream_index)
            .filter(|_| cfg.remember_audio_selections)
            .filter(|index| *index >= 0);
        let subtitle =
            changed(before.subtitle_stream_index, report.subtitle_stream_index)
                .filter(|_| cfg.remember_subtitle_selections);
        if audio.is_none() && subtitle.is_none() {
            return;
        }
        let item_id = if report
            .item_id
            .is_nil()
        {
            before.item_id
        } else {
            report.item_id
        };
        let psid = &before.play_session_id;
        let audio_lang = match audio {
            Some(index) => {
                Self::track_language(
                    ctx,
                    psid,
                    item_id,
                    before
                        .media_source_id
                        .as_deref(),
                    index,
                    api::MediaStreamType::Audio,
                )
                .await
            }
            None => None,
        };
        let subtitle_choice = match subtitle {
            Some(index) if index < 0 => {
                Some(remux_sdks::remux::RememberedSubtitle::Off)
            }
            Some(index) => Self::track_language(
                ctx,
                psid,
                item_id,
                before
                    .media_source_id
                    .as_deref(),
                index,
                api::MediaStreamType::Subtitle,
            )
            .await
            .map(remux_sdks::remux::RememberedSubtitle::Language),
            None => None,
        };
        let Ok(Some(media)) = db::Media::get_by_id(&ctx.db, &item_id).await else {
            return;
        };
        if let Err(err) = db::UserMediaState::remember_languages(
            &ctx.db,
            user,
            &media,
            audio_lang.as_deref(),
            subtitle_choice.as_ref(),
        )
        .await
        {
            tracing::warn!(%err, "failed to remember the chosen track language");
        }
    }

    /// Remember the tracks PlaybackInfo advertised for `play_session_id`, with
    /// the language of each. Addon and sidecar subtitles are added after the
    /// probe, so their indexes exist nowhere else.
    pub fn save_advertised_tracks(
        ctx: &AppContext,
        play_session_id: &str,
        streams: &[api::MediaStream],
    ) {
        let tracks: Vec<AdvertisedTrack> = streams
            .iter()
            .filter_map(|s| {
                Some(AdvertisedTrack {
                    index: s.index,
                    kind: s
                        .type_
                        .clone()?,
                    language: s
                        .language
                        .clone(),
                })
            })
            .collect();
        ctx.store
            .save(
                format!("ptracks:{play_session_id}"),
                tracks,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// Two-letter language of track `index` in what `play_session_id` was
    /// told, if it has one.
    async fn track_language(
        ctx: &AppContext,
        play_session_id: &str,
        item_id: Uuid,
        media_source_id: Option<&str>,
        index: i32,
        kind: api::MediaStreamType,
    ) -> Option<String> {
        let index = i64::from(index);
        if let Some(tracks) = ctx
            .store
            .get::<Vec<AdvertisedTrack>>(format!("ptracks:{play_session_id}"))
        {
            return tracks
                .iter()
                .find(|t| t.index == index && t.kind == kind)?
                .language
                .as_deref()
                .and_then(remux_sdks::remux::lang_to_two_letter);
        }
        // No PlaybackInfo answered this session (a client that skipped it):
        // the probed release is the best there is.
        let release = Self::selected_stream_for(ctx, play_session_id, item_id)
            .or_else(|| {
                let source = media_source_id.and_then(|id| Uuid::parse_str(id).ok())?;
                Self::selected_stream_for(ctx, play_session_id, source).or(Some(source))
            })?;
        let release = db::Media::get_by_id(&ctx.db, &release)
            .await
            .ok()??;
        let language = release
            .probe_data?
            .media_streams
            .into_iter()
            .find(|s| s.type_ == Some(kind.clone()) && s.index == index)?
            .language?;
        remux_sdks::remux::lang_to_two_letter(&language)
    }

    /// The release `device_id` is playing for `item_id` right now, when a
    /// PlaybackInfo for that item should stay on it.
    ///
    /// Auto-play answers stamp the first source's id with the item id, so a
    /// client that changes audio track or restarts mid-playback asks again with
    /// `MediaSourceId == item_id`. Ranking the releases anew would pick another
    /// release whenever the requested track index favours it, and the index
    /// (valid for the old release only) would then land on the wrong language.
    /// A request that names a specific source is never overridden, and neither
    /// is one for an item the device is not playing, or whose session went
    /// quiet (a client that died without reporting a stop): a fresh play ranks
    /// anew.
    pub fn running_release(
        ctx: &AppContext,
        device_id: &str,
        item_id: Uuid,
        requested: Option<Uuid>,
    ) -> Option<Uuid> {
        if requested.is_some_and(|id| id != item_id) {
            return None;
        }
        let running = ctx
            .sessions
            .get_by_device(device_id)
            .filter(|session| session.item_id == item_id)
            .filter(|session| {
                chrono::Utc::now() - session.last_activity < RUNNING_RELEASE_WINDOW
            })?;
        Self::selected_stream_for(ctx, &running.play_session_id, item_id)
    }

    fn device_selected_stream_key(
        device_id: &str,
        item_id: Uuid,
        source_id: Uuid,
    ) -> String {
        format!("pstream:device:{device_id}:{item_id}:{source_id}")
    }

    fn selected_stream_key(play_session_id: &str, source_id: Uuid) -> String {
        format!("pstream:psid:{play_session_id}:{source_id}")
    }

    /// Persist the resolved stream UUID in the device-preference store (24 h TTL).
    /// Also records the group→item association so /Items/{group_uuid} can redirect
    /// to the correct content item without a DB scan.
    /// No-op when this was not a group request.
    pub fn save_preference(&self, device_key: &str) {
        if let Some(candidate) = self.stream.as_ref() {
            self.save_preference_for_stream(device_key, candidate.id);
        }
        if let Some((gid, _, _)) = &self.group {
            if let Some(uid) = self.user_id {
                Self::save_group_item(
                    &self
                        .ctx
                        .store,
                    uid,
                    *gid,
                    self.item_id,
                );
            }
        }
    }

    pub fn save_preference_for_stream(&self, device_key: &str, stream_id: Uuid) {
        self.ctx
            .store
            .save(
                format!("pstream:{}:{}", self.item_id, device_key),
                stream_id,
                std::time::Duration::from_secs(24 * 3600),
            );
    }

    /// Record that `group_id` (a stream group UUID) belongs to `item_id` for the given user.
    ///
    /// Keyed per-user to avoid collisions when the same global group appears across multiple
    /// media items. Used by `/Items/{group_uuid}` to redirect back to the owning content item.
    /// TTL is 7 days — long enough to survive normal browsing sessions.
    pub fn save_group_item(
        store: &remux_utils::Store,
        user_id: Uuid,
        group_id: Uuid,
        item_id: Uuid,
    ) {
        store.save(
            format!("gitem:{}:{}", user_id, group_id),
            item_id,
            std::time::Duration::from_secs(7 * 24 * 3600),
        );
    }

    /// Look up the content item that owns `group_id` for `user_id`.
    ///
    /// Returns `None` when the user has not yet browsed an item that carries this stream group,
    /// or the mapping has expired. Callers should surface a 404 in that case.
    pub fn get_group_item(
        store: &remux_utils::Store,
        user_id: Uuid,
        group_id: Uuid,
    ) -> Option<Uuid> {
        store
            .get::<Uuid>(format!("gitem:{}:{}", user_id, group_id))
            .map(|id| *id)
    }
    /// Resolves Candidate #1 for auto-play, matching the order PlaybackInfo presents to clients.
    ///
    /// Respects the user's last-active device profile, saved stream preferences (pstream),
    /// subtitle configuration, and partitions known-dead streams to the end.
    pub async fn resolve_primary_candidate(&self) -> anyhow::Result<(Option<db::Media>, StreamSelection)> {
        let mut sel = self.select_streams();

        let probe_cfg = db::Settings::get_config_or_default(&self.ctx.db).await;
        let sort_mode = probe_cfg.sort_media_sources.unwrap_or_default();

        let (last_device, user) = if let Some(uid) = self.user_id {
            let dev = db::auth::Device::get_last_active_for_user(&self.ctx.db, uid).await.ok().flatten();
            let u = db::User::get_by_id(&self.ctx.db, &uid).await.ok().flatten();
            (dev, u)
        } else {
            (None, None)
        };

        let saved_pref = if let Some(ref device) = last_device {
            self.ctx.store.get::<Uuid>(&format!("pstream:{}:{}", self.item_id, device.id))
        } else {
            None
        };

        if sort_mode != remux_sdks::remux::SortMediaSourcesMode::Disabled && sel.candidates.len() > 1 {
            let encoding_cfg = db::Settings::get_encoding_config(&self.ctx.db).await.unwrap_or_default();
            let subtitle_mode = encoding_cfg.subtitle_mode.unwrap_or_default();

            let (device_profile, is_4k) = if let Some(ref device) = last_device {
                let dp = crate::jellyfin_client::merge_device_profile_subtitles(device, device.parsed_device_profile());
                let is_4k = device.is_4k_capable == Some(true);
                (dp, is_4k)
            } else {
                (None, true)
            };

            let user_cfg = user
                .as_ref()
                .and_then(|u| u.configuration.as_ref())
                .map(|c| c.0.clone())
                .unwrap_or_default();

            let (saved_audio, saved_subtitle, saved_languages) = if let Some(uid) = self.user_id {
                crate::api::playback::load_saved_selections(&self.ctx.db, &uid, &self.item_id).await
            } else {
                (None, None, Default::default())
            };

            let ranking_prefs = DefaultStreamPrefs {
                user_cfg: &user_cfg,
                server_metadata_language: probe_cfg.preferred_metadata_language.as_deref(),
                original_language: None,
                requested_audio: None,
                requested_subtitle: None,
                remembered_audio: saved_audio,
                remembered_subtitle: saved_subtitle,
                remembered_languages: &saved_languages,
            };

            let ranking = Some(crate::device_profile::SourceRankingContext {
                mode: sort_mode,
                device_profile: device_profile.as_ref(),
                is_4k_capable: is_4k,
                subtitle_mode,
                explicit_subtitle_index: None,
                max_bitrate: device_profile.as_ref().and_then(|p| p.max_streaming_bitrate),
            });

            let (ranked, _) = self
                .rank_candidates(std::mem::take(&mut sel.candidates), ranking, ranking_prefs)
                .await;
            sel.candidates = ranked;
        }

        sel.candidates.sort_by_key(|s| {
            s.stream_info
                .as_ref()
                .map_or(0, |si| if si.descriptor.is_known_dead() { 1 } else { 0 })
        });

        let primary = if let Some(pref_id) = saved_pref {
            sel.candidates
                .iter()
                .find(|s| {
                    s.id == *pref_id
                        && !s
                            .stream_info
                            .as_ref()
                            .is_some_and(|si| si.descriptor.is_known_dead())
                })
                .cloned()
                .or_else(|| sel.candidates.first().cloned())
        } else {
            sel.candidates.first().cloned()
        };

        Ok((primary, sel))
    }

    /// Pre-emptively probe only the primary candidate (Candidate #1).
    /// Skips probing if Candidate #1 is already cached with reusable probe data.
    /// Does not probe or rewrite any other candidates.
    pub async fn probe_primary_candidate(&self, foreground: bool) -> anyhow::Result<Option<Uuid>> {
        let (Some(stream), sel) = self.resolve_primary_candidate().await? else {
            return Ok(None);
        };

        let prewarm_priority = if foreground {
            crate::fast_start::PrewarmPriority::High
        } else {
            crate::fast_start::PrewarmPriority::Low
        };

        if let Some(cached) = &stream.probe_data {
            if is_reusable_probe_cache(cached) {
                tracing::info!(
                    item = %self.item_id,
                    stream = %stream.id,
                    allow_ram_prewarm = crate::fast_start::allow_fast_start_prewarm(),
                    "Candidate #1 already has reusable probe data; pre-warming liveness & fast-start in parallel"
                );
                if crate::fast_start::allow_fast_start_prewarm() {
                    if let Some(si) = &stream.stream_info {
                        if !si.descriptor.is_known_dead() {
                            if let crate::stream::StreamDescriptor::Http { url, request_headers, .. } = &si.descriptor {
                                let url_clone = url.clone();
                                let headers_clone = request_headers.clone();
                                let item_id = self.item_id;
                                let user_id = self.user_id;
                                let db_pool = self.ctx.db.clone();
                                let has_probed_dims = cached
                                    .media_streams
                                    .iter()
                                    .any(|s| s.width.unwrap_or(0) > 0 || s.height.unwrap_or(0) > 0);
                                let is_4k = if has_probed_dims {
                                    Some(cached.media_streams.iter().any(|s| {
                                        s.width.unwrap_or(0) >= 2160 || s.height.unwrap_or(0) >= 2160
                                    }))
                                } else {
                                    crate::fast_start::stream_info_is_4k_hint(si)
                                };
                                let stream_size = si.size.map(|s| s as u64);
                                let prewarm_notify_guard =
                                    crate::fast_start::register_active_prewarm_notify(url);
                                tokio::spawn(async move {
                                    let _prewarm_notify_guard = prewarm_notify_guard;
                                    let resume_pos = crate::fast_start::lookup_resume_position(&db_pool, user_id, Some(item_id)).await;
                                    let head_size = if resume_pos.is_some() {
                                        crate::fast_start::calculate_fast_start_resume_head_size(
                                            &url_clone,
                                            stream_size,
                                            is_4k,
                                        )
                                    } else {
                                        crate::fast_start::calculate_fast_start_head_size(
                                            &url_clone,
                                            stream_size,
                                            is_4k,
                                        )
                                    };
                                    crate::fast_start::prewarm_fast_start(
                                        Some(item_id),
                                        &url_clone,
                                        &headers_clone,
                                        prewarm_priority,
                                        Some(head_size),
                                        resume_pos,
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                }
                let is_alive = if let Some(si) = &stream.stream_info {
                    if si.descriptor.is_liveness_expiring_soon() {
                        si.descriptor.refresh_liveness().await
                    } else {
                        si.descriptor.is_alive().await
                    }
                } else {
                    true
                };
                if is_alive {
                    return Ok(Some(stream.id));
                }
            }
        }
        let probe_cfg = db::Settings::get_config_or_default(&self.ctx.db).await;
        let timeout = probe_cfg.probe_timeout_secs.unwrap_or(20) as u64;
        let timeout_p2p = probe_cfg.probe_timeout_p2p_secs.unwrap_or(60) as u64;
        let auto_next = probe_cfg.auto_next_stream_on_probe_fail.unwrap_or(true);
        let max_retries = probe_cfg.max_probe_fallback_streams.unwrap_or(3) as usize;
        let port = self.ctx.config.port;

        let url_opt = stream
            .stream_info
            .as_ref()
            .map(|si| si.descriptor.server_input(stream.id, port));

        let timeout_secs = if stream
            .stream_info
            .as_ref()
            .map_or(false, |si| si.is_p2p())
        {
            timeout_p2p
        } else {
            timeout
        };

        let prewarm_priority = if foreground {
            crate::fast_start::PrewarmPriority::High
        } else {
            crate::fast_start::PrewarmPriority::Low
        };

        // Start Fast-Start RAM pre-warm for Candidate #1 in parallel with ffprobe (LAN only).
        if crate::fast_start::allow_fast_start_prewarm() {
            if let Some(si) = &stream.stream_info {
                if !si.descriptor.is_known_dead() {
                    if let crate::stream::StreamDescriptor::Http { url, request_headers, .. } = &si.descriptor {
                        let url_clone = url.clone();
                        let headers_clone = request_headers.clone();
                        let item_id = self.item_id;
                        let user_id = self.user_id;
                        let db_pool = self.ctx.db.clone();
                        let head_size = crate::fast_start::calculate_fast_start_head_size(
                            url,
                            si.size.map(|s| s as u64),
                            crate::fast_start::stream_info_is_4k_hint(si),
                        );
                        tokio::spawn(async move {
                            let resume_pos = crate::fast_start::lookup_resume_position(&db_pool, user_id, Some(item_id)).await;
                            crate::fast_start::prewarm_fast_start(
                                Some(item_id),
                                &url_clone,
                                &headers_clone,
                                prewarm_priority,
                                Some(head_size),
                                resume_pos,
                            )
                            .await;
                        });
                    }
                }
            }
        }

        tracing::info!(item = %self.item_id, stream = %stream.id, "probing Candidate #1 preemptively");
        let (_info, effective, _outcome) = probe_stream(
            &stream,
            url_opt,
            false,
            timeout_secs,
            auto_next,
            max_retries,
            &sel.probe_pool,
            sel.restrict_resolution,
            port,
            &self.ctx.db,
            &self.ctx.store,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;

        tracing::info!(item = %self.item_id, effective = %effective.id, "preemptive probe of Candidate #1 completed");
        if effective.id != stream.id && crate::fast_start::allow_fast_start_prewarm() {
            if let Some(si) = &effective.stream_info {
                if let crate::stream::StreamDescriptor::Http { url, request_headers, .. } = &si.descriptor {
                    let url_clone = url.clone();
                    let headers_clone = request_headers.clone();
                    let item_id = self.item_id;
                    let user_id = self.user_id;
                    let db_pool = self.ctx.db.clone();
                    let head_size = crate::fast_start::calculate_fast_start_head_size(
                        &url,
                        si.size.map(|s| s as u64),
                        crate::fast_start::stream_info_is_4k_hint(si),
                    );
                    tokio::spawn(async move {
                        let resume_pos = crate::fast_start::lookup_resume_position(&db_pool, user_id, Some(item_id)).await;
                        crate::fast_start::prewarm_fast_start(
                            Some(item_id),
                            &url_clone,
                            &headers_clone,
                            prewarm_priority,
                            Some(head_size),
                            resume_pos,
                        )
                        .await;
                    });
                }
            }
        }
        Ok(Some(effective.id))
    }
}

pub(crate) static QUEUED_PROBES: std::sync::LazyLock<dashmap::DashSet<Uuid>> =
    std::sync::LazyLock::new(dashmap::DashSet::new);
pub(crate) static PREEMPTIVE_PROBES_DISPATCHED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static ACTIVE_PROBES: std::sync::LazyLock<
    dashmap::DashMap<Uuid, tokio::sync::watch::Receiver<bool>>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);
static PREEMPTIVE_SEMAPHORE: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(3));
static FOREGROUND_PREEMPTIVE_SEMAPHORE: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(4));
static RECENT_PREEMPTIVE_PROBES: std::sync::LazyLock<
    dashmap::DashMap<(Uuid, Option<Uuid>), (std::time::Instant, bool)>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);
const PREEMPTIVE_PROBE_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(30);
const PREEMPTIVE_PROBE_WARM_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(300);

fn record_recent_preemptive_probe(item_id: Uuid, user_id: Option<Uuid>, ram_warmed: bool) {
    let now = std::time::Instant::now();
    if RECENT_PREEMPTIVE_PROBES.len() > 512 {
        RECENT_PREEMPTIVE_PROBES.retain(|_, (ts, _)| {
            now.saturating_duration_since(*ts) < std::time::Duration::from_secs(300)
        });
    }
    let key = (item_id, user_id);
    let effective_ram_warmed = ram_warmed
        || RECENT_PREEMPTIVE_PROBES.get(&key).is_some_and(|e| {
            e.1 && (e.0.elapsed() < PREEMPTIVE_PROBE_COOLDOWN
                || crate::fast_start::is_item_cached_and_fresh(
                    item_id,
                    PREEMPTIVE_PROBE_WARM_COOLDOWN,
                ))
        });
    RECENT_PREEMPTIVE_PROBES.insert(key, (now, effective_ram_warmed));
}

/// Clears any 30s preemptive-probe cooldown for `item_id` (e.g. on mid-way playback stop)
/// so a resume-buffer refresh at the new stop position is never silently dropped.
pub fn clear_recent_preemptive_probe(item_id: Uuid) {
    RECENT_PREEMPTIVE_PROBES.retain(|(id, _), _| *id != item_id);
}

#[cfg(test)]
pub(crate) fn recent_preemptive_probe_entry(
    item_id: Uuid,
    user_id: Option<Uuid>,
) -> Option<(std::time::Instant, bool)> {
    RECENT_PREEMPTIVE_PROBES
        .get(&(item_id, user_id))
        .map(|e| *e)
}

/// If a preemptive probe is actively executing (holding a worker permit) for `item_id`,
/// await its completion up to 3 seconds so foreground PlaybackInfo coalesces with it.
/// If the probe is merely waiting in the queue (or not scheduled), returns immediately (0ms).
pub async fn await_in_flight_probe(item_id: Uuid) -> bool {
    let rx = ACTIVE_PROBES.get(&item_id).map(|e| e.value().clone());
    if let Some(mut rx) = rx {
        if *rx.borrow() {
            return true;
        }
        tracing::info!(%item_id, "foreground request awaiting actively running probe");
        let start = std::time::Instant::now();
        match tokio::time::timeout(std::time::Duration::from_millis(3000), rx.wait_for(|&v| v)).await {
            Ok(Ok(_)) | Ok(Err(_)) => {
                tracing::info!(%item_id, elapsed = ?start.elapsed(), "active probe finished, coalesced");
                true
            }
            Err(_) => {
                tracing::warn!(%item_id, elapsed = ?start.elapsed(), "timed out waiting for active probe, falling through");
                false
            }
        }
    } else {
        false
    }
}

/// Options controlling how a preemptive probe executes.
#[derive(Debug, Clone, Copy)]
pub struct PreemptiveProbeOpts {
    /// Bypass liveness cache TTL and unconditionally refresh upstream CDN redirect tokens.
    pub force_refresh_liveness: bool,
    /// User-initiated detail-page open (`GET /Items/{id}`, `GET /Shows/{id}/Episodes`,
    /// single-series `GET /Shows/NextUp?seriesId=...`): runs on the dedicated foreground
    /// semaphore lane so it never queues behind background Home-Screen pre-warms, and uses
    /// `PrewarmPriority::High` for LAN RAM buffering.
    pub foreground: bool,
    /// Whether to download initial head/tail/resume bytes into local RAM.
    /// `true` for LAN clients; `false` for remote WAN / browser clients (which bypass local RAM
    /// and 307-redirect straight to CDN, so they only need stream discovery + 8-byte CDN liveness).
    pub allow_ram_prewarm: bool,
    /// Warm only from streams already persisted in SQLite without calling upstream stream addons.
    /// Used by startup boot warm-up so `remux` never races `aiostreams` on host reboot.
    pub skip_addon_refresh: bool,
}

impl Default for PreemptiveProbeOpts {
    fn default() -> Self {
        Self {
            force_refresh_liveness: false,
            foreground: false,
            allow_ram_prewarm: true,
            skip_addon_refresh: false,
        }
    }
}

/// Spawns a background task to pre-emptively probe the primary stream candidate
/// for the given Movie or Episode item.
pub fn spawn_preemptive_probe(
    ctx: &crate::AppContext,
    item_id: Uuid,
    user_id: Option<Uuid>,
) {
    spawn_preemptive_probe_with_opts(ctx, item_id, user_id, PreemptiveProbeOpts::default());
}

/// Spawns a background task to pre-emptively probe the primary stream candidate,
/// optionally forcing an unconditional refresh of upstream HTTP CDN liveness tokens.
pub fn spawn_preemptive_probe_opts(
    ctx: &crate::AppContext,
    item_id: Uuid,
    user_id: Option<Uuid>,
    force_refresh_liveness: bool,
) {
    spawn_preemptive_probe_with_opts(
        ctx,
        item_id,
        user_id,
        PreemptiveProbeOpts {
            force_refresh_liveness,
            ..Default::default()
        },
    );
}

/// Spawns a preemptive probe task with explicit priority lane and RAM pre-warm controls.
pub fn spawn_preemptive_probe_with_opts(
    ctx: &crate::AppContext,
    item_id: Uuid,
    user_id: Option<Uuid>,
    opts: PreemptiveProbeOpts,
) {
    let force_refresh_liveness = opts.force_refresh_liveness;
    if crate::stream::is_preemptive_probe_circuit_broken() {
        tracing::debug!(%item_id, "preemptive probe skipped: circuit breaker active due to upstream rate limit or outage");
        return;
    }
    if !force_refresh_liveness {
        if let Some(entry) = RECENT_PREEMPTIVE_PROBES.get(&(item_id, user_id)) {
            let (last_ok, ram_warmed) = *entry;
            let needs_ram_upgrade = opts.allow_ram_prewarm && !ram_warmed;
            let cooldown = if ram_warmed
                && crate::fast_start::is_item_cached_and_fresh(
                    item_id,
                    PREEMPTIVE_PROBE_WARM_COOLDOWN,
                )
            {
                PREEMPTIVE_PROBE_WARM_COOLDOWN
            } else {
                PREEMPTIVE_PROBE_COOLDOWN
            };
            if !needs_ram_upgrade && last_ok.elapsed() < cooldown {
                tracing::debug!(%item_id, "preemptive probe completed recently, skipping duplicate spawn");
                return;
            }
        }
    }
    PREEMPTIVE_PROBES_DISPATCHED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if !QUEUED_PROBES.insert(item_id) {
        tracing::debug!(%item_id, "preemptive probe already in flight or queued, skipping duplicate spawn");
        return;
    }
    tracing::info!(
        %item_id,
        force_refresh_liveness,
        foreground = opts.foreground,
        allow_ram_prewarm = opts.allow_ram_prewarm,
        "spawning preemptive probe task"
    );
    let ctx = ctx.clone();
    tokio::spawn(async move {
        struct QueuedGuard(Uuid);
        impl Drop for QueuedGuard {
            fn drop(&mut self) {
                QUEUED_PROBES.remove(&self.0);
            }
        }
        let _queued_guard = QueuedGuard(item_id);

        let Ok(Some(media)) = db::Media::get_by_id(&ctx.db, &item_id).await else {
            return;
        };

        if !matches!(media.kind, db::MediaKind::Movie | db::MediaKind::Episode) {
            return;
        }

        if media.is_unreleased(&ctx.db).await {
            tracing::debug!(%item_id, "preemptive probe skipped: episode is unreleased");
            return;
        }

        let semaphore = if opts.foreground {
            &*FOREGROUND_PREEMPTIVE_SEMAPHORE
        } else {
            &*PREEMPTIVE_SEMAPHORE
        };
        let _permit = match tokio::time::timeout(
            std::time::Duration::from_secs(120),
            semaphore.acquire(),
        )
        .await
        {
            Ok(Ok(p)) => p,
            _ => {
                tracing::debug!(%item_id, "preemptive probe timed out waiting for semaphore permit, skipping");
                return;
            }
        };

        if crate::stream::is_preemptive_probe_circuit_broken() {
            tracing::debug!(%item_id, "preemptive probe aborted after semaphore acquire: circuit breaker active");
            return;
        }

        // Acquired permit: mark as actively running so foreground PlaybackInfo coalesces with it
        let (tx, rx) = tokio::sync::watch::channel(false);
        ACTIVE_PROBES.insert(item_id, rx);
        struct ActiveGuard {
            id: Uuid,
            tx: Option<tokio::sync::watch::Sender<bool>>,
        }
        impl Drop for ActiveGuard {
            fn drop(&mut self) {
                ACTIVE_PROBES.remove(&self.id);
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(true);
                }
            }
        }
        let active_guard = ActiveGuard {
            id: item_id,
            tx: Some(tx),
        };

        let probe_cfg = db::Settings::get_config_or_default(&ctx.db).await;
        let show_ungrouped = probe_cfg.stream_groups_show_ungrouped.unwrap_or(true);
        let mut service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id,
            requested_id: None,
            show_ungrouped,
            stream_filter: None,
            user_id,
        });

        let default_user_cfg = api::UserConfiguration::default();
        let default_languages = remux_sdks::remux::RememberedLanguages::default();
        let ranking_prefs = DefaultStreamPrefs {
            user_cfg: &default_user_cfg,
            server_metadata_language: probe_cfg.preferred_metadata_language.as_deref(),
            original_language: None,
            requested_audio: None,
            requested_subtitle: None,
            remembered_audio: None,
            remembered_subtitle: None,
            remembered_languages: &default_languages,
        };

        if let Err(e) = service
            .load_with_opts(media.clone(), None, ranking_prefs, opts.skip_addon_refresh)
            .await
        {
            tracing::warn!(%item_id, error = %e, "preemptive probe service.load failed");
            return;
        }

        // Fast path: if Candidate #1 already has reusable probe data, pre-warm liveness (and RAM on LAN) in parallel without waiting.
        if let Ok((Some(primary), _)) = service.resolve_primary_candidate().await {
            if let Some(cached) = &primary.probe_data {
                if is_reusable_probe_cache(cached) {
                    tracing::info!(
                        %item_id,
                        stream_id = %primary.id,
                        allow_ram_prewarm = opts.allow_ram_prewarm,
                        "Candidate #1 already probed in DB; pre-warming liveness & fast-start in parallel"
                    );
                    if opts.allow_ram_prewarm {
                        let prewarm_notify_guard = primary
                            .stream_info
                            .as_ref()
                            .and_then(|si| {
                                if !si.descriptor.is_known_dead() {
                                    if let crate::stream::StreamDescriptor::Http { url, .. } =
                                        &si.descriptor
                                    {
                                        return Some(
                                            crate::fast_start::register_active_prewarm_notify(url),
                                        );
                                    }
                                }
                                None
                            });
                        if let Some(si) = &primary.stream_info {
                            if !si.descriptor.is_known_dead() {
                                if let crate::stream::StreamDescriptor::Http { url, request_headers, .. } = &si.descriptor {
                                    let url_clone = url.clone();
                                    let headers_clone = request_headers.clone();
                                    let db_pool = ctx.db.clone();
                                    let size_opt = si.size.map(|s| s as u64);
                                    let has_probed_dims = cached
                                        .media_streams
                                        .iter()
                                        .any(|s| s.width.unwrap_or(0) > 0 || s.height.unwrap_or(0) > 0);
                                    let is_4k = if has_probed_dims {
                                        Some(cached.media_streams.iter().any(|s| {
                                            s.width.unwrap_or(0) >= 2160 || s.height.unwrap_or(0) >= 2160
                                        }))
                                    } else {
                                        crate::fast_start::stream_info_is_4k_hint(si)
                                    };
                                    let prewarm_priority = if opts.foreground {
                                        crate::fast_start::PrewarmPriority::High
                                    } else {
                                        crate::fast_start::PrewarmPriority::Low
                                    };
                                    tokio::spawn(async move {
                                        let _prewarm_notify_guard = prewarm_notify_guard;
                                        let resume_pos = crate::fast_start::lookup_resume_position(&db_pool, user_id, Some(item_id)).await;
                                        let head_size = if resume_pos.is_some() {
                                            crate::fast_start::calculate_fast_start_resume_head_size(
                                                &url_clone,
                                                size_opt,
                                                is_4k,
                                            )
                                        } else {
                                            crate::fast_start::calculate_fast_start_head_size(
                                                &url_clone,
                                                size_opt,
                                                is_4k,
                                            )
                                        };
                                        crate::fast_start::prewarm_fast_start(
                                            Some(item_id),
                                            &url_clone,
                                            &headers_clone,
                                            prewarm_priority,
                                            Some(head_size),
                                            resume_pos,
                                        )
                                        .await;
                                    });
                                } else {
                                    drop(prewarm_notify_guard);
                                }
                            } else {
                                drop(prewarm_notify_guard);
                            }
                        } else {
                            drop(prewarm_notify_guard);
                        }
                    }
                    let is_alive = if let Some(si) = &primary.stream_info {
                        if force_refresh_liveness || si.descriptor.is_liveness_expiring_soon() {
                            if force_refresh_liveness {
                                tracing::info!(%item_id, "force-refreshing liveness token in background at milestone");
                            }
                            si.descriptor.refresh_liveness().await
                        } else {
                            si.descriptor.is_alive().await
                        }
                    } else {
                        true
                    };
                    if is_alive {
                        record_recent_preemptive_probe(item_id, user_id, opts.allow_ram_prewarm);
                        // Drop active_guard & semaphore permit as soon as liveness is confirmed so
                        // foreground PlaybackInfo never stalls waiting on 64-175MB RAM downloads.
                        drop(active_guard);
                        drop(_permit);
                        prefetch_subtitles_for_media(&ctx, &media, Some(&primary), user_id).await;
                        return;
                    }
                }
            }
        }

        let probe_result = crate::fast_start::ALLOW_FAST_START_PREWARM
            .scope(
                opts.allow_ram_prewarm,
                service.probe_primary_candidate(opts.foreground),
            )
            .await;
        // Drop active guard and semaphore permit immediately so foreground PlaybackInfo and queued probes unblock
        drop(active_guard);
        drop(_permit);

        match probe_result {
            Ok(Some(stream_id)) => {
                record_recent_preemptive_probe(item_id, user_id, opts.allow_ram_prewarm);
                tracing::info!(%item_id, %stream_id, "preemptive probe finished successfully");
                let primary = service.streams.iter().find(|s| s.id == stream_id);
                prefetch_subtitles_for_media(&ctx, &media, primary, user_id).await;
            }
            Ok(None) => {
                tracing::debug!(%item_id, "preemptive probe found no candidate streams");
            }
            Err(e) => {
                tracing::warn!(%item_id, error = %e, "preemptive probe failed");
            }
        }
    });
}

async fn prefetch_subtitles_for_media(
    ctx: &crate::AppContext,
    media: &db::Media,
    primary_candidate: Option<&db::Media>,
    user_id: Option<Uuid>,
) {
    let mut item_media = media.clone();
    let mut seg_media = media.clone();
    let streams_res = item_media.streams(&ctx.db).await;
    let cfg = db::Settings::get_config_or_default(&ctx.db).await;
    let sub_langs = cfg
        .subtitle_languages
        .clone()
        .unwrap_or_default();

    let target_stream = streams_res
        .as_ref()
        .ok()
        .and_then(|streams| {
            if let Some(cand) = primary_candidate {
                streams.iter().find(|s| s.id == cand.id).cloned()
            } else {
                quality_ordered_probe_pool(streams).first().cloned()
            }
        })
        .or_else(|| primary_candidate.cloned());

    // If Candidate #1 already has matching embedded subtitles in its probe data,
    // skip prefetching external subtitles!
    if let Some(ref target) = target_stream {
        if let Some(ref pd) = target.probe_data {
            if has_matching_embedded_subtitles(pd, &sub_langs) {
                tracing::debug!(
                    item_id = %media.id,
                    stream_id = %target.id,
                    "Candidate #1 already has matching embedded subtitles in DB; skipping external subtitle prefetch"
                );
                let _ = seg_media.grandparent(&ctx.db).await;
                ctx.addons.fetch_segments(&seg_media, ctx, true).await;
                return;
            }
        }
    }

    let query = target_stream
        .as_ref()
        .map(|s| subtitle_query_for(s))
        .unwrap_or_default();
    let has_addon_subs = ctx.addons.has_subtitle_addons();
    let (subs, _) = tokio::join!(
        async {
            if has_addon_subs {
                ctx.addons
                    .fetch_subtitles(&mut item_media, &query, ctx, true, user_id)
                    .await
            } else {
                Vec::new()
            }
        },
        async {
            let _ = seg_media.grandparent(&ctx.db).await;
            ctx.addons.fetch_segments(&seg_media, ctx, true).await
        }
    );
    let mut descriptors: Vec<crate::stream::StreamDescriptor> = if sub_langs.is_empty() {
        // Default config ("show all subtitles"): addon metadata cache is now warm;
        // avoid downloading dozens of external subtitle files across all languages.
        Vec::new()
    } else {
        subs.into_iter()
            .filter(|s| {
                let s_lang = crate::subtitle_selection::normalized_language(s.lang.as_deref());
                sub_langs.iter().any(|lang| {
                    crate::subtitle_selection::normalized_language(Some(lang.as_str())) == s_lang
                })
            })
            .take(sub_langs.len().max(1) * 2)
            .filter_map(|s| s.url)
            .collect()
    };

    if !sub_langs.is_empty() {
        if let Some(ref target) = target_stream {
            if let Some(si) = target.stream_info.as_ref() {
                for s in &si.subtitles {
                    let info = crate::conversions::stremio_subtitle_to_subtitle_info(s);
                    let s_lang =
                        crate::subtitle_selection::normalized_language(info.lang.as_deref());
                    if sub_langs.iter().any(|lang| {
                        crate::subtitle_selection::normalized_language(Some(lang.as_str()))
                            == s_lang
                    }) && let Some(url) = info.url
                    {
                        descriptors.push(url);
                    }
                }
            }
        }
    }

    if !descriptors.is_empty() {
        crate::api::subtitles::prefetch_external_subtitles(ctx.clone(), descriptors);
    }
}

/// Looks up the next episode in the series (e.g. S01E02 after S01E01, or S02E01 after S01 finale),
/// and pre-emptively probes Candidate #1 in the background.
pub fn spawn_next_episode_probe(
    ctx: &crate::AppContext,
    current_item_id: Uuid,
    user_id: Uuid,
    trigger: &'static str,
) {
    spawn_next_episode_probe_opts(ctx, current_item_id, user_id, trigger, false);
}

pub fn spawn_next_episode_probe_opts(
    ctx: &crate::AppContext,
    current_item_id: Uuid,
    user_id: Uuid,
    trigger: &'static str,
    skip_if_cached_and_fresh: bool,
) {
    spawn_next_episode_probe_with_prewarm(
        ctx,
        current_item_id,
        user_id,
        trigger,
        skip_if_cached_and_fresh,
        true,
    );
}

pub fn spawn_next_episode_probe_with_prewarm(
    ctx: &crate::AppContext,
    current_item_id: Uuid,
    user_id: Uuid,
    trigger: &'static str,
    skip_if_cached_and_fresh: bool,
    allow_ram_prewarm: bool,
) {
    let ctx = ctx.clone();
    tokio::spawn(async move {
        let Ok(Some(current)) = db::Media::get_by_id(&ctx.db, &current_item_id).await else {
            return;
        };
        if current.kind != db::MediaKind::Episode {
            return;
        }

        let target_id = if let (Some(gp_id), Some(p_idx), Some(idx)) =
            (current.grandparent_id, current.parent_idx, current.idx)
        {
            sqlx::query_scalar::<_, Uuid>(
                "SELECT id FROM media WHERE kind = 'episode' AND grandparent_id = ? AND ((parent_idx = ? AND idx > ?) OR (parent_idx > ?)) AND (released_at IS NULL OR released_at <= CURRENT_TIMESTAMP) ORDER BY COALESCE(parent_idx, 9999) ASC, COALESCE(idx, 9999) ASC LIMIT 1",
            )
            .bind(gp_id)
            .bind(p_idx)
            .bind(idx)
            .bind(p_idx)
            .fetch_optional(&ctx.db)
            .await
            .ok()
            .flatten()
        } else if let (Some(p_id), Some(idx)) = (current.parent_id, current.idx) {
            sqlx::query_scalar::<_, Uuid>(
                "SELECT id FROM media WHERE kind = 'episode' AND parent_id = ? AND idx > ? AND (released_at IS NULL OR released_at <= CURRENT_TIMESTAMP) ORDER BY COALESCE(idx, 9999) ASC LIMIT 1",
            )
            .bind(p_id)
            .bind(idx)
            .fetch_optional(&ctx.db)
            .await
            .ok()
            .flatten()
        } else {
            None
        };

        if let Some(next_id) = target_id {
            if skip_if_cached_and_fresh && allow_ram_prewarm {
                let fresh_threshold = std::time::Duration::from_secs(30 * 60);
                if crate::fast_start::is_item_cached_and_fresh(next_id, fresh_threshold) {
                    tracing::info!(%next_id, trigger, "next episode stream already cached and fresh in RAM (<30m); skipping redundant stop probe");
                    return;
                } else {
                    tracing::info!(%next_id, trigger, "next episode stream uncached or freshness expired (>30m); running probe as safety net");
                }
            }

            tracing::info!(%next_id, trigger, allow_ram_prewarm, "{}: auto-probing next episode in background", trigger);
            let force_refresh = trigger.contains("80%") || trigger.contains("5m");
            spawn_preemptive_probe_with_opts(
                &ctx,
                next_id,
                Some(user_id),
                PreemptiveProbeOpts {
                    force_refresh_liveness: force_refresh,
                    foreground: false,
                    allow_ram_prewarm,
                    ..Default::default()
                },
            );
        }
    });
}

/// Result of `StreamService::select_streams` — partitioned candidate/probe lists and flags.
pub(crate) struct StreamSelection {
    /// Streams to present to the client and probe.
    pub candidates: Vec<db::Media>,
    /// Full pool used for probe-fallback across sibling streams.
    pub probe_pool: Vec<db::Media>,
    /// When false (group requests), cross-resolution fallback is intentional.
    pub restrict_resolution: bool,
    /// True when the client named a specific stream — keep its UUID, don't override to item_id.
    pub specific_requested: bool,
}

/// Probed durations outside 2/3..2x the item's runtime are of another title:
/// RemuxDB has such entries (a 92 min file for 169 min Interstellar), while
/// extended cuts stay within ~1.4x.
const MIN_RUNTIME_RATIO: f64 = 2.0 / 3.0;
const MAX_RUNTIME_RATIO: f64 = 2.0;

fn implausible_runtime(runtime_secs: Option<i64>, probed_ticks: Option<i64>) -> bool {
    let (Some(runtime), Some(probed)) = (
        runtime_secs
            .filter(|&s| s > 0)
            .and_then(|s| s.to_ticks(TickUnit::Seconds)),
        probed_ticks.filter(|&t| t > 0),
    ) else {
        return false;
    };
    let ratio = probed as f64 / runtime as f64;
    !(MIN_RUNTIME_RATIO..=MAX_RUNTIME_RATIO).contains(&ratio)
}

fn media_info_from_probe(
    probe: &api::MediaSourceInfo,
    stream: &db::Media,
    item: Option<&db::Media>,
) -> Result<remuxdb::MediaInfoPayload, &'static str> {
    let (info_hash, file_idx, nzb, filename) = match stream
        .stream_info
        .as_ref()
    {
        Some(si) => {
            let (hash, idx) = match si.torrent_identity() {
                Some((hash, idx)) => (Some(hash.to_owned()), idx),
                None => (None, None),
            };
            let nzb = si
                .usenet_guid
                .as_ref()
                .zip(
                    si.usenet_indexer
                        .as_ref(),
                )
                .map(|(guid, indexer)| remuxdb::NzbSubmission {
                    indexer: indexer.clone(),
                    indexer_guid: guid.clone(),
                    title: si
                        .filename
                        .clone(),
                });
            (
                hash,
                idx,
                nzb,
                si.filename
                    .clone()
                    .unwrap_or_else(|| {
                        stream
                            .title
                            .clone()
                    }),
            )
        }
        None => (
            None,
            None,
            None,
            stream
                .title
                .clone(),
        ),
    };

    if info_hash.is_none() && nzb.is_none() {
        return Err(
            if stream
                .stream_info
                .is_none()
            {
                "stream has no stream_info at all"
            } else {
                "stream_info has neither a torrent hash nor a usenet nzb identity"
            },
        );
    }

    let (kind, external_ids, season, episode) = if let Some(item) = item {
        let kind = match item.kind {
            db::MediaKind::Episode => "episode",
            _ => "movie",
        }
        .to_string();
        let own_imdb = item
            .external_ids
            .imdb
            .as_ref()
            .map(|v| v.to_string());
        let series_imdb = item
            .grandparent
            .as_deref()
            .and_then(|gp| {
                gp.external_ids
                    .imdb
                    .as_ref()
            })
            .map(|v| v.to_string());
        // RemuxDB stores episodes under the series id: an episode's own
        // tconst would 404.
        let imdb_id = if item.kind == db::MediaKind::Episode {
            series_imdb.or(own_imdb)
        } else {
            own_imdb.or(series_imdb)
        };
        let ids = (imdb_id.is_some()
            || item
                .external_ids
                .tmdb
                .is_some()
            || item
                .external_ids
                .tvdb
                .is_some()
            || item
                .external_ids
                .kitsu
                .is_some())
        .then(|| remuxdb::ExternalIds {
            imdb_id,
            tmdb_id: item
                .external_ids
                .tmdb,
            tvdb_id: item
                .external_ids
                .tvdb,
            kitsu_id: item
                .external_ids
                .kitsu,
        });
        let season = if item.kind == db::MediaKind::Episode {
            item.parent_idx
                .map(|v| v as i32)
        } else {
            None
        };
        let episode = if item.kind == db::MediaKind::Episode {
            item.idx
                .map(|v| v as i32)
        } else {
            None
        };
        (kind, ids, season, episode)
    } else {
        ("movie".to_string(), None, None, None)
    };

    let size = probe
        .size
        .or_else(|| {
            stream
                .stream_info
                .as_ref()
                .and_then(|si| si.size)
        })
        .filter(|&s| s > 0)
        .ok_or("no positive size on probe or stream_info")?;

    let tracks: Vec<remuxdb::TrackPayload> = probe
        .media_streams
        .iter()
        .filter_map(|ms| remuxdb::TrackPayload::try_from(ms).ok())
        .collect();

    Ok(remuxdb::MediaInfoPayload {
        client_id: Some(crate::common::server_id()),
        kind,
        filename,
        torrent_info_hash: info_hash,
        torrent_file_idx: file_idx,
        nzb,
        container: probe
            .container
            .as_ref()
            .map(|c| c.to_string())
            .unwrap_or_default(),
        size,
        duration: crate::common::ticks_to_seconds(
            probe
                .run_time_ticks
                .unwrap_or(0),
        ),
        bitrate: probe.bitrate,
        season,
        episode,
        external_ids,
        tracks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::{StreamDescriptor, StreamInfo};

    #[test]
    fn subtitle_query_comes_from_the_streams_filename_and_size() {
        let stream = db::Media {
            stream_info: Some(StreamInfo {
                filename: Some("Show.S01E02.1080p.mkv".into()),
                size: Some(42),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            subtitle_query_for(&stream),
            crate::addons::SubtitleQuery {
                filename: Some("Show.S01E02.1080p.mkv".into()),
                video_size: Some(42),
            }
        );
        assert_eq!(
            subtitle_query_for(&db::Media::default()),
            crate::addons::SubtitleQuery::default()
        );
    }

    /// Ranking judges each source by its resolved default streams: a source
    /// whose default subtitle would have to be burned in ranks below a
    /// sibling that can direct play, even though the unresolved info names
    /// no default subtitle at all.
    #[tokio::test]
    async fn rank_media_sources_counts_burn_in_of_resolved_default_subtitle() {
        use crate::integration_test::{authenticated_server, insert_test_source};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let mut with_pgs = insert_test_source(ctx).await;
        with_pgs
            .probe_data
            .as_mut()
            .unwrap()
            .media_streams
            .push(api::MediaStream {
                codec: Some("pgssub".to_string()),
                type_: Some(MediaStreamType::Subtitle),
                index: 2,
                language: Some("eng".to_string()),
                ..Default::default()
            });
        let plain = insert_test_source(ctx).await;
        let user_cfg = api::UserConfiguration {
            subtitle_language_preference: Some("eng".to_string()),
            subtitle_mode: remux_sdks::remux::SubtitleMode::Always,
            ..Default::default()
        };
        let prefs = DefaultStreamPrefs {
            user_cfg: &user_cfg,
            server_metadata_language: None,
            original_language: None,
            requested_audio: None,
            requested_subtitle: None,
            remembered_audio: None,
            remembered_subtitle: None,
            remembered_languages: &Default::default(),
        };
        let ranking = SourceRankingContext {
            mode: remux_sdks::remux::SortMediaSourcesMode::Compatibility,
            device_profile: None,
            is_4k_capable: true,
            subtitle_mode: remux_sdks::remux::EmbeddedSubtitleHandling::Burn,
            explicit_subtitle_index: None,
            max_bitrate: None,
        };
        let mut sources = vec![with_pgs.clone(), plain.clone()];
        let extraction =
            StreamService::rank_media_sources(&ctx.db, &mut sources, ranking, prefs)
                .await;
        assert_eq!(
            sources
                .iter()
                .map(|s| s.id)
                .collect::<Vec<_>>(),
            vec![plain.id, with_pgs.id],
            "the source needing a subtitle burn-in must not be auto-played first"
        );
        assert_eq!(
            extraction.len(),
            2,
            "extraction flags are returned for reuse"
        );
    }

    /// Stream-group representatives keep the admin-set order unless group
    /// sorting is on, which ranks them like any other source.
    #[tokio::test]
    async fn group_representatives_are_ranked_only_when_group_sorting_is_on() {
        use crate::integration_test::{authenticated_server, insert_test_source};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let mut with_pgs = insert_test_source(ctx).await;
        with_pgs
            .probe_data
            .as_mut()
            .unwrap()
            .media_streams
            .push(api::MediaStream {
                codec: Some("pgssub".to_string()),
                type_: Some(MediaStreamType::Subtitle),
                index: 2,
                language: Some("eng".to_string()),
                ..Default::default()
            });
        let plain = insert_test_source(ctx).await;
        with_pgs.group_id = Some(Uuid::new_v4());
        let mut plain = plain;
        plain.group_id = Some(Uuid::new_v4());

        let user_cfg = api::UserConfiguration {
            subtitle_language_preference: Some("eng".to_string()),
            subtitle_mode: remux_sdks::remux::SubtitleMode::Always,
            ..Default::default()
        };
        let prefs = DefaultStreamPrefs {
            user_cfg: &user_cfg,
            server_metadata_language: None,
            original_language: None,
            requested_audio: None,
            requested_subtitle: None,
            remembered_audio: None,
            remembered_subtitle: None,
            remembered_languages: &Default::default(),
        };
        let ranking = SourceRankingContext {
            mode: remux_sdks::remux::SortMediaSourcesMode::Compatibility,
            device_profile: None,
            is_4k_capable: true,
            subtitle_mode: remux_sdks::remux::EmbeddedSubtitleHandling::Burn,
            explicit_subtitle_index: None,
            max_bitrate: None,
        };
        let ids = |sources: &[db::Media]| {
            sources
                .iter()
                .map(|s| s.id)
                .collect::<Vec<_>>()
        };

        let mut off = vec![with_pgs.clone(), plain.clone()];
        StreamService::rank_media_sources_with_groups(
            &ctx.db, &mut off, ranking, prefs, false,
        )
        .await;
        assert_eq!(ids(&off), vec![with_pgs.id, plain.id], "admin order kept");

        let mut on = vec![with_pgs.clone(), plain.clone()];
        StreamService::rank_media_sources_with_groups(
            &ctx.db, &mut on, ranking, prefs, true,
        )
        .await;
        assert_eq!(ids(&on), vec![plain.id, with_pgs.id], "ranked like sources");
    }

    /// Candidates come out in the order PlaybackInfo lists them, and the
    /// first is the one probed and auto-played: addon order with sorting
    /// disabled or for group representatives, capability ranking otherwise.
    #[tokio::test]
    async fn rank_candidates_orders_like_playback_info() {
        use crate::integration_test::{authenticated_server, insert_test_source};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let unprobed = |mut media: db::Media, filename: &str| {
            media.probe_data = None;
            media
                .stream_info
                .as_mut()
                .unwrap()
                .filename = Some(filename.to_string());
            media
        };
        let low = unprobed(
            insert_test_source(ctx).await,
            "Movie.2026.480p.WEB-DL.x264-GROUP.mkv",
        );
        let high = unprobed(
            insert_test_source(ctx).await,
            "Movie.2026.1080p.BluRay.x264-GROUP.mkv",
        );
        let service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: Uuid::new_v4(),
            requested_id: None,
            show_ungrouped: true,
            stream_filter: None,
            user_id: None,
        });
        let ranking = SourceRankingContext {
            mode: Default::default(),
            device_profile: None,
            is_4k_capable: true,
            subtitle_mode: Default::default(),
            explicit_subtitle_index: None,
            max_bitrate: None,
        };
        let user_cfg = api::UserConfiguration::default();
        let prefs = DefaultStreamPrefs {
            user_cfg: &user_cfg,
            server_metadata_language: None,
            original_language: None,
            requested_audio: None,
            requested_subtitle: None,
            remembered_audio: None,
            remembered_subtitle: None,
            remembered_languages: &Default::default(),
        };
        let candidates = vec![low.clone(), high.clone()];
        let order = async |candidates: Vec<db::Media>, ranking| {
            service
                .rank_candidates(candidates, ranking, prefs)
                .await
                .0
                .into_iter()
                .map(|s| s.id)
                .collect::<Vec<_>>()
        };

        assert_eq!(
            order(candidates.clone(), None).await,
            vec![low.id, high.id],
            "sorting disabled keeps addon order"
        );
        assert_eq!(
            order(candidates.clone(), Some(ranking)).await,
            vec![high.id, low.id],
            "sorting enabled puts the ranking winner first"
        );

        let grouped: Vec<_> = candidates
            .into_iter()
            .map(|mut s| {
                s.group_id = Some(Uuid::new_v4());
                s
            })
            .collect();
        assert_eq!(
            order(grouped, Some(ranking)).await,
            vec![low.id, high.id],
            "group order is admin-authored and never re-ranked"
        );
    }

    /// A `MediaSourceId` that is an item id (auto-play, or the PlaybackInfo
    /// rewrite of `source[0].Id` — the sibling's UUID when duplicate items share
    /// one IMDB id) must resolve to a stream. Before the fix the Movie arm looked
    /// for the item's own id among its streams, failed with "stream not found",
    /// and the stream endpoint served the no-streams placeholder (#212): source
    /// #1 of every affected title played blank while the rest worked.
    #[tokio::test]
    async fn lookup_treats_item_id_as_auto_play_not_stream_id() {
        use crate::integration_test::{
            authenticated_server, insert_test_source, seed_movie,
        };

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;

        // Movie A owns one stream. `Media::save` is an upsert that doesn't
        // update `parent_id`, so attach the row directly. Stamp
        // `streams_refreshed_at` 30s back: `refresh_streams` (no addons here)
        // takes its TTL fast path, and `Media::streams()` keeps the row.
        let owner = seed_movie(ctx).await;
        let stream = insert_test_source(ctx).await;
        sqlx::query("UPDATE media SET parent_id = ? WHERE id = ?")
            .bind(owner.id)
            .bind(stream.id)
            .execute(&ctx.db)
            .await
            .unwrap();
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(chrono::Utc::now().naive_utc() - chrono::Duration::seconds(30))
            .bind(owner.id)
            .execute(&ctx.db)
            .await
            .unwrap();

        // Movie B: an unrelated item with no stream rows of its own. Sharing
        // `owner`'s external ids used to be how this scenario arose (two
        // rows for the same film) — that's now prevented at the DB level,
        // but the code path under test only cares that B's id is a real,
        // distinct Movie row mistakenly handed back as a MediaSourceId, not
        // that it represents the same content as A, so it just needs its
        // own (any) external id to satisfy validation.
        let mut dup = db::Media {
            id: Uuid::new_v4(),
            title: owner
                .title
                .clone(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt9999998").ok(),
                ..Default::default()
            },
            ..Default::default()
        };
        dup.save(&ctx.db)
            .await
            .unwrap();

        // B played with MediaSourceId = A.id (what the auto-play rewrite hands
        // out). Before the fix: Err("stream not found: <A.id>").
        let resolved = StreamService::lookup(ctx, dup.id, Some(owner.id), None, None)
            .await
            .expect("an item id used as MediaSourceId must resolve to a stream");
        assert_eq!(resolved.id, stream.id);

        // Plain auto-play (MediaSourceId == item being played) still works.
        let resolved = StreamService::lookup(ctx, owner.id, Some(owner.id), None, None)
            .await
            .unwrap();
        assert_eq!(resolved.id, stream.id);

        // A real stream id is still honoured.
        let resolved =
            StreamService::lookup(ctx, owner.id, Some(stream.id), None, None)
                .await
                .unwrap();
        assert_eq!(resolved.id, stream.id);
    }

    const DEBRID_HASH: &str = "63259f55cd5c31826321286ae1fde40c931dee1d";
    const DESCRIPTOR_HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    /// Minimal successful probe: only `size` is required by `media_info_from_probe`.
    fn probe_with_size(size: i64) -> api::MediaSourceInfo {
        api::MediaSourceInfo {
            size: Some(size),
            ..Default::default()
        }
    }

    fn stream_media(info: StreamInfo) -> db::Media {
        db::Media {
            title: "Example".to_string(),
            stream_info: Some(info),
            ..Default::default()
        }
    }

    fn quality_stream(filename: &str) -> db::Media {
        let mut stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::http(format!(
                "https://example.test/{filename}"
            )),
            filename: Some(filename.to_string()),
            ..Default::default()
        });
        stream.id = Uuid::new_v4();
        stream
    }

    #[test]
    fn quality_probe_order_does_not_mutate_addon_order() {
        let original = vec![
            quality_stream("Movie.2026.720p.WEBRip.mkv"),
            quality_stream("Movie.2026.2160p.BluRay.Remux.mkv"),
            quality_stream("Movie.2026.1080p.WEB-DL.mkv"),
        ];
        let original_ids: Vec<_> = original
            .iter()
            .map(|stream| stream.id)
            .collect();

        let probe_pool = quality_ordered_probe_pool(&original);
        let candidate_ids: Vec<_> = original
            .iter()
            .map(|stream| stream.id)
            .collect();
        let probe_ids: Vec<_> = probe_pool
            .iter()
            .map(|stream| stream.id)
            .collect();

        assert_eq!(candidate_ids, original_ids);
        assert_eq!(
            probe_ids,
            vec![original_ids[1], original_ids[2], original_ids[0]]
        );
    }

    #[test]
    fn media_info_from_probe_preserves_torrent_identity_for_http_debrid_stream() {
        let stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::http("https://debrid.example/playback/123"),
            torrent_info_hash: Some(DEBRID_HASH.to_string()),
            torrent_file_idx: Some(4),
            filename: Some("Example.2026.2160p.mkv".to_string()),
            ..Default::default()
        });
        let payload = media_info_from_probe(
            &probe_with_size(12_340_295_313),
            &stream,
            None,
        )
        .expect("HTTP debrid stream with preserved torrent identity must be submitted");
        assert_eq!(
            payload
                .torrent_info_hash
                .as_deref(),
            Some(DEBRID_HASH)
        );
        assert_eq!(payload.torrent_file_idx, Some(4));
        assert!(
            payload
                .nzb
                .is_none()
        );
    }

    #[test]
    fn media_info_from_probe_prefers_torrent_descriptor_identity() {
        let stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::Torrent {
                info_hash: DESCRIPTOR_HASH.to_string(),
                file_hint: None,
                file_idx: Some(7),
                trackers: vec![],
            },
            torrent_info_hash: Some(DEBRID_HASH.to_string()),
            torrent_file_idx: Some(4),
            ..Default::default()
        });
        let payload =
            media_info_from_probe(&probe_with_size(1), &stream, None).unwrap();
        assert_eq!(
            payload
                .torrent_info_hash
                .as_deref(),
            Some(DESCRIPTOR_HASH)
        );
        assert_eq!(payload.torrent_file_idx, Some(7));
    }

    #[test]
    fn media_info_from_probe_http_debrid_without_file_idx_still_submits() {
        let stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::http("https://debrid.example/playback/123"),
            torrent_info_hash: Some(DEBRID_HASH.to_string()),
            torrent_file_idx: None,
            ..Default::default()
        });
        let payload =
            media_info_from_probe(&probe_with_size(1), &stream, None).unwrap();
        assert_eq!(
            payload
                .torrent_info_hash
                .as_deref(),
            Some(DEBRID_HASH)
        );
        assert_eq!(payload.torrent_file_idx, None);
    }

    #[test]
    fn media_info_from_probe_nzb_only_stream_submits_without_torrent_identity() {
        let stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::http("https://usenet.example/file"),
            usenet_guid: Some("guid-123".to_string()),
            usenet_indexer: Some("NZBgeek".to_string()),
            filename: Some("Example.2026.1080p.mkv".to_string()),
            ..Default::default()
        });
        let payload = media_info_from_probe(&probe_with_size(1), &stream, None)
            .expect("usenet stream must still be submitted");
        let nzb = payload
            .nzb
            .expect("nzb submission populated");
        assert_eq!(nzb.indexer, "NZBgeek");
        assert_eq!(nzb.indexer_guid, "guid-123");
        assert_eq!(
            nzb.title
                .as_deref(),
            Some("Example.2026.1080p.mkv")
        );
        assert!(
            payload
                .torrent_info_hash
                .is_none()
        );
        assert!(
            payload
                .torrent_file_idx
                .is_none()
        );
    }

    #[test]
    fn media_info_from_probe_skips_http_stream_without_any_identity() {
        let stream = stream_media(StreamInfo {
            descriptor: StreamDescriptor::http("https://cdn.example/file.mkv"),
            ..Default::default()
        });
        assert!(media_info_from_probe(&probe_with_size(1), &stream, None).is_err());
    }

    #[test]
    fn implausible_runtime_bounds() {
        const SEC: i64 = 10_000_000;
        let cases = [
            // Other films stored under Interstellar and Inception.
            (Some(169 * 60), Some(5496 * SEC), true),
            (Some(148 * 60), Some(5244 * SEC), true),
            (Some(148 * 60), Some(17_790 * SEC), true),
            // An extended cut.
            (Some(150 * 60), Some(210 * 60 * SEC), false),
            (Some(150 * 60), Some(101 * 60 * SEC), false),
            (Some(150 * 60), Some(99 * 60 * SEC), true),
            (Some(150 * 60), Some(300 * 60 * SEC), false),
            (Some(150 * 60), Some(301 * 60 * SEC), true),
            (None, Some(5496 * SEC), false),
            (Some(0), Some(5496 * SEC), false),
            (Some(169 * 60), None, false),
        ];
        for (runtime, probed, implausible) in cases {
            assert_eq!(
                implausible_runtime(runtime, probed),
                implausible,
                "{runtime:?} vs {probed:?}"
            );
        }
    }

    /// A probe fallback must reach the stream request that follows PlaybackInfo.
    /// That request names the item, not a stream, so without this the resolver
    /// serves the first source — the one that just failed — and playback hangs
    /// until the upstream timeout while the second source, picked by hand, plays.
    #[tokio::test]
    async fn selected_stream_is_remembered_per_play_session() {
        use crate::integration_test::{
            authenticated_server, insert_test_source, seed_movie,
        };
        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;
        let dead = insert_test_source(ctx).await;
        let alive = insert_test_source(ctx).await;
        assert_ne!(dead.id, alive.id);
        let service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: None,
            show_ungrouped: true,
            stream_filter: None,
            user_id: None,
        });
        // Fell over to `alive`: remembered under the play session.
        service.save_selected_stream(
            "psid-fallback",
            "device-a",
            false,
            dead.id,
            alive.id,
        );
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-fallback", owner.id),
            Some(alive.id)
        );
        // First source probed fine: the item id still maps to it, so the
        // stream request can't drift to a different (unprobed) source.
        service.save_selected_stream("psid-clean", "device-a", false, dead.id, dead.id);
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-clean", owner.id),
            Some(dead.id)
        );
        // Two devices of one user auto-playing the same item can be given
        // different versions; a session-less request from each must get its
        // own, not whichever PlaybackInfo answered last.
        service.save_selected_stream("psid-tv", "device-tv", false, dead.id, dead.id);
        service.save_selected_stream(
            "psid-phone",
            "device-phone",
            false,
            alive.id,
            alive.id,
        );
        assert_eq!(
            StreamService::selected_stream_id(
                ctx,
                Some("device-tv"),
                owner.id,
                None,
                None
            ),
            Some(dead.id)
        );
        assert_eq!(
            StreamService::selected_stream_id(
                ctx,
                Some("device-phone"),
                owner.id,
                None,
                None
            ),
            Some(alive.id)
        );
        assert_eq!(
            StreamService::selected_stream_id(ctx, None, owner.id, None, None),
            None,
            "a request without a device token never matches"
        );
        assert_eq!(
            StreamService::selected_stream_id(
                ctx,
                Some("device-tv"),
                owner.id,
                None,
                Some("psid-unknown")
            ),
            None,
            "a request with an unknown play session must not inherit the device's recent selection"
        );
        assert_eq!(
            StreamService::selected_stream_id(
                ctx,
                Some("device-tv"),
                owner.id,
                None,
                Some("psid-phone")
            ),
            Some(alive.id),
            "a known play session wins over the device's recent selection"
        );
        // A client can keep requesting the original stream ID for direct play
        // even though PlaybackInfo returned the fallback stream ID.
        let mut specific_service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: Some(dead.id),
            show_ungrouped: true,
            stream_filter: None,
            user_id: None,
        });
        specific_service.streams = vec![dead.clone(), alive.clone()];
        assert!(
            specific_service
                .select_streams()
                .specific_requested
        );
        specific_service.save_selected_stream(
            "psid-specific",
            "device-a",
            true,
            dead.id,
            alive.id,
        );
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-specific", dead.id),
            Some(alive.id)
        );
        assert_eq!(
            StreamService::device_selected_stream_for(
                ctx, "device-a", owner.id, dead.id
            ),
            Some(alive.id),
            "Infuse's sessionless direct request must resolve to the probed stream"
        );
        assert_eq!(
            StreamService::device_selected_stream_for(
                ctx, "device-a", alive.id, dead.id
            ),
            None,
            "recent fallback must not leak to another item"
        );
        assert_eq!(
            StreamService::device_selected_stream_for(
                ctx, "device-b", owner.id, dead.id
            ),
            None,
            "recent fallback must not leak to another device's session-less request"
        );
        specific_service.save_selected_stream(
            "psid-recovered",
            "device-a",
            true,
            dead.id,
            dead.id,
        );
        assert_eq!(
            StreamService::device_selected_stream_for(
                ctx, "device-a", owner.id, dead.id
            ),
            Some(dead.id),
            "a successful probe must replace a stale fallback"
        );
        // Unknown session: nothing.
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-unknown", owner.id),
            None
        );
    }

    /// A client sending `MediaSourceId == item_id` (Android TV auto-play, or
    /// any client that doesn't omit the field) must get the same
    /// capability-ranked candidate an omitted MediaSourceId would — not just
    /// whichever stream happened to be first in DB order. Regression test for
    /// a bug where this case truncated to `all_streams[0]` before probing,
    /// leaving playback.rs's later ranking sort nothing else to rank.
    #[tokio::test]
    async fn auto_play_with_item_id_ranks_candidates_like_no_id_at_all() {
        use crate::integration_test::{authenticated_server, insert_test_source};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;

        let mut low_quality = insert_test_source(ctx).await;
        low_quality
            .stream_info
            .as_mut()
            .unwrap()
            .filename = Some("Movie.2026.CAM.x264-GROUP.mkv".to_string());
        let mut high_quality = insert_test_source(ctx).await;
        high_quality
            .stream_info
            .as_mut()
            .unwrap()
            .filename = Some("Movie.2026.2160p.BluRay.x265-GROUP.mkv".to_string());

        let item_id = uuid::Uuid::new_v4();
        let mut service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id,
            requested_id: Some(item_id),
            show_ungrouped: false,
            stream_filter: None,
            user_id: None,
        });
        // Low quality deliberately listed first — this is exactly what used
        // to get returned verbatim as "the" candidate.
        service.streams = vec![low_quality.clone(), high_quality.clone()];

        let selection = service.select_streams();
        assert!(
            !selection.specific_requested,
            "item_id as MediaSourceId must still be treated as auto-play"
        );
        assert_eq!(
            selection
                .candidates
                .len(),
            2,
            "all candidates must remain available for probing and the later ranking sort"
        );
        assert_eq!(
            selection.probe_pool[0].id, high_quality.id,
            "probe fallback must try the higher-quality candidate first, not just the first in DB order"
        );
    }

    /// With stream groups on, the initial PlaybackInfo lists one representative
    /// stream per group and is not a specific request, so a fallback is
    /// remembered under the item id exactly as without groups. A request for a
    /// group by its UUID answers with the group id, so its fallback is
    /// remembered under the group id.
    #[tokio::test]
    async fn probe_fallback_with_stream_groups() {
        use crate::integration_test::{
            authenticated_server, insert_test_source, seed_movie,
        };
        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;
        let group_a = uuid::Uuid::new_v4();
        let group_b = uuid::Uuid::new_v4();
        let mut dead = insert_test_source(ctx).await;
        let mut alive = insert_test_source(ctx).await;
        dead.group_id = Some(group_a);
        alive.group_id = Some(group_b);
        // Initial load: group representatives, no group context.
        let mut service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: None,
            show_ungrouped: false,
            stream_filter: None,
            user_id: None,
        });
        service.streams = vec![dead.clone(), alive.clone()];
        let selection = service.select_streams();
        assert!(!selection.specific_requested);
        service.save_selected_stream(
            "psid-grouped",
            "device-a",
            selection.specific_requested,
            dead.id,
            alive.id,
        );
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-grouped", owner.id),
            Some(alive.id)
        );

        // Group A requested by its UUID.
        let mut service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: Some(group_a),
            show_ungrouped: false,
            stream_filter: None,
            user_id: None,
        });
        service.group = Some((
            group_a,
            "Group A".to_string(),
            vec![dead.clone(), alive.clone()],
        ));
        service.stream = Some(dead.clone());
        service.streams = vec![dead.clone(), alive.clone()];
        let selection = service.select_streams();
        assert!(selection.specific_requested);
        service.save_selected_stream(
            "psid-group-request",
            "device-a",
            selection.specific_requested,
            dead.id,
            alive.id,
        );
        assert_eq!(
            StreamService::selected_stream_for(ctx, "psid-group-request", group_a),
            Some(alive.id)
        );
    }

    #[tokio::test]
    async fn probe_primary_candidate_skips_when_reusable_cache_exists() {
        use crate::integration_test::{authenticated_server, insert_test_source, seed_movie};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;

        let mut stream = insert_test_source(ctx).await;
        let mut source_info = api::MediaSourceInfo::from(stream.clone());
        source_info.media_streams = vec![api::MediaStream {
            type_: Some(remux_sdks::remux::MediaStreamType::Video),
            codec: Some("h264".into()),
            width: Some(1920),
            height: Some(1080),
            ..Default::default()
        }];
        stream.probe_data = Some(source_info);

        let mut service = StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: None,
            show_ungrouped: false,
            stream_filter: None,
            user_id: None,
        });
        service.streams = vec![stream.clone()];

        let probed_id = service.probe_primary_candidate(false).await.unwrap();
        assert_eq!(
            probed_id,
            Some(stream.id),
            "Must return stream ID when reusable probe data exists"
        );
    }

    #[tokio::test]
    async fn spawn_preemptive_probe_deduplicates_concurrent_spawns() {
        use crate::integration_test::{authenticated_server, seed_movie};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;

        assert!(super::QUEUED_PROBES.insert(owner.id));

        super::spawn_preemptive_probe(ctx, owner.id, None);

        super::QUEUED_PROBES.remove(&owner.id);
        assert!(!super::QUEUED_PROBES.contains(&owner.id));
    }

    #[tokio::test]
    async fn spawn_preemptive_probe_respects_recent_cooldown_unless_forced() {
        use crate::integration_test::{authenticated_server, seed_movie};
        use std::sync::atomic::Ordering;

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;

        super::record_recent_preemptive_probe(owner.id, None, true);
        let before = super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed);
        super::spawn_preemptive_probe(ctx, owner.id, None);
        let after_unforced = super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed);
        assert_eq!(
            before, after_unforced,
            "Unforced preemptive probe within cooldown must be skipped"
        );

        // Forced liveness refresh at milestone must bypass the cooldown
        assert!(super::QUEUED_PROBES.insert(owner.id));
        super::spawn_preemptive_probe_opts(ctx, owner.id, None, true);
        let after_forced = super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed);
        assert!(
            after_forced > after_unforced,
            "Forced preemptive probe must bypass recent cooldown"
        );
        super::QUEUED_PROBES.remove(&owner.id);
        super::clear_recent_preemptive_probe(owner.id);
    }

    #[tokio::test]
    async fn rank_media_sources_partitions_known_dead_streams_to_the_end() {
        use crate::integration_test::authenticated_server;
        use crate::stream::{HttpSource, LivenessEntry, STREAM_LIVENESS_CACHE};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;

        let dead_url = "http://dead.stream.test/video.mkv".to_string();
        STREAM_LIVENESS_CACHE.insert(dead_url.clone(), LivenessEntry::new(false));

        let dead_stream = db::Media {
            id: Uuid::new_v4(),
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::Http {
                    url: dead_url.clone(),
                    request_headers: Default::default(),
                    response_headers: Default::default(),
                },
                filename: Some("Movie.2024.2160p.UHD.Remux.mkv".into()),
                size: Some(50_000_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };

        let alive_stream = db::Media {
            id: Uuid::new_v4(),
            stream_info: Some(StreamInfo {
                descriptor: StreamDescriptor::Http {
                    url: "http://alive.stream.test/video.mkv".into(),
                    request_headers: Default::default(),
                    response_headers: Default::default(),
                },
                filename: Some("Movie.2024.1080p.mkv".into()),
                size: Some(10_000_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut sources = vec![dead_stream.clone(), alive_stream.clone()];

        StreamService::rank_media_sources(
            &ctx.db,
            &mut sources,
            SourceRankingContext {
                mode: remux_sdks::remux::SortMediaSourcesMode::Quality,
                device_profile: None,
                is_4k_capable: true,
                subtitle_mode: Default::default(),
                explicit_subtitle_index: None,
                max_bitrate: None,
            },
            DefaultStreamPrefs {
                user_cfg: &api::UserConfiguration::default(),
                server_metadata_language: None,
                original_language: None,
                requested_audio: None,
                requested_subtitle: None,
                remembered_audio: None,
                remembered_subtitle: None,
                remembered_languages: &Default::default(),
            },
        )
        .await;

        assert_eq!(sources[0].id, alive_stream.id, "Alive stream must be ranked first");
        assert_eq!(sources[1].id, dead_stream.id, "Dead stream must be partitioned to the end");
    }

    #[test]
    fn has_matching_embedded_subtitles_detects_embedded_tracks() {
        let mut source = api::MediaSourceInfo::default();
        source.media_streams = vec![
            remux_sdks::remux::MediaStream {
                type_: Some(MediaStreamType::Video),
                is_external: false,
                language: None,
                ..Default::default()
            },
            remux_sdks::remux::MediaStream {
                type_: Some(MediaStreamType::Subtitle),
                is_external: false,
                language: Some("eng".into()),
                ..Default::default()
            },
        ];

        let eng_prefs = vec!["eng".to_string()];
        assert!(has_matching_embedded_subtitles(&source, &eng_prefs));

        let spa_prefs = vec!["spa".to_string()];
        assert!(!has_matching_embedded_subtitles(&source, &spa_prefs));

        // Empty preferences ("show all subtitles" default) must NOT suppress external subtitles
        let empty_prefs: Vec<String> = vec![];
        assert!(!has_matching_embedded_subtitles(&source, &empty_prefs));

        // Multi-language preferences require ALL configured languages to be embedded
        let multi_prefs = vec!["eng".to_string(), "spa".to_string()];
        assert!(!has_matching_embedded_subtitles(&source, &multi_prefs));
        source.media_streams.push(remux_sdks::remux::MediaStream {
            type_: Some(MediaStreamType::Subtitle),
            is_external: false,
            language: Some("spa".into()),
            codec: Some("subrip".into()),
            ..Default::default()
        });
        assert!(has_matching_embedded_subtitles(&source, &multi_prefs));

        // Bitmap (PGS/DVD) and forced-only subtitle tracks do not satisfy full coverage
        let mut bitmap_and_forced = api::MediaSourceInfo::default();
        bitmap_and_forced.media_streams = vec![
            remux_sdks::remux::MediaStream {
                type_: Some(MediaStreamType::Subtitle),
                is_external: false,
                language: Some("eng".into()),
                codec: Some("pgssub".into()),
                ..Default::default()
            },
            remux_sdks::remux::MediaStream {
                type_: Some(MediaStreamType::Subtitle),
                is_external: false,
                is_forced: true,
                language: Some("eng".into()),
                codec: Some("subrip".into()),
                ..Default::default()
            },
            remux_sdks::remux::MediaStream {
                type_: Some(MediaStreamType::Subtitle),
                is_external: false,
                is_forced: false,
                title: Some("English [Forced]".into()),
                language: Some("eng".into()),
                codec: Some("subrip".into()),
                ..Default::default()
            },
        ];
        assert!(!has_matching_embedded_subtitles(&bitmap_and_forced, &eng_prefs));

        // External stream does not count as embedded
        let mut ext_source = api::MediaSourceInfo::default();
        ext_source.media_streams = vec![remux_sdks::remux::MediaStream {
            type_: Some(MediaStreamType::Subtitle),
            is_external: true,
            language: Some("eng".into()),
            ..Default::default()
        }];
        assert!(!has_matching_embedded_subtitles(&ext_source, &eng_prefs));
    }

    #[tokio::test]
    async fn foreground_preemptive_probe_bypasses_saturated_background_semaphore() {
        use crate::integration_test::{authenticated_server, seed_movie};

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let owner = seed_movie(ctx).await;

        // Saturate all background permits so a background probe would block.
        let bg_permits = super::PREEMPTIVE_SEMAPHORE
            .acquire_many(3)
            .await
            .expect("acquire background permits");

        super::spawn_preemptive_probe_with_opts(
            ctx,
            owner.id,
            None,
            super::PreemptiveProbeOpts {
                foreground: true,
                allow_ram_prewarm: false,
                ..Default::default()
            },
        );

        // Foreground probe must finish promptly without waiting for bg_permits.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while super::QUEUED_PROBES.contains(&owner.id) {
            assert!(
                std::time::Instant::now() < deadline,
                "foreground probe stalled behind saturated background PREEMPTIVE_SEMAPHORE"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(bg_permits);
    }

    #[test]
    fn allow_ram_prewarm_for_headers_distinguishes_lan_and_remote() {
        let lan_headers = axum::http::HeaderMap::new();
        assert!(crate::fast_start::allow_ram_prewarm_for_headers(&lan_headers));

        let mut remote_headers = axum::http::HeaderMap::new();
        remote_headers.insert(
            "cf-connecting-ip",
            axum::http::HeaderValue::from_static("203.0.113.42"),
        );
        assert!(!crate::fast_start::allow_ram_prewarm_for_headers(&remote_headers));

        let mut browser_headers = axum::http::HeaderMap::new();
        browser_headers.insert(
            axum::http::header::USER_AGENT,
            axum::http::HeaderValue::from_static("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"),
        );
        assert!(!crate::fast_start::allow_ram_prewarm_for_headers(&browser_headers));
    }

    #[tokio::test]
    async fn lan_probe_upgrades_recent_remote_only_cooldown() {
        use crate::integration_test::authenticated_server;
        use std::sync::atomic::Ordering;

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        // Use a unique item_id so this test never collides with tests using seed_movie's fixed UUID.
        let unique_item_id = Uuid::new_v4();

        // Simulate a remote-only probe finishing (liveness cached, RAM not warmed).
        super::record_recent_preemptive_probe(unique_item_id, None, false);
        let before = super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed);

        // Another remote-only probe within 30s must be skipped.
        super::spawn_preemptive_probe_with_opts(
            ctx,
            unique_item_id,
            None,
            super::PreemptiveProbeOpts {
                allow_ram_prewarm: false,
                ..Default::default()
            },
        );
        assert_eq!(
            super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed),
            before,
            "second remote-only probe must respect 30s cooldown"
        );

        // A LAN probe (allow_ram_prewarm: true) within 30s must bypass the remote-only cooldown
        // so the LAN client still gets its RAM pre-warm.
        super::spawn_preemptive_probe_with_opts(
            ctx,
            unique_item_id,
            None,
            super::PreemptiveProbeOpts {
                allow_ram_prewarm: true,
                foreground: true,
                ..Default::default()
            },
        );
        assert!(
            super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed) > before,
            "LAN probe must upgrade a recent remote-only cooldown"
        );

        // Cleanup cooldown state.
        super::clear_recent_preemptive_probe(unique_item_id);
    }

    #[tokio::test]
    async fn ram_warmed_item_uses_five_minute_cooldown() {
        use crate::integration_test::authenticated_server;
        use std::sync::atomic::Ordering;

        let (_server, guard, _token) = authenticated_server().await;
        let ctx = &guard.0;
        let unique_item_id = Uuid::new_v4();
        let test_url = format!("http://127.0.0.1:9999/warm-cooldown-{}.mkv", unique_item_id);

        // Seed FAST_START_CACHE with a fresh RAM buffer for this item.
        crate::fast_start::FAST_START_CACHE.insert(
            test_url.clone(),
            crate::fast_start::FastStartEntry {
                item_id: Some(unique_item_id),
                original_url: test_url.clone(),
                direct_cdn_url: test_url.clone(),
                total_size: 16,
                head_bytes: bytes::Bytes::from_static(b"0123456789abcdef"),
                tail_bytes: None,
                resume_buffer: None,
                content_type: "video/x-matroska".to_string(),
                created_at: std::time::Instant::now(),
            },
        );

        // Pretend the probe completed 60 seconds ago (> 30s default cooldown, < 300s warm cooldown).
        super::RECENT_PREEMPTIVE_PROBES.insert(
            (unique_item_id, None),
            (
                std::time::Instant::now() - std::time::Duration::from_secs(60),
                true,
            ),
        );

        let before = super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed);
        super::spawn_preemptive_probe_with_opts(
            ctx,
            unique_item_id,
            None,
            super::PreemptiveProbeOpts::default(),
        );
        assert_eq!(
            super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed),
            before,
            "RAM-warmed item should skip duplicate probe for 5 minutes"
        );

        // Once evicted from FAST_START_CACHE, the 60s-old entry falls back to the 30s cooldown and re-dispatches.
        crate::fast_start::FAST_START_CACHE.invalidate(&test_url);
        super::spawn_preemptive_probe_with_opts(
            ctx,
            unique_item_id,
            None,
            super::PreemptiveProbeOpts::default(),
        );
        assert!(
            super::PREEMPTIVE_PROBES_DISPATCHED.load(Ordering::Relaxed) > before,
            "evicted item must fall back to 30s cooldown and re-warm"
        );

        super::clear_recent_preemptive_probe(unique_item_id);
    }

    /// A release whose probe just failed goes below the others, keeping their
    /// order, so the next PlaybackInfo doesn't start with it again.
    #[test]
    fn a_release_whose_probe_failed_goes_last() {
        let store = remux_utils::Store::new(16);
        let release = |title: &str| db::Media {
            id: uuid::Uuid::new_v4(),
            title: title.to_string(),
            ..Default::default()
        };
        let (broken, second, third) =
            (release("broken"), release("second"), release("third"));
        let ranked = vec![broken.clone(), second.clone(), third.clone()];
        let ids = |streams: Vec<db::Media>| {
            streams
                .into_iter()
                .map(|s| s.id)
                .collect::<Vec<_>>()
        };

        assert_eq!(
            ids(below_failed_probes(ranked.clone(), &store)),
            vec![broken.id, second.id, third.id]
        );
        store.save(
            format!("probe_failed:{}", broken.id),
            (),
            std::time::Duration::from_secs(60),
        );
        assert!(crate::playback::probe::probe_failed_recently(
            &store, &broken.id
        ));
        assert_eq!(
            ids(below_failed_probes(ranked, &store)),
            vec![second.id, third.id, broken.id]
        );
    }
}

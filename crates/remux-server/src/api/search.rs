use axum::{Json, extract::State, response::IntoResponse};
use axum_extra::extract::Query;
use remux_macros::get;

use crate::{AppState, api, db::auth};
use axum_anyhow::ApiResult as Result;

#[get("/search/hints")]
pub async fn search_hints(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Query(q): Query<api::SearchHintsQuery>,
) -> Result<impl IntoResponse> {
    let term = q
        .search_term
        .unwrap_or_default();
    if term.is_empty() {
        return Ok(Json(api::SearchHintResult {
            search_hints: vec![],
            total_record_count: 0,
        }));
    }

    let items_query = api::GetItemsQuery {
        search_term: Some(term),
        limit: q
            .limit
            .or(Some(20)),
        start_index: q.start_index,
        include_item_types: q.include_item_types,
        exclude_item_types: q.exclude_item_types,
        media_types: q.media_types,
        parent_id: q.parent_id,
        ..Default::default()
    };

    let result = super::items::get_items(state, session, items_query, true)
        .await?
        .with_client_patches()
        .build();

    let total = result.total_count;
    let hints: Vec<api::SearchHint> = result
        .items
        .into_iter()
        .map(item_to_hint)
        .collect();

    Ok(Json(api::SearchHintResult {
        search_hints: hints,
        total_record_count: total,
    }))
}

fn item_to_hint(item: api::BaseItemDto) -> api::SearchHint {
    let own_thumb = item
        .image_tags
        .as_ref()
        .and_then(|t| {
            t.thumb
                .clone()
        });
    let (thumb_tag, thumb_item_id) = match own_thumb {
        Some(tag) => (Some(tag), Some(item.id)),
        None => (
            item.parent_thumb_image_tag
                .clone(),
            item.parent_thumb_item_id,
        ),
    };

    let own_backdrop = item
        .backdrop_image_tags
        .first()
        .cloned();
    let (backdrop_tag, backdrop_item_id) = match own_backdrop {
        Some(tag) => (Some(tag), Some(item.id)),
        None => (
            item.parent_backdrop_image_tags
                .as_ref()
                .and_then(|t| {
                    t.first()
                        .cloned()
                }),
            item.parent_backdrop_item_id,
        ),
    };

    let primary_image_tag = item
        .image_tags
        .and_then(|t| t.primary);

    api::SearchHint {
        id: item.id,
        item_id: item.id,
        name: item.name,
        type_: item.type_,
        primary_image_tag,
        production_year: item.production_year,
        run_time_ticks: item.run_time_ticks,
        is_folder: Some(item.is_folder),
        media_type: Some(
            item.media_type
                .to_string(),
        ),
        series_id: item.series_id,
        series_name: item.series_name,
        index_number: item.index_number,
        parent_index_number: item.parent_index_number,
        thumb_image_tag: thumb_tag,
        thumb_image_item_id: thumb_item_id,
        backdrop_image_tag: backdrop_tag,
        backdrop_image_item_id: backdrop_item_id,
        album: item.album,
        album_id: item.album_id,
        album_artist: item.album_artist,
        artists: item.artists,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    #[test]
    fn item_to_hint_uses_own_item_id_for_own_thumb_and_backdrop() {
        let item_id = Uuid::new_v4();
        let parent_id = Uuid::new_v4();
        let mut dto = crate::api::BaseItemDto {
            id: item_id,
            name: Some("Own Images Item".into()),
            type_: crate::api::MediaType::Movie,
            image_tags: Some(crate::api::ImageTags {
                thumb: Some("own-thumb".into()),
                ..Default::default()
            }),
            backdrop_image_tags: vec!["own-backdrop".into()],
            parent_thumb_item_id: Some(parent_id),
            parent_thumb_image_tag: Some("parent-thumb".into()),
            parent_backdrop_item_id: Some(parent_id),
            parent_backdrop_image_tags: Some(vec!["parent-backdrop".into()]),
            ..Default::default()
        };
        let hint_own = super::item_to_hint(dto.clone());
        assert_eq!(
            hint_own
                .thumb_image_tag
                .as_deref(),
            Some("own-thumb")
        );
        assert_eq!(hint_own.thumb_image_item_id, Some(item_id));
        assert_eq!(
            hint_own
                .backdrop_image_tag
                .as_deref(),
            Some("own-backdrop")
        );
        assert_eq!(hint_own.backdrop_image_item_id, Some(item_id));

        // Falls back to parent item id when own image tags are absent.
        dto.image_tags = None;
        dto.backdrop_image_tags
            .clear();
        let hint_parent = super::item_to_hint(dto);
        assert_eq!(
            hint_parent
                .thumb_image_tag
                .as_deref(),
            Some("parent-thumb")
        );
        assert_eq!(hint_parent.thumb_image_item_id, Some(parent_id));
        assert_eq!(
            hint_parent
                .backdrop_image_tag
                .as_deref(),
            Some("parent-backdrop")
        );
        assert_eq!(hint_parent.backdrop_image_item_id, Some(parent_id));
    }
}

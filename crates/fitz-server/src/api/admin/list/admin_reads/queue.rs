use super::super::{
    troubleshooting, QueueDeadLettersList, QueueInflightList, QueueInfo, ResourcePath, Response,
    Runtime,
};

/// Returns current queue inflight entries for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn queue_inflight_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
) -> Response {
    let inflight = runtime
        .queue_list_inflight_for(family, Some(path.realm))
        .into_iter()
        .filter(|entry| {
            path.matches(&entry.realm, &entry.area, &entry.resource)
                && family.is_none_or(|value| entry.family == value)
        })
        .collect();
    crate::api::admin::json_response(QueueInflightList { inflight })
}

/// Whether the queues count more dead letters than the `listed` ones.
pub(crate) fn queue_dead_letters_truncated(
    queues: &[QueueInfo],
    listed: usize,
    path: &ResourcePath<'_>,
    family: Option<u64>,
) -> bool {
    let counted: usize = queues
        .iter()
        .filter(|queue| {
            path.matches(&queue.realm, &queue.area, &queue.resource)
                && family.is_none_or(|value| queue.family == value)
        })
        .map(|queue| queue.messages_dead_lettered)
        .sum();
    counted > listed
}

/// Returns current queue dead-letter entries for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn queue_dead_letters_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
) -> Response {
    let messages: Vec<_> = runtime
        .queue_list_dead_letters_for(family, Some(path.realm))
        .into_iter()
        .filter(|message| {
            path.matches(&message.realm, &message.area, &message.resource)
                && family.is_none_or(|value| message.family == value)
        })
        .collect();
    let queues = runtime.admin_read_model().queues(Some(path.realm));
    let truncated = queue_dead_letters_truncated(&queues, messages.len(), path, family);
    crate::api::admin::json_response(QueueDeadLettersList {
        messages,
        truncated,
    })
}

/// Returns recent queue timeline events for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn queue_events_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
    limit: usize,
) -> Response {
    let queues = runtime.queue_list_queues_for(family, Some(path.realm));
    let inflight = runtime.queue_list_inflight_for(family, Some(path.realm));
    let dead_letters = runtime.queue_list_dead_letters_for(family, Some(path.realm));
    crate::api::admin::json_response(troubleshooting::queue_resource_timeline(
        &queues,
        &inflight,
        &dead_letters,
        path,
        family,
        limit,
    ))
}

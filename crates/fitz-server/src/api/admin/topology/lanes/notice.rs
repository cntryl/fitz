use crate::api::admin::list::NoticeSubscription;
use crate::api::admin::stats;
use crate::api::admin::topology::helpers::{
    add_broker_domain_flow, count_u64, count_usize, domain_node_id, scope_for_pattern,
    scope_with_family, scoped_resource, session_node_id, top_resources, topology_connection,
    topology_lane, topology_state,
};
use crate::api::admin::topology::types::{
    TopologyConnectionBuilder, TopologyConnectionKind, TopologyLane, TopologyScopedResource,
    TopologyState,
};
use crate::api::admin::troubleshooting::PressureTotals;
use std::collections::BTreeMap;

pub(in crate::api::admin::topology) fn notice_lane(
    stats: &stats::NoticeStats,
    recent: &PressureTotals,
    subscriptions: &[NoticeSubscription],
    include_route_family: bool,
    connections: &mut TopologyConnectionBuilder,
) -> TopologyLane {
    let pressure = recent.notice_delivery_drops
        + recent.lanes.notice_failures
        + recent.lanes.notice_wildcard_rejects;
    let activity = stats.publishes_per_second > 0.0 || stats.subscriptions_active > 0;
    let lane_state = topology_state(&stats.diagnostics, pressure > 0, activity);
    let counters = vec![
        count_usize("subscriptions", "Subscriptions", stats.subscriptions_active),
        count_usize("routes", "Routes", stats.routes_active),
        count_usize(
            "max_route_subscribers",
            "Max route subscribers",
            stats.max_route_subscribers,
        ),
        count_u64("delivery_drops", "Drops", stats.delivery_drops_total),
        count_u64(
            "wildcard_rejects",
            "Wildcard rejects",
            stats.wildcard_limit_rejects_total,
        ),
    ];

    add_broker_domain_flow(
        connections,
        "notice",
        &lane_state,
        stats.publishes_per_second,
        counters.clone(),
    );

    for subscription in subscriptions {
        connections.push(topology_connection(
            (
                format!(
                    "notice-subscription:{}:{}",
                    subscription.session_id, subscription.subscription_id
                ),
                session_node_id(&subscription.session_id),
                domain_node_id("notice"),
            ),
            TopologyConnectionKind::NoticeSubscription,
            subscription.pattern.clone(),
            TopologyState::Flowing,
            scope_with_family(
                scope_for_pattern(
                    &subscription.pattern,
                    &subscription.realm,
                    Some(subscription.session_id.clone()),
                ),
                include_route_family.then_some(subscription.route_family),
            ),
            vec![count_u64(
                "notifications_received",
                "Notifications",
                subscription.notifications_received,
            )],
        ));
    }

    topology_lane(
        ("notice", "Notice"),
        lane_state,
        stats.publishes_per_second,
        &stats.diagnostics,
        counters,
        (0, stats.subscriptions_active),
        top_notice_resources(subscriptions, include_route_family),
    )
}

fn top_notice_resources(
    subscriptions: &[NoticeSubscription],
    include_route_family: bool,
) -> Vec<TopologyScopedResource> {
    #[derive(Default)]
    struct Rollup {
        family: Option<u64>,
        realm: String,
        pattern: String,
        subscriptions: usize,
        notifications: u64,
    }

    let mut rollups: BTreeMap<(Option<u64>, String), Rollup> = BTreeMap::new();
    for subscription in subscriptions {
        let family = include_route_family.then_some(subscription.route_family);
        let rollup = rollups
            .entry((family, subscription.pattern.clone()))
            .or_default();
        rollup.family = family;
        rollup.realm.clone_from(&subscription.realm);
        rollup.pattern.clone_from(&subscription.pattern);
        rollup.subscriptions += 1;
        rollup.notifications += subscription.notifications_received;
    }

    let resources = rollups
        .into_values()
        .map(|rollup| {
            let counters = vec![
                count_usize("subscriptions", "Subscriptions", rollup.subscriptions),
                count_u64("notifications", "Notifications", rollup.notifications),
            ];
            scoped_resource(
                "notice",
                rollup.pattern.clone(),
                TopologyState::Flowing,
                scope_with_family(
                    scope_for_pattern(&rollup.pattern, &rollup.realm, None),
                    rollup.family,
                ),
                counters,
            )
        })
        .collect::<Vec<_>>();

    top_resources(resources)
}

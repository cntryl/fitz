use crate::boot::Runtime;
use std::fmt::Write as _;

use super::super::rendering::encode_prometheus_label_value;

pub(super) fn append_metrics(
    output: &mut String,
    runtime: &Runtime,
    watermarks: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
) {
    let metrics = crate::observability::metrics();
    append_metrics_with_collector(output, runtime, metrics.as_ref(), watermarks);
}

pub(super) fn append_metrics_with_collector(
    output: &mut String,
    runtime: &Runtime,
    metrics: &crate::observability::metrics::MetricsCollector,
    watermarks: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
) {
    let passive = watermarks
        .is_none()
        .then(|| {
            runtime.stream_durable_metrics_snapshot(crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT)
        })
        .flatten();
    let durable = watermarks.or(passive.as_ref());
    let gauges = crate::domains::stream::metrics::StreamLiveGauges::read(metrics);
    append_core_metrics(output, runtime, durable, gauges);
    append_lag_bucket_metrics(output, runtime, durable);
    append_watermark_metrics(output, runtime, durable);
}

fn append_core_metrics(
    output: &mut String,
    runtime: &Runtime,
    durable: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
    gauges: crate::domains::stream::metrics::StreamLiveGauges,
) {
    output.push_str("# HELP fitz_stream_active Active streams\n");
    output.push_str("# TYPE fitz_stream_active gauge\n");
    let _ = writeln!(output, "fitz_stream_active {}", gauges.active);
    output.push('\n');

    output.push_str("# HELP fitz_stream_response_drops_total Total Stream responses dropped by this broker process\n# TYPE fitz_stream_response_drops_total counter\n");
    let _ = writeln!(
        output,
        "fitz_stream_response_drops_total {}",
        runtime.stream_response_drops_total()
    );
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_append_sessions_active Live append sessions currently tracked by the broker process\n",
    );
    output.push_str("# TYPE fitz_stream_append_sessions_active gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_append_sessions_active {}",
        gauges.append_sessions_active
    );
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_events_total Committed events of the Stream resources that exist now\n",
    );
    output.push_str("# TYPE fitz_stream_events_total gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_events_total {}",
        durable.map_or_else(
            || runtime.admin_read_model().stream_events_total(),
            |snapshot| snapshot.events_total,
        )
    );
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_append_sessions_started_total Total stream append sessions started in this broker process\n",
    );
    output.push_str("# TYPE fitz_stream_append_sessions_started_total counter\n");
    let _ = writeln!(
        output,
        "fitz_stream_append_sessions_started_total {}",
        runtime.stream_append_sessions_started_total()
    );
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_append_sessions_ended_total Total stream append sessions ended in this broker process\n",
    );
    output.push_str("# TYPE fitz_stream_append_sessions_ended_total counter\n");
    let _ = writeln!(
        output,
        "fitz_stream_append_sessions_ended_total {}",
        runtime.stream_append_sessions_ended_total()
    );
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_operations_per_second Lifetime-average Stream operations per second\n",
    );
    output.push_str("# TYPE fitz_stream_operations_per_second gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_operations_per_second {}",
        runtime.stream_operations_per_second()
    );
    output.push('\n');

    output.push_str("# HELP fitz_stream_subscriptions_active Active Stream subscriptions\n");
    output.push_str("# TYPE fitz_stream_subscriptions_active gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_subscriptions_active {}",
        gauges.subscriptions_active
    );
    output.push('\n');

    output.push_str("# HELP fitz_stream_notify_drops_total Total stream notifications dropped by this broker process\n");
    output.push_str("# TYPE fitz_stream_notify_drops_total counter\n");
    let _ = writeln!(
        output,
        "fitz_stream_notify_drops_total {}",
        runtime.stream_notify_drops_total()
    );
    output.push('\n');
}

fn append_lag_bucket_metrics(
    output: &mut String,
    runtime: &Runtime,
    durable: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
) {
    let watermark_lag_buckets = durable.map_or_else(
        || runtime.stream_watermark_lag_buckets(),
        crate::domains::stream::metrics::StreamDurableMetricsSnapshot::watermark_lag_buckets,
    );
    output.push_str("# HELP fitz_stream_watermark_lag_bucket_caught_up Stream family watermarks aligned with the fastest family in their area\n");
    output.push_str("# TYPE fitz_stream_watermark_lag_bucket_caught_up gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_watermark_lag_bucket_caught_up {}",
        watermark_lag_buckets.caught_up
    );
    output.push('\n');

    output.push_str("# HELP fitz_stream_watermark_lag_bucket_under_10 Stream family watermarks trailing the fastest family by fewer than 10 events\n");
    output.push_str("# TYPE fitz_stream_watermark_lag_bucket_under_10 gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_watermark_lag_bucket_under_10 {}",
        watermark_lag_buckets.under_10
    );
    output.push('\n');

    output.push_str("# HELP fitz_stream_watermark_lag_bucket_under_100 Stream family watermarks trailing the fastest family by fewer than 100 events\n");
    output.push_str("# TYPE fitz_stream_watermark_lag_bucket_under_100 gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_watermark_lag_bucket_under_100 {}",
        watermark_lag_buckets.under_100
    );
    output.push('\n');

    output.push_str("# HELP fitz_stream_watermark_lag_bucket_over_100 Stream family watermarks trailing the fastest family by 100 events or more\n");
    output.push_str("# TYPE fitz_stream_watermark_lag_bucket_over_100 gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_watermark_lag_bucket_over_100 {}",
        watermark_lag_buckets.over_100
    );
    output.push('\n');
}

fn append_watermark_metrics(
    output: &mut String,
    runtime: &Runtime,
    durable: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
) {
    let cached_watermarks = durable.is_none().then(|| {
        let model = runtime.admin_read_model();
        let (realms, realms_truncated) =
            model.bounded_stream_realm_watermarks(crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT);
        let (areas, areas_truncated) =
            model.bounded_stream_area_watermarks(crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT);
        (realms, areas, realms_truncated || areas_truncated)
    });
    let truncated = durable.map_or_else(
        || {
            cached_watermarks
                .as_ref()
                .is_some_and(|(_, _, truncated)| *truncated)
        },
        |snapshot| snapshot.truncated,
    );
    output.push_str(
        "# HELP fitz_stream_realm_watermark Highest committed realm watermark per Stream route family and realm\n",
    );
    output.push_str("# TYPE fitz_stream_realm_watermark gauge\n");
    if let Some(snapshot) = durable {
        for metric in &snapshot.realm_watermarks {
            let _ = writeln!(
                output,
                "fitz_stream_realm_watermark{{realm=\"{}\",family=\"{}\"}} {}",
                encode_prometheus_label_value(&metric.realm),
                metric.family,
                metric.watermark
            );
        }
    } else if let Some((realms, _, _)) = &cached_watermarks {
        append_cached_realm_watermarks(output, realms);
    }
    output.push('\n');

    output.push_str(
        "# HELP fitz_stream_area_watermark Highest committed area watermark per Stream route family, realm, and area\n",
    );
    output.push_str("# TYPE fitz_stream_area_watermark gauge\n");
    if let Some(snapshot) = durable {
        for metric in &snapshot.area_watermarks {
            let _ = writeln!(
                output,
                "fitz_stream_area_watermark{{realm=\"{}\",area=\"{}\",family=\"{}\"}} {}",
                encode_prometheus_label_value(&metric.realm),
                encode_prometheus_label_value(&metric.area),
                metric.family,
                metric.watermark
            );
        }
    } else if let Some((_, areas, _)) = &cached_watermarks {
        append_cached_area_watermarks(output, areas);
    }
    output.push_str(
        "# HELP fitz_stream_watermarks_truncated Whether watermark metric series were capped\n",
    );
    output.push_str("# TYPE fitz_stream_watermarks_truncated gauge\n");
    let _ = writeln!(
        output,
        "fitz_stream_watermarks_truncated {}",
        u8::from(truncated)
    );
    output.push('\n');
}

fn append_cached_realm_watermarks(
    output: &mut String,
    watermarks: &[crate::control::admin::StreamRealmWatermarkDetail],
) {
    for detail in watermarks {
        let realm = encode_prometheus_label_value(&detail.realm);
        for watermark in &detail.family_watermarks {
            let _ = writeln!(
                output,
                "fitz_stream_realm_watermark{{realm=\"{}\",family=\"{}\"}} {}",
                realm, watermark.family, watermark.watermark
            );
        }
    }
}

fn append_cached_area_watermarks(
    output: &mut String,
    watermarks: &[crate::control::admin::StreamAreaWatermarkDetail],
) {
    for detail in watermarks {
        let realm = encode_prometheus_label_value(&detail.realm);
        let area = encode_prometheus_label_value(&detail.area);
        for watermark in &detail.family_watermarks {
            let _ = writeln!(
                output,
                "fitz_stream_area_watermark{{realm=\"{}\",area=\"{}\",family=\"{}\"}} {}",
                realm, area, watermark.family, watermark.watermark
            );
        }
    }
}

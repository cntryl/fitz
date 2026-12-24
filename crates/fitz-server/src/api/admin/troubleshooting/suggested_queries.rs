//! The next steps that a hotspot suggests: the address of an admin route, and
//! the MCP tool call that reads the same data.

use super::model::{SuggestedQuery, SuggestedToolArguments, SuggestedToolCall};
use super::resource_diagnostics::FAILED_FAMILY_BOTTLENECK;
use super::{DiagnosisLabel, DiagnosticHotspot};
use crate::api::admin::search::encode_path_segment;

/// The resource a hotspot names, when it is known well enough to be addressed.
struct Target<'a> {
    domain: &'a str,
    family: u64,
    realm: &'a str,
    area: &'a str,
    resource: &'a str,
    operation: Option<&'a str>,
}

impl<'a> Target<'a> {
    /// A resource is addressed within its route family, and a wildcard names no
    /// single resource.
    fn of(hotspot: &'a DiagnosticHotspot) -> Option<Self> {
        let target = Self {
            domain: &hotspot.domain,
            family: hotspot.family?,
            realm: hotspot.realm.as_deref()?,
            area: hotspot.area.as_deref()?,
            resource: hotspot.resource.as_deref()?,
            operation: hotspot.operation.as_deref(),
        };
        let wildcard = [target.realm, target.area, target.resource]
            .into_iter()
            .chain(target.operation)
            .any(|segment| segment.contains('*'));
        (!wildcard).then_some(target)
    }

    fn resource_path(&self) -> String {
        format!(
            "/api/v1/{}/{}/realms/{}/areas/{}/resources/{}",
            self.family,
            self.domain,
            encode_path_segment(self.realm),
            encode_path_segment(self.area),
            encode_path_segment(self.resource)
        )
    }

    /// The current state. Only RPC serves a single operation, and no route
    /// serves one whose name has several segments.
    fn detail_path(&self) -> Option<String> {
        match self.operation {
            Some(operation) if self.domain == "rpc" => (!operation.contains('/')).then(|| {
                format!(
                    "{}/operations/{}",
                    self.resource_path(),
                    encode_path_segment(operation)
                )
            }),
            _ => Some(self.resource_path()),
        }
    }

    /// The timeline, which every domain keeps for the whole resource.
    fn events_path(&self) -> String {
        format!("{}/events", self.resource_path())
    }

    fn tool_call(&self, tool: &str) -> SuggestedToolCall {
        SuggestedToolCall {
            name: tool.to_string(),
            arguments: SuggestedToolArguments {
                scheme: Some(self.domain.to_string()),
                realm: Some(self.realm.to_string()),
                area: Some(self.area.to_string()),
                resource: Some(self.resource.to_string()),
                route_family: Some(self.family),
            },
        }
    }
}

fn broker_tool_call(tool: &str) -> SuggestedToolCall {
    SuggestedToolCall {
        name: tool.to_string(),
        arguments: SuggestedToolArguments::default(),
    }
}

fn broker_queries() -> Vec<SuggestedQuery> {
    vec![
        SuggestedQuery {
            priority: 1,
            title: "Inspect broker stats".to_string(),
            endpoint: "/api/v1/stats".to_string(),
            mcp_tool: Some(broker_tool_call("get_global_stats")),
            rationale: "Broker-level stats are the bounded next step for confirming whether overload is confined to router saturation or reflected in domain diagnostics.".to_string(),
            remediation: "Compare broker router counters against domain diagnostics before treating the overload as domain-local pressure.".to_string(),
        },
        SuggestedQuery {
            priority: 2,
            title: "Inspect broker metrics".to_string(),
            endpoint: "/api/v1/all/metrics".to_string(),
            mcp_tool: Some(broker_tool_call("get_structured_metrics")),
            rationale: "Prometheus counters are the bounded next step for checking whether saturation is accumulating in the normal lane or the control-plane high lane.".to_string(),
            remediation: "Use the metrics view to separate data-plane mailbox pressure from control-plane saturation before changing overload policy.".to_string(),
        },
    ]
}

/// A failed family has no resources to read; its statistics name the failure.
fn family_stats_query(family: u64) -> SuggestedQuery {
    SuggestedQuery {
        priority: 1,
        title: "Inspect the failed route family".to_string(),
        endpoint: format!("/api/v1/{family}/stats"),
        // The broker-wide statistics tool needs access to every family.
        mcp_tool: Some(SuggestedToolCall {
            name: "get_topology".to_string(),
            arguments: SuggestedToolArguments {
                route_family: Some(family),
                ..SuggestedToolArguments::default()
            },
        }),
        rationale: "The family statistics name each domain that has failed in this route family."
            .to_string(),
        remediation: "Restart the broker. A failed route family serves no requests until then."
            .to_string(),
    }
}

fn timeline_query(target: &Target<'_>, label: DiagnosisLabel, priority: u8) -> SuggestedQuery {
    let (rationale, remediation) = match label {
        DiagnosisLabel::DeadLetterPressure | DiagnosisLabel::DataLossRisk => (
            "Recent event timelines are the bounded next step for confirming the failure path or dead-letter trigger.",
            "Use the transition history to isolate the failure reason or retry pattern before taking any follow-up action.",
        ),
        DiagnosisLabel::StaleHandoff => (
            "Recent event timelines are the bounded next step for confirming the handoff or ownership change.",
            "Use the transition history to confirm the latest ownership flip or overdue handoff.",
        ),
        _ => (
            "Recent event timelines are the bounded next step for confirming why this hotspot changed state.",
            "Use the timeline to confirm the latest state flip before widening the investigation.",
        ),
    };
    SuggestedQuery {
        priority,
        title: "Inspect recent transitions".to_string(),
        endpoint: target.events_path(),
        mcp_tool: Some(target.tool_call("inspect_resource_timeline")),
        rationale: rationale.to_string(),
        remediation: remediation.to_string(),
    }
}

fn resource_query(
    target: &Target<'_>,
    label: DiagnosisLabel,
    priority: u8,
) -> Option<SuggestedQuery> {
    let (rationale, remediation) = match label {
        DiagnosisLabel::WorkerStarvation
        | DiagnosisLabel::BacklogGrowth
        | DiagnosisLabel::Contention => (
            "Current counters are the bounded next step for confirming active pressure, backlog, or wait depth.",
            "Check backlog, inflight work, waiters, and ownership before following the timeline.",
        ),
        _ => (
            "Current counters are the bounded next step for checking whether the hotspot is still active.",
            "Check the current snapshot to verify the hotspot is still present before following the timeline.",
        ),
    };
    Some(SuggestedQuery {
        priority,
        title: "Inspect current resource snapshot".to_string(),
        endpoint: target.detail_path()?,
        mcp_tool: Some(target.tool_call("inspect_resource_detail")),
        rationale: rationale.to_string(),
        remediation: remediation.to_string(),
    })
}

impl DiagnosticHotspot {
    pub(super) fn suggested_queries(&self) -> Vec<SuggestedQuery> {
        if self.snapshot.likely_bottleneck.as_deref() == Some(FAILED_FAMILY_BOTTLENECK) {
            return self.family.map(family_stats_query).into_iter().collect();
        }
        if self.domain == "broker" {
            return broker_queries();
        }
        let Some(target) = Target::of(self) else {
            return Vec::new();
        };
        let label = self.snapshot.diagnosis_label();
        let timeline_first = matches!(
            label,
            DiagnosisLabel::DeadLetterPressure
                | DiagnosisLabel::DataLossRisk
                | DiagnosisLabel::StaleHandoff
        );
        let (timeline_priority, resource_priority) = if timeline_first { (1, 2) } else { (2, 1) };
        let mut queries: Vec<_> = resource_query(&target, label, resource_priority)
            .into_iter()
            .chain([timeline_query(&target, label, timeline_priority)])
            .collect();
        queries.sort_by_key(|query| query.priority);
        // A single suggestion is the first one.
        if let [only] = queries.as_mut_slice() {
            only.priority = 1;
        }
        queries
    }
}

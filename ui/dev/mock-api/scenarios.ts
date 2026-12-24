import type { Domain, JsonObject, MockResponse } from "./fixtures.ts";
import { asArray, asObject, domains, isDomain, isJsonObject, json, now } from "./fixtures.ts";

export type MockDomainState = "idle" | "healthy" | "unhealthy" | "chaos";

type FamilyScenario = Readonly<{
  domainStates: Readonly<Record<Domain, MockDomainState>>;
  family: number;
  label: string;
  state: MockDomainState;
}>;

const allDomains = (state: MockDomainState): Record<Domain, MockDomainState> => ({
  kv: state,
  queue: state,
  stream: state,
  lease: state,
  schedule: state,
  notice: state,
  rpc: state,
});

export const familyScenarios: Record<number, FamilyScenario> = {
  1: {
    domainStates: allDomains("idle"),
    family: 1,
    label: "Idle",
    state: "idle",
  },
  2: {
    domainStates: allDomains("healthy"),
    family: 2,
    label: "Healthy activity",
    state: "healthy",
  },
  3: {
    domainStates: {
      kv: "healthy",
      lease: "unhealthy",
      notice: "healthy",
      queue: "unhealthy",
      rpc: "unhealthy",
      schedule: "healthy",
      stream: "healthy",
    },
    family: 3,
    label: "Mixed health",
    state: "unhealthy",
  },
  4: {
    domainStates: allDomains("unhealthy"),
    family: 4,
    label: "Unhealthy",
    state: "unhealthy",
  },
  5: {
    domainStates: allDomains("chaos"),
    family: 5,
    label: "Chaos",
    state: "chaos",
  },
};

const issueKeyPattern =
  /(backpressure|conflict|dead.?letter|delayed|drop|fail|invalid|oldest|overdue|pending|pressure|reject|retr(?:y|ies)|timeout|waiter|wrong)/iu;
const preservedNumberKeyPattern =
  /(^family$|route_family|_id$|^id$|^limit$|offset|cursor|len_bytes|generated_at|_at_ms$|fire_ms|uptime|subscription_id|message_id|tx_id|token$)/iu;
const emptyCollectionKeys = new Set([
  "areas",
  "events",
  "family_watermarks",
  "hotspots",
  "inflight",
  "items",
  "messages",
  "observations",
  "operations",
  "queues",
  "realms",
  "records",
  "resources",
  "session_groups",
  "sessions",
  "subscriptions",
  "transactions",
  "workers",
]);

function scenarioForFamily(family: number) {
  return familyScenarios[family] ?? familyScenarios[2];
}

function stateForDomain(scenario: FamilyScenario, domain: Domain | undefined) {
  return domain ? scenario.domainStates[domain] : scenario.state;
}

function scaleNumber(value: number, key: string, state: MockDomainState) {
  if (preservedNumberKeyPattern.test(key)) return value;
  if (state === "idle") return 0;

  const issueValue = issueKeyPattern.test(key);
  if (state === "healthy") return issueValue ? 0 : value;

  const factor = state === "chaos" ? 8 : 2.5;
  const minimum = state === "chaos" ? 17 : 3;
  const scaled = issueValue ? Math.max(value * factor, minimum) : value * (factor / 2);

  return Number.isInteger(value) ? Math.round(scaled) : Number(scaled.toFixed(2));
}

function diagnosticForState(diagnostic: JsonObject, state: MockDomainState, domain?: Domain) {
  if (state === "idle" || state === "healthy") {
    return {
      ...diagnostic,
      confidence: 1,
      confidence_justification: {
        rationale:
          state === "idle"
            ? "No broker-visible activity exists for this Route Family."
            : "Activity is flowing without current pressure signals.",
        signals_matched: [],
        signals_missing: [],
      },
      contention_count: 0,
      current_stage: state,
      delta_1h: 0,
      delta_5m: 0,
      explanation_hints: [
        state === "idle"
          ? "No active resources or sessions are visible."
          : "Current activity is within healthy operating bounds.",
      ],
      failure_count: 0,
      last_failure_at: null,
      likely_bottleneck: null,
      recent_transition_count: 0,
      severity: "informational",
      trend: "steady",
      waiter_count: 0,
    };
  }

  const chaos = state === "chaos";
  return {
    ...diagnostic,
    confidence: chaos ? 0.99 : 0.91,
    confidence_justification: {
      rationale: chaos
        ? "Multiple pressure, failure, and saturation signals are changing simultaneously."
        : "Current backlog, failure, and contention gauges agree on active pressure.",
      signals_matched: ["backlog", "failures", "contention", "active sessions"],
      signals_missing: [],
    },
    contention_count: chaos ? 89 : 14,
    current_stage: `${domain ?? "broker"}_${chaos ? "chaos" : "pressure"}`,
    delta_1h: chaos ? 377 : 64,
    delta_5m: chaos ? 144 : 18,
    explanation_hints: [
      chaos
        ? "Signals are volatile across delivery, storage, and coordination paths."
        : `${domain ?? "Broker"} pressure needs operator attention.`,
    ],
    failure_count: chaos ? 55 : 9,
    last_changed_at: now,
    last_failure_at: now,
    likely_bottleneck: chaos ? "multiple competing bottlenecks" : `${domain ?? "broker"} capacity`,
    recent_transition_count: chaos ? 233 : 24,
    severity: chaos ? "critical" : "high",
    trend: "growing",
    waiter_count: chaos ? 144 : 21,
  };
}

function looksLikeDiagnostic(value: JsonObject) {
  return (
    typeof value.current_stage === "string" &&
    typeof value.severity === "string" &&
    "confidence_justification" in value
  );
}

function transformString(value: string, key: string, family: number, state: MockDomainState) {
  const scoped = value
    .replaceAll(/\/api\/v1\/\d+\//gu, `/api/v1/${family}/`)
    .replaceAll(/\/admin\/\d+\//gu, `/admin/${family}/`);

  if (key === "health") {
    return state === "healthy" ? "healthy" : state === "idle" ? "idle" : "pressure";
  }
  if (key === "status" && ["falling_behind", "backlogged", "draining", "idle"].includes(value)) {
    if (state === "idle") return "idle";
    if (state === "healthy") return "draining";
    return state === "chaos" ? "backlogged" : "falling_behind";
  }

  return scoped;
}

function transformObject(
  object: JsonObject,
  family: number,
  scenario: FamilyScenario,
  inheritedDomain?: Domain,
): JsonObject {
  const objectDomain = isDomain(object.domain) ? object.domain : inheritedDomain;

  if (looksLikeDiagnostic(object)) {
    return diagnosticForState(object, stateForDomain(scenario, objectDomain), objectDomain);
  }

  return Object.fromEntries(
    Object.entries(object).map(([childKey, childValue]) => {
      if (childKey === "route_family" || childKey === "family") {
        return [childKey, typeof childValue === "string" ? family.toString() : family];
      }

      return [childKey, transformValue(childValue, childKey, family, scenario, objectDomain)];
    }),
  );
}

function transformValue(
  value: unknown,
  key: string,
  family: number,
  scenario: FamilyScenario,
  inheritedDomain?: Domain,
): unknown {
  const state = stateForDomain(scenario, inheritedDomain);

  if (Array.isArray(value)) {
    if (state === "idle" && emptyCollectionKeys.has(key)) return [];
    return value.map((entry) => transformValue(entry, key, family, scenario, inheritedDomain));
  }

  if (isJsonObject(value)) return transformObject(value, family, scenario, inheritedDomain);
  if (typeof value === "number") return scaleNumber(value, key, state);
  if (typeof value === "string") return transformString(value, key, family, state);
  return value;
}

function sessionsForScenario(
  body: JsonObject,
  scenario: FamilyScenario,
): JsonObject & { readonly sessions: readonly unknown[] } {
  if (scenario.state === "idle") return { ...body, sessions: [] };

  const source = asArray(body.sessions);
  const countByFamily: Readonly<Partial<Record<number, number>>> = { 2: 3, 3: 4, 4: 5, 5: 8 };
  const count = countByFamily[scenario.family] ?? 2;
  const sessions = Array.from({ length: count }, (_, index) => {
    const base = asObject(source[index % Math.max(source.length, 1)]);
    const state = scenario.state;

    return {
      ...transformObject(base, scenario.family, scenario),
      idle_seconds: state === "chaos" ? index * 19 : index * 7,
      messages_received: state === "chaos" ? 20_000 + index * 1_337 : 900 + index * 211,
      messages_sent: state === "chaos" ? 31_000 + index * 1_733 : 1_200 + index * 233,
      route_family: scenario.family,
      session_id: `sess-family-${scenario.family}-${index + 1}`,
    };
  });

  return { ...body, sessions };
}

function globalDiagnostics(body: JsonObject, scenario: FamilyScenario) {
  if (scenario.state === "idle" || scenario.state === "healthy") {
    return {
      ...body,
      hotspots: [],
      incident_summary: {
        confidence: 1,
        explanation:
          scenario.state === "idle"
            ? "No activity is currently visible for this Route Family."
            : "All domains are active and operating within healthy bounds.",
        likely_bottleneck: null,
        recommended_next_query: null,
        severity: "informational",
        status: "healthy",
        suggested_next_queries: [],
        title: scenario.state === "idle" ? "Idle Route Family" : "Healthy activity",
      },
      last_significant_transition_at: scenario.state === "idle" ? null : now,
      top_bottleneck: undefined,
    };
  }

  const affectedDomains = domains.filter(
    (domain) =>
      scenario.domainStates[domain] === "unhealthy" || scenario.domainStates[domain] === "chaos",
  );
  const sourceHotspots = asArray(body.hotspots);
  const hotspots = affectedDomains.map((domain, index) => {
    const source = asObject(sourceHotspots[index % Math.max(sourceHotspots.length, 1)]);

    return {
      ...diagnosticForState(source, scenario.domainStates[domain], domain),
      area: "operations",
      domain,
      family: scenario.family,
      realm: "production",
      resource: `${domain}-primary`,
    };
  });
  const chaos = scenario.state === "chaos";

  return {
    ...body,
    hotspots,
    incident_summary: {
      confidence: chaos ? 0.99 : 0.92,
      explanation: chaos
        ? "Every domain is reporting volatile failures, saturation, or blocked delivery."
        : scenario.family === 3
          ? "Some domains are healthy while Queue, RPC, and Lease require attention."
          : "Every domain is reporting active pressure or failure signals.",
      likely_bottleneck: chaos ? "multiple competing bottlenecks" : "cross-domain capacity",
      recommended_next_query: `Open Route Family ${scenario.family} diagnostics`,
      severity: chaos ? "critical" : "high",
      status: chaos ? "stalled" : "degraded",
      suggested_next_queries: affectedDomains.slice(0, 3).map((domain, index) => ({
        endpoint: `/api/v1/${scenario.family}/${domain}/stats`,
        mcp_tool: { arguments: {}, name: "get_global_stats" },
        priority: index + 1,
        rationale: `${domain} has active ${chaos ? "chaotic" : "unhealthy"} signals.`,
        remediation: `Inspect ${domain} resources and current sessions.`,
        title: `Inspect ${domain}`,
      })),
      title: chaos
        ? "Route Family chaos"
        : scenario.family === 3
          ? "Mixed domain health"
          : "All domains unhealthy",
    },
    last_significant_transition_at: now,
    top_bottleneck: hotspots[0],
  };
}

function statsForScenario(body: JsonObject, scenario: FamilyScenario) {
  const transformed = transformObject(body, scenario.family, scenario);
  const sourceDomains = asObject(body.domains);

  return {
    ...transformed,
    broker: transformValue(body.broker, "broker", scenario.family, scenario),
    diagnostics: globalDiagnostics(asObject(body.diagnostics), scenario),
    domains: Object.fromEntries(
      domains.map((domain) => [
        domain,
        transformValue(sourceDomains[domain] ?? {}, domain, scenario.family, scenario, domain),
      ]),
    ),
  };
}

function topologyStateFor(state: MockDomainState) {
  if (state === "idle") return "quiet";
  if (state === "healthy") return "flowing";
  if (state === "chaos") return "blocked";
  return "pressure";
}

function laneForScenario(entry: unknown, scenario: FamilyScenario) {
  const lane = asObject(entry);
  const domain = isDomain(lane.id) ? lane.id : "queue";
  const state = scenario.domainStates[domain];
  const topologyState = topologyStateFor(state);
  const scopedLane = transformObject(lane, scenario.family, scenario, domain);

  return {
    ...scopedLane,
    diagnostics: diagnosticForState(asObject(lane.diagnostics), state, domain),
    state: topologyState,
    top_scoped_resources:
      state === "idle"
        ? []
        : asArray(scopedLane.top_scoped_resources).map((resource) =>
            Object.assign({}, resource, { state: topologyState }),
          ),
  };
}

function connectionForScenario(entry: unknown, scenario: FamilyScenario) {
  const connection = asObject(entry);
  const source = typeof connection.source === "string" ? connection.source : "";
  const domain = domains.find((candidate) => source === `domain:${candidate}`);

  return { ...connection, state: topologyStateFor(stateForDomain(scenario, domain)) };
}

function topologyForScenario(body: JsonObject, scenario: FamilyScenario) {
  const transformed = transformObject(body, scenario.family, scenario);
  const firstGroup = asObject(asArray(body.session_groups)[0]);
  const scopedSessions = sessionsForScenario(
    { sessions: firstGroup.representative_sessions ?? [] },
    scenario,
  ).sessions;

  const lanes = asArray(body.lanes).map((entry) => laneForScenario(entry, scenario));
  const sourceConnections = asObject(transformed.connections);
  const connectionItems = asArray(sourceConnections.items).map((entry) =>
    connectionForScenario(entry, scenario),
  );
  const connections =
    scenario.state === "idle"
      ? { items: [], limit: 20, total: 0, truncated: false }
      : {
          ...sourceConnections,
          items: connectionItems,
          total: connectionItems.length,
          truncated: false,
        };

  return {
    ...transformed,
    connections,
    diagnostics: globalDiagnostics(asObject(body.diagnostics), scenario),
    lanes,
    session_groups:
      scenario.state === "idle"
        ? []
        : [
            {
              max_idle_seconds: scenario.state === "chaos" ? 133 : 21,
              messages_received: scenario.state === "chaos" ? 91_000 : 4_200,
              messages_sent: scenario.state === "chaos" ? 144_000 : 5_600,
              representative_sessions: scopedSessions.slice(0, 3),
              route_family: scenario.family,
              sessions: scopedSessions.length,
              transports: ["ws", "tcp"],
            },
          ],
  };
}

function metricsForScenario(body: JsonObject, scenario: FamilyScenario) {
  const samples = asArray(body.samples);

  return {
    ...body,
    family: scenario.family,
    samples: samples.map((entry) => {
      const sample = asObject(entry);
      const name = typeof sample.name === "string" ? sample.name : "";
      const domain = domains.find((candidate) => name.includes(`_${candidate}_`));
      const state = stateForDomain(scenario, domain);

      return Object.assign({}, sample, {
        labels: { ...asObject(sample.labels), family: scenario.family.toString() },
        value:
          typeof sample.value === "number" ? scaleNumber(sample.value, name, state) : sample.value,
      });
    }),
  };
}

function domainBodyForScenario(
  body: JsonObject,
  scenario: FamilyScenario,
  domain: Domain,
  path: string,
) {
  const state = scenario.domainStates[domain];
  const transformed = transformObject(body, scenario.family, scenario, domain);

  if (state === "idle") {
    return transformed;
  }

  if (state === "healthy") {
    if (path.endsWith("/dead-letters")) return { ...transformed, messages: [] };
    if (path.endsWith("/pending")) return { ...transformed, requests: [] };
    if (path.endsWith("/missed")) return { ...transformed, observations: [] };
    if (path.endsWith("/calls") && Array.isArray(transformed.observations)) {
      return {
        ...transformed,
        observations: transformed.observations.filter(
          (entry) => asObject(entry).state !== "pending",
        ),
      };
    }
  }

  return transformed;
}

export function applyFamilyScenario(
  response: MockResponse,
  family: number,
  path: string,
  domain?: Domain,
) {
  if (!response.headers["content-type"]?.includes("application/json") || response.body === "") {
    return response;
  }

  let body: unknown;
  try {
    body = JSON.parse(response.body);
  } catch {
    return response;
  }

  if (!isJsonObject(body)) return response;

  const scenario = scenarioForFamily(family);
  let scenarioBody: JsonObject;

  if (path.endsWith("/stats") && domain === undefined) {
    scenarioBody = statsForScenario(body, scenario);
  } else if (path.endsWith("/topology")) {
    scenarioBody = topologyForScenario(body, scenario);
  } else if (path.endsWith("/troubleshooting")) {
    scenarioBody = globalDiagnostics(body, scenario);
  } else if (path.endsWith("/sessions")) {
    scenarioBody = sessionsForScenario(body, scenario);
  } else if (path.endsWith("/metrics")) {
    scenarioBody = metricsForScenario(body, scenario);
  } else if (domain === undefined) {
    scenarioBody = transformObject(body, scenario.family, scenario);
    if (scenario.state === "idle" && Array.isArray(scenarioBody.results)) {
      scenarioBody = { ...scenarioBody, results: [] };
    }
  } else {
    scenarioBody = domainBodyForScenario(body, scenario, domain, path);
  }

  return json(scenarioBody, response.status);
}

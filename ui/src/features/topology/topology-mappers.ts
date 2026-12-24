import type {
  MessagingTopology,
  SessionInfo,
  TopologyConnection as TopologyConnectionDto,
  TopologyLane as TopologyLaneDto,
  TopologyScope as TopologyScopeDto,
} from "@/adapters";
import {
  type MessagingTopologyOverview,
  type TopologyConnection,
  type TopologyCounter,
  type TopologyDomain,
  type TopologyLane,
  type TopologyScope,
  type TopologyScopedResource,
  type TopologySelection,
  type TopologyState,
  type TopologyTrendPoint,
  type TrendDirection,
} from "./topology-models";
import {
  currentRouteFamilySegment,
  domainHref,
  domainResourceHref,
} from "@/shared/navigation/domains";
import { hasText } from "@/shared/present";
import { lastOf } from "@/shared/arrays";
import { sorted } from "@/shared/arrays";
import type { DeepReadonly } from "@/shared/types";

const LANE_ORDER: TopologyDomain[] = [
  "queue",
  "rpc",
  "notice",
  "schedule",
  "stream",
  "lease",
  "kv",
];
const TREND_HISTORY_LIMIT = 12;

const selectionPrefix = {
  connection: "connection:",
  lane: "lane:",
  resource: "resource:",
  sessionGroup: "session-family:",
} as const;

export const topologyDomainDescriptions: Record<TopologyDomain, string> = {
  kv: "Current authoritative state",
  lease: "Ephemeral ownership coordination",
  notice: "Live ephemeral fanout",
  queue: "Durable work delivery",
  rpc: "Live request/response",
  schedule: "Durable timing intent",
  stream: "Durable history and replay",
};

const stateRank: Record<TopologyState, number> = {
  quiet: 0,
  flowing: 1,
  pressure: 2,
  blocked: 3,
};

export function isTopologyDomain(value: string | undefined): value is TopologyDomain {
  return LANE_ORDER.some((domain) => domain === value);
}

function mapCounter(counter: {
  readonly key: string;
  readonly label: string;
  readonly value: number;
}): TopologyCounter {
  return {
    key: counter.key,
    label: counter.label,
    value: counter.value,
  };
}

function mapScope(scope: Readonly<TopologyScopeDto>): TopologyScope {
  return {
    area: scope.area,
    operation: scope.operation,
    pattern: scope.pattern,
    realm: scope.realm,
    resource: scope.resource,
    route: scope.route,
    routeFamily: scope.route_family,
    sessionId: scope.session_id,
  };
}

function mapSession(session: Readonly<SessionInfo>) {
  return {
    connectedAt: session.connected_at,
    idleSeconds: session.idle_seconds,
    identityClaim: session.identity_claim,
    identityValue: session.identity_value,
    key: session.session_id ?? `${session.route_family ?? "unknown"}:${session.connected_at ?? ""}`,
    messagesReceived: session.messages_received,
    messagesSent: session.messages_sent,
    remoteAddress: session.remote_addr,
    routeFamily: session.route_family,
    sessionId: session.session_id,
    subject: session.subject,
    transport: session.transport,
  };
}

export function topologyLaneSelectionId(laneId: TopologyDomain) {
  return `${selectionPrefix.lane}${laneId}`;
}

export function topologyLaneIdFromSelectionId(selectionId: string) {
  if (!selectionId.startsWith(selectionPrefix.lane)) {
    return null;
  }

  const laneId = selectionId.slice(selectionPrefix.lane.length);
  return isTopologyDomain(laneId) ? laneId : null;
}

export function topologyResourceSelectionId(resourceId: string) {
  return `${selectionPrefix.resource}${resourceId}`;
}

export function topologyConnectionSelectionId(connectionId: string) {
  return `${selectionPrefix.connection}${connectionId}`;
}

export function topologySessionGroupSelectionId(routeFamily: number) {
  return `${selectionPrefix.sessionGroup}${routeFamily}`;
}

function domainForConnection(connection: DeepReadonly<TopologyConnectionDto>): TopologyDomain {
  if (connection.kind.startsWith("queue_")) return "queue";
  if (connection.kind.startsWith("rpc_")) return "rpc";
  if (connection.kind.startsWith("notice_")) return "notice";
  if (connection.kind.startsWith("schedule_")) return "schedule";
  if (connection.kind.startsWith("stream_")) return "stream";
  if (connection.kind.startsWith("lease_")) return "lease";
  if (connection.kind.startsWith("kv_")) return "kv";

  const brokerFlowTarget = connection.target.replace("domain:", "");
  return isTopologyDomain(brokerFlowTarget) ? brokerFlowTarget : "queue";
}

export function topologyScopeHref(
  domain: TopologyDomain,
  scope: TopologyScope,
  requestFamily?: string,
): string {
  const family = scope.routeFamily?.toString() ?? requestFamily;

  if (!hasText(scope.realm) || !hasText(scope.area) || !hasText(scope.resource)) {
    return domainHref(domain, family);
  }

  return domainResourceHref(
    domain,
    {
      area: scope.area,
      realm: scope.realm,
      resource: scope.resource,
    },
    family,
  );
}

function mapResource(
  domain: TopologyDomain,
  resource: DeepReadonly<TopologyLaneDto["top_scoped_resources"][number]>,
  family: string,
): TopologyScopedResource {
  const scope = mapScope(resource.scope);

  return {
    counters: resource.counters.map(mapCounter),
    domain,
    href: topologyScopeHref(domain, scope, family),
    id: resource.id,
    label: resource.label,
    scope,
    state: resource.state,
  };
}

function mapLane(lane: DeepReadonly<TopologyLaneDto>, family: string): TopologyLane {
  const domain: TopologyDomain = lane.id;

  return {
    activityPerSecond: lane.activity_per_second,
    consumers: lane.consumers,
    counters: lane.counters.map(mapCounter),
    diagnostics: lane.diagnostics,
    href: domainHref(domain, family),
    id: domain,
    observers: lane.observers,
    resources: lane.top_scoped_resources.map((resource) => mapResource(domain, resource, family)),
    state: lane.state,
    title: lane.title,
  };
}

function mapConnection(
  connection: DeepReadonly<TopologyConnectionDto>,
  family: string,
): TopologyConnection {
  const domain = domainForConnection(connection);
  const scope = mapScope(connection.scope);

  return {
    counters: connection.metrics.map(mapCounter),
    domain,
    href: topologyScopeHref(domain, scope, family),
    id: connection.id,
    kind: connection.kind,
    label: connection.label,
    scope,
    source: connection.source,
    state: connection.state,
    target: connection.target,
  };
}

export function mapMessagingTopology(
  dto: DeepReadonly<MessagingTopology>,
  family = currentRouteFamilySegment(),
): MessagingTopologyOverview {
  return {
    broker: {
      connections: dto.broker.connections,
      messagesPerSecond: dto.broker.messages_per_second,
      realms: dto.broker.realms,
      routerBackpressureTotal: dto.broker.router_backpressure_total,
      routerHighLaneBackpressureTotal: dto.broker.router_high_lane_backpressure_total,
      sessions: dto.broker.sessions,
      uptimeSeconds: dto.broker.uptime_seconds,
    },
    connections: {
      items: dto.connections.items.map((connection) => mapConnection(connection, family)),
      limit: dto.connections.limit,
      total: dto.connections.total,
      truncated: dto.connections.truncated,
    },
    diagnostics: dto.diagnostics,
    fetchedAt: new Date().toISOString(),
    generatedAt: dto.generated_at,
    lanes: dto.lanes.map((lane) => mapLane(lane, family)),
    unavailableFields: dto.unavailable_fields ?? [],
    sessionGroups: dto.session_groups.map((group) => ({
      maxIdleSeconds: group.max_idle_seconds,
      messagesReceived: group.messages_received,
      messagesSent: group.messages_sent,
      representativeSessions: group.representative_sessions.map(mapSession),
      routeFamily: group.route_family,
      sessions: group.sessions,
      transports: group.transports,
    })),
  };
}

function lanePressureScore(lane: DeepReadonly<TopologyLane>) {
  return (
    stateRank[lane.state] * 1_000 + lane.counters.reduce((sum, counter) => sum + counter.value, 0)
  );
}

function counterScore(counters: readonly TopologyCounter[]) {
  return counters.reduce((sum, counter) => sum + counter.value, 0);
}

function compareTopologyPressure(
  left: {
    readonly counters: readonly TopologyCounter[];
    readonly label?: string;
    readonly state: TopologyState;
  },
  right: {
    readonly counters: readonly TopologyCounter[];
    readonly label?: string;
    readonly state: TopologyState;
  },
) {
  const rankDelta = stateRank[right.state] - stateRank[left.state];
  if (rankDelta !== 0) return rankDelta;

  const scoreDelta = counterScore(right.counters) - counterScore(left.counters);
  if (scoreDelta !== 0) return scoreDelta;

  return (left.label ?? "").localeCompare(right.label ?? "");
}

export function topTopologyResources(topology: DeepReadonly<MessagingTopologyOverview>, limit = 6) {
  const resources = topology.lanes.flatMap((lane) => lane.resources);

  return sorted(resources, compareTopologyPressure).slice(0, limit);
}

export function topologyConnectionKindLabel(kind: string) {
  return kind.split("_").join(" ");
}

export function topologyTrendPoint(
  topology: DeepReadonly<MessagingTopologyOverview>,
): TopologyTrendPoint {
  return {
    generatedAt: topology.generatedAt,
    lanePressure: Object.fromEntries(
      topology.lanes.map((lane) => [lane.id, lanePressureScore(lane)]),
    ),
    messagesPerSecond: topology.broker.messagesPerSecond,
    sessions: topology.broker.sessions,
  };
}

export function appendTopologyTrendPoint(
  history: readonly TopologyTrendPoint[],
  topology: DeepReadonly<MessagingTopologyOverview>,
): readonly TopologyTrendPoint[] {
  const point = topologyTrendPoint(topology);
  const last = history.length > 0 ? lastOf(history) : undefined;

  if (last?.generatedAt === point.generatedAt) {
    return history;
  }

  return [...history, point].slice(-TREND_HISTORY_LIMIT);
}

function trendFromValues(previous: number, current: number): TrendDirection {
  const delta = current - previous;

  if (Math.abs(delta) < 0.01) return "stable";
  return delta > 0 ? "rising" : "falling";
}

export function topologyTrendDirection(
  history: readonly TopologyTrendPoint[],
  metric: "messagesPerSecond" | "sessions",
): TrendDirection {
  if (history.length < 2) return "stable";

  return trendFromValues(history[0][metric], lastOf(history)[metric]);
}

export function laneTrendDirection(
  history: readonly TopologyTrendPoint[],
  laneId: TopologyDomain,
): TrendDirection {
  if (history.length < 2) return "stable";

  return trendFromValues(
    history[0].lanePressure[laneId] ?? 0,
    lastOf(history).lanePressure[laneId] ?? 0,
  );
}

function strongestLane(topology: DeepReadonly<MessagingTopologyOverview>) {
  return topology.lanes.length > 0 ? sorted(topology.lanes, compareTopologyPressure)[0] : undefined;
}

export function defaultTopologySelectionId(topology: DeepReadonly<MessagingTopologyOverview>) {
  const bottleneckDomain = topology.diagnostics.top_bottleneck?.domain;
  const bottleneckLane = isTopologyDomain(bottleneckDomain)
    ? topology.lanes.find((lane) => lane.id === bottleneckDomain)
    : undefined;

  if (bottleneckLane && bottleneckLane.state !== "quiet") {
    return topologyLaneSelectionId(bottleneckLane.id);
  }

  const lane = strongestLane(topology);
  return lane !== undefined && lane.state !== "quiet" ? topologyLaneSelectionId(lane.id) : "broker";
}

function selectionDescriptionForState(state: TopologyState) {
  if (state === "blocked") return "Bottleneck visible in the current broker snapshot.";
  if (state === "pressure") return "Pressure visible in the current broker snapshot.";
  if (state === "flowing") return "Current broker-visible activity is flowing.";
  return "No current broker-visible activity or pressure.";
}

function brokerSelection(topology: DeepReadonly<MessagingTopologyOverview>): TopologySelection {
  return {
    counters: [
      { key: "sessions", label: "Sessions", value: topology.broker.sessions },
      { key: "connections", label: "Connections", value: topology.broker.connections },
      {
        key: "messages_per_second",
        label: "Messages/sec",
        value: topology.broker.messagesPerSecond,
      },
      { key: "realms", label: "Realms", value: topology.broker.realms.length },
      {
        key: "router_backpressure",
        label: "Router backpressure",
        value: topology.broker.routerBackpressureTotal,
      },
    ],
    description: topology.diagnostics.incident_summary?.explanation ?? "Broker snapshot.",
    id: "broker",
    kind: "broker",
    state:
      topology.diagnostics.incident_summary?.severity === "informational" ? "flowing" : "pressure",
    title: "Fitz broker",
  };
}

function sessionGroupSelection(
  topology: DeepReadonly<MessagingTopologyOverview>,
  selectionId: string,
): TopologySelection | null {
  const routeFamily = Number(selectionId.slice(selectionPrefix.sessionGroup.length));
  const group = topology.sessionGroups.find((entry) => entry.routeFamily === routeFamily);

  if (!group) return null;

  return {
    counters: [
      { key: "sessions", label: "Sessions", value: group.sessions },
      { key: "messages_received", label: "Received", value: group.messagesReceived },
      { key: "messages_sent", label: "Sent", value: group.messagesSent },
      { key: "max_idle_seconds", label: "Max idle", value: group.maxIdleSeconds },
    ],
    description: `${group.transports.join(", ") || "No transports reported"} in route family ${group.routeFamily}.`,
    id: selectionId,
    kind: "session_group",
    state: group.sessions > 0 ? "flowing" : "quiet",
    title: `Route Family ${group.routeFamily}`,
  };
}

function laneSelection(
  topology: DeepReadonly<MessagingTopologyOverview>,
  selectionId: string,
): TopologySelection | null {
  const laneId = topologyLaneIdFromSelectionId(selectionId);
  const lane = laneId ? topology.lanes.find((entry) => entry.id === laneId) : undefined;

  if (!lane) return null;

  return {
    counters: lane.counters,
    description:
      lane.diagnostics.explanation_hints?.[0] ?? selectionDescriptionForState(lane.state),
    href: lane.href,
    id: selectionId,
    kind: "lane",
    state: lane.state,
    title: lane.title,
  };
}

function resourceSelection(
  topology: DeepReadonly<MessagingTopologyOverview>,
  selectionId: string,
): TopologySelection | null {
  const resourceId = selectionId.slice(selectionPrefix.resource.length);
  const resource = topology.lanes
    .flatMap((lane) => lane.resources)
    .find((entry) => entry.id === resourceId);

  if (!resource) return null;

  return {
    counters: resource.counters,
    description: selectionDescriptionForState(resource.state),
    href: resource.href,
    id: selectionId,
    kind: "resource",
    scope: resource.scope,
    state: resource.state,
    title: resource.label,
  };
}

function connectionSelection(
  topology: DeepReadonly<MessagingTopologyOverview>,
  selectionId: string,
): TopologySelection | null {
  const connectionId = selectionId.slice(selectionPrefix.connection.length);
  const connection = topology.connections.items.find((entry) => entry.id === connectionId);

  if (!connection) return null;

  return {
    counters: connection.counters,
    description: topologyConnectionKindLabel(connection.kind),
    href: connection.href,
    id: selectionId,
    kind: "connection",
    scope: connection.scope,
    state: connection.state,
    title: connection.label,
  };
}

export function resolveTopologySelection(
  topology: DeepReadonly<MessagingTopologyOverview>,
  requestedId: string | null | undefined,
): TopologySelection {
  const selectionId = requestedId ?? defaultTopologySelectionId(topology);
  const kinds = [
    [selectionPrefix.sessionGroup, sessionGroupSelection],
    [selectionPrefix.lane, laneSelection],
    [selectionPrefix.resource, resourceSelection],
    [selectionPrefix.connection, connectionSelection],
  ] as const;
  const kind = kinds.find(([prefix]) => selectionId.startsWith(prefix));

  return kind?.[1](topology, selectionId) ?? brokerSelection(topology);
}

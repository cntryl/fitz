import type { DiagnosticSnapshot, GlobalTroubleshootingDiagnostics } from "@/adapters";
import type { ActiveSession } from "@/features/session/session-models";
import type { DeepReadonly } from "@/shared/types";
import type { Unanswered } from "@/shared/unanswered";

export type TopologyDomain = "queue" | "rpc" | "notice" | "schedule" | "stream" | "lease" | "kv";
export type TopologyState = "quiet" | "flowing" | "pressure" | "blocked";
export type TrendDirection = "falling" | "rising" | "stable";

export interface TopologyBroker {
  readonly connections: number;
  readonly messagesPerSecond: number;
  readonly realms: readonly string[];
  readonly routerBackpressureTotal: number;
  readonly routerHighLaneBackpressureTotal: number;
  readonly sessions: number;
  readonly uptimeSeconds: number;
}

export interface TopologyCounter {
  readonly key: string;
  readonly label: string;
  readonly value: number;
}

export interface TopologyScope {
  readonly area?: string;
  readonly operation?: string;
  readonly pattern?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly route?: string;
  readonly routeFamily?: number;
  readonly sessionId?: string;
}

export interface TopologySessionGroup {
  readonly maxIdleSeconds: number;
  readonly messagesReceived: number;
  readonly messagesSent: number;
  readonly representativeSessions: readonly ActiveSession[];
  readonly routeFamily: number;
  readonly sessions: number;
  readonly transports: readonly string[];
}

export interface TopologyScopedResource {
  readonly counters: readonly TopologyCounter[];
  readonly domain: TopologyDomain;
  readonly href: string;
  readonly id: string;
  readonly label: string;
  readonly scope: TopologyScope;
  readonly state: TopologyState;
}

export interface TopologyLane {
  readonly activityPerSecond: number;
  readonly consumers: number;
  readonly counters: readonly TopologyCounter[];
  readonly diagnostics: DeepReadonly<DiagnosticSnapshot>;
  readonly href: string;
  readonly id: TopologyDomain;
  readonly observers: number;
  readonly resources: readonly TopologyScopedResource[];
  readonly state: TopologyState;
  readonly title: string;
}

export interface TopologyConnection {
  readonly counters: readonly TopologyCounter[];
  readonly domain: TopologyDomain;
  readonly href: string;
  readonly id: string;
  readonly kind: string;
  readonly label: string;
  readonly scope: TopologyScope;
  readonly source: string;
  readonly state: TopologyState;
  readonly target: string;
}

export interface TopologyConnectionPage {
  readonly items: readonly TopologyConnection[];
  readonly limit: number;
  readonly total: number;
  readonly truncated: boolean;
}

export interface MessagingTopologyOverview {
  readonly unanswered?: Unanswered;
  readonly broker: TopologyBroker;
  readonly connections: TopologyConnectionPage;
  readonly diagnostics: DeepReadonly<GlobalTroubleshootingDiagnostics>;
  readonly fetchedAt: string;
  readonly generatedAt: string;
  readonly lanes: readonly TopologyLane[];
  readonly sessionGroups: readonly TopologySessionGroup[];
  /** JSON pointers, as the API gives them, to values that were not measured. */
  readonly unavailableFields?: readonly string[];
}

export interface TopologyTrendPoint {
  readonly generatedAt: string;
  readonly lanePressure: Partial<Readonly<Record<TopologyDomain, number>>>;
  readonly messagesPerSecond: number;
  readonly sessions: number;
}

export type TopologySelection =
  | {
      readonly counters: readonly TopologyCounter[];
      readonly description: string;
      readonly href?: string;
      readonly id: string;
      readonly kind: "broker";
      readonly state: TopologyState;
      readonly title: string;
    }
  | {
      readonly counters: readonly TopologyCounter[];
      readonly description: string;
      readonly id: string;
      readonly kind: "session_group";
      readonly state: TopologyState;
      readonly title: string;
    }
  | {
      readonly counters: readonly TopologyCounter[];
      readonly description: string;
      readonly href: string;
      readonly id: string;
      readonly kind: "lane";
      readonly scope?: TopologyScope;
      readonly state: TopologyState;
      readonly title: string;
    }
  | {
      readonly counters: readonly TopologyCounter[];
      readonly description: string;
      readonly href: string;
      readonly id: string;
      readonly kind: "resource";
      readonly scope: TopologyScope;
      readonly state: TopologyState;
      readonly title: string;
    }
  | {
      readonly counters: readonly TopologyCounter[];
      readonly description: string;
      readonly href: string;
      readonly id: string;
      readonly kind: "connection";
      readonly scope: TopologyScope;
      readonly state: TopologyState;
      readonly title: string;
    };

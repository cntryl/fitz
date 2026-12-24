import {
  apiParams,
  apiParamsQuery,
  apiv1,
  type LeaseResourceEntry,
  type NoticeResourceEntry,
  type ResourceEntry,
  type RpcResourceEntry,
  type ScheduleResourceEntry,
  type StreamResourceEntry,
} from "@/adapters";
import { unwrapResponse, type ServiceRequestOptions } from "@/shared/errors/api";
import type { DomainId } from "./resource-models";
import { namePageQuery } from "./name-page";
import type { Unanswered } from "@/shared/unanswered";

export type InventoryResourceEntry = Partial<
  ResourceEntry &
    LeaseResourceEntry &
    NoticeResourceEntry &
    RpcResourceEntry &
    ScheduleResourceEntry &
    StreamResourceEntry
> & { readonly operation?: string; readonly resource: string };

/** One page of a list. The KV and Stream lists are whole. */
export interface InventoryList<Entry> {
  readonly unanswered?: Unanswered;
  readonly entries: readonly Entry[];
  readonly nextAfter?: string;
}

export interface ResourceInventoryAdapter {
  readonly domain: DomainId;
  listRealms(
    family: string,
    options: ServiceRequestOptions,
    after?: string,
  ): Promise<InventoryList<{ readonly realm: string }>>;
  listAreas(
    realm: string,
    family: string,
    options: ServiceRequestOptions,
    after?: string,
  ): Promise<InventoryList<{ readonly area: string }>>;
  listResources(
    ref: { readonly area: string; readonly realm: string },
    family: string,
    options: ServiceRequestOptions,
    after?: string,
  ): Promise<InventoryList<InventoryResourceEntry>>;
}

export const resourceInventoryAdapterRegistry = {
  kv: {
    domain: "kv",
    async listRealms(family, options) {
      const list = unwrapResponse(
        await apiv1.listKvRealms(apiParams({ family }, options)),
        "Unable to load KV realms",
      );
      return { entries: list.realms };
    },
    async listAreas(realm, family, options) {
      const list = unwrapResponse(
        await apiv1.listKvAreas(apiParams({ family, realm }, options)),
        "Unable to load KV areas",
      );
      return { entries: list.areas };
    },
    async listResources(ref, family, options) {
      const list = unwrapResponse(
        await apiv1.listKvResources(
          apiParams({ area: ref.area, family, realm: ref.realm }, options),
        ),
        "Unable to load KV resources",
      );
      return { entries: list.resources };
    },
  },
  lease: {
    domain: "lease",
    async listRealms(family, options, after) {
      const page = unwrapResponse(
        await apiv1.listLeaseRealms(apiParamsQuery({ family }, namePageQuery(after), options)),
        "Unable to load lease realms",
      );
      return { entries: page.realms, nextAfter: page.next_cursor };
    },
    async listAreas(realm, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listLeaseAreas(
          apiParamsQuery({ family, realm }, namePageQuery(after), options),
        ),
        "Unable to load lease areas",
      );
      return { entries: page.areas, nextAfter: page.next_cursor };
    },
    async listResources(ref, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listLeaseResources(
          apiParamsQuery(
            { area: ref.area, family, realm: ref.realm },
            namePageQuery(after),
            options,
          ),
        ),
        "Unable to load lease resources",
      );
      return { entries: page.resources, nextAfter: page.next_cursor };
    },
  },
  notice: {
    domain: "notice",
    async listRealms(family, options, after) {
      const page = unwrapResponse(
        await apiv1.listNoticeRealms(apiParamsQuery({ family }, namePageQuery(after), options)),
        "Unable to load notice realms",
      );
      return { entries: page.realms, nextAfter: page.next_cursor };
    },
    async listAreas(realm, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listNoticeAreas(
          apiParamsQuery({ family, realm }, namePageQuery(after), options),
        ),
        "Unable to load notice areas",
      );
      return { entries: page.areas, nextAfter: page.next_cursor };
    },
    async listResources(ref, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listNoticeResources(
          apiParamsQuery(
            { area: ref.area, family, realm: ref.realm },
            namePageQuery(after),
            options,
          ),
        ),
        "Unable to load notice resources",
      );
      return { entries: page.resources, nextAfter: page.next_cursor };
    },
  },
  rpc: {
    domain: "rpc",
    async listRealms(family, options, after) {
      const page = unwrapResponse(
        await apiv1.listRpcRealms(apiParamsQuery({ family }, namePageQuery(after), options)),
        "Unable to load RPC realms",
      );
      return {
        entries: page.realms,
        nextAfter: page.next_cursor,
        unanswered: page.unanswered,
      };
    },
    async listAreas(realm, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listRpcAreas(apiParamsQuery({ family, realm }, namePageQuery(after), options)),
        "Unable to load RPC areas",
      );
      return {
        entries: page.areas,
        nextAfter: page.next_cursor,
        unanswered: page.unanswered,
      };
    },
    async listResources(ref, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listRpcResources(
          apiParamsQuery(
            { area: ref.area, family, realm: ref.realm },
            namePageQuery(after),
            options,
          ),
        ),
        "Unable to load RPC resources",
      );
      return {
        entries: page.resources,
        nextAfter: page.next_cursor,
        unanswered: page.unanswered,
      };
    },
  },
  schedule: {
    domain: "schedule",
    async listRealms(family, options, after) {
      const page = unwrapResponse(
        await apiv1.listScheduleRealms(apiParamsQuery({ family }, namePageQuery(after), options)),
        "Unable to load schedule realms",
      );
      return { entries: page.realms, nextAfter: page.next_cursor };
    },
    async listAreas(realm, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listScheduleAreas(
          apiParamsQuery({ family, realm }, namePageQuery(after), options),
        ),
        "Unable to load schedule areas",
      );
      return { entries: page.areas, nextAfter: page.next_cursor };
    },
    async listResources(ref, family, options, after) {
      const page = unwrapResponse(
        await apiv1.listScheduleResources(
          apiParamsQuery(
            { area: ref.area, family, realm: ref.realm },
            namePageQuery(after),
            options,
          ),
        ),
        "Unable to load schedule resources",
      );
      return { entries: page.resources, nextAfter: page.next_cursor };
    },
  },
  stream: {
    domain: "stream",
    async listRealms(family, options) {
      const list = unwrapResponse(
        await apiv1.listStreamRealms(apiParams({ family }, options)),
        "Unable to load stream realms",
      );
      return { entries: list.realms };
    },
    async listAreas(realm, family, options) {
      const list = unwrapResponse(
        await apiv1.listStreamAreas(apiParams({ family, realm }, options)),
        "Unable to load stream areas",
      );
      return { entries: list.areas };
    },
    async listResources(ref, family, options) {
      const list = unwrapResponse(
        await apiv1.listStreamResources(
          apiParams({ area: ref.area, family, realm: ref.realm }, options),
        ),
        "Unable to load stream resources",
      );
      return { entries: list.resources };
    },
  },
} satisfies Record<DomainId, ResourceInventoryAdapter>;

export function getResourceInventoryAdapter(domain: DomainId): ResourceInventoryAdapter {
  return resourceInventoryAdapterRegistry[domain];
}

import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { apiParams, apiv1 } from "@/adapters";
import { unwrapResponse } from "@/shared/errors/api";
import { mapActivity, type ActivityReport } from "./activity-model";

const activityQueries = queryScope("activity");
export const ACTIVITY_KEY = activityQueries.key("overview");

const activityQuery = defineQuery<{ family: string }, ActivityReport>({
  key: ({ family }) => activityQueries.key("overview", family),
  fetch: async ({ family }, { signal }) => {
    const response = await apiv1.getFamilyActivity(apiParams({ family }, { signal }));
    const data = unwrapResponse(response, "Unable to load domain activity");
    if (data.route_family !== Number(family)) {
      throw new Error("Activity belongs to a different Route Family");
    }
    return mapActivity(data);
  },
});

export function createActivityQuery(family: string) {
  return createQuery(activityQuery, { family });
}

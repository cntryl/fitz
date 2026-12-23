import { createMutation, queryScope } from "@askrjs/askr/data";
import type { ScheduleRunNowResponse } from "@/adapters";
import { scheduleService } from "./schedule-service";

const schedules = queryScope("schedule");

export function createRunScheduleNowMutation(
  request: Parameters<typeof scheduleService.runScheduleNow>[0],
) {
  const { routeFamily, realm, area, resource, operation } = request;
  return createMutation<undefined, ScheduleRunNowResponse>({
    key: schedules.key("run-now", routeFamily, realm, area, resource, operation),
    action: (_, { signal }) => scheduleService.runScheduleNow(request, { signal }),
  });
}

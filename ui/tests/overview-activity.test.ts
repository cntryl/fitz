import { describe, expect, it } from "vite-plus/test";
import { mapActivity, windowTotals } from "@/features/overview/activity-model";
import { familyActivity } from "../dev/mock-api/activity";

describe("Overview activity", () => {
  it("adds the final one, two and six groups for the three rolling windows", () => {
    const stream = mapActivity(familyActivity(1)).rows.stream;

    expect(windowTotals(stream, 5)).toEqual([2640, 3580]);
    expect(windowTotals(stream, 10)).toEqual([4820, 6340]);
    expect(windowTotals(stream, 30)).toEqual([11990, 15250]);
  });

  it("keeps a measured zero and withholds only windows that contain a gap", () => {
    const snapshot = familyActivity(1);
    snapshot.domains.stream = {
      coverage: "interrupted",
      buckets: [null, null, null, null, { written: 5, read: 4 }, { written: 0, read: 0 }],
    };
    const stream = mapActivity(snapshot).rows.stream;

    expect(windowTotals(stream, 5)).toEqual([0, 0]);
    expect(windowTotals(stream, 10)).toEqual([5, 4]);
    expect(windowTotals(stream, 30)).toBeNull();
  });

  it("keeps every domain's two measures in their published order", () => {
    const { rows } = mapActivity(familyActivity(1));
    expect(Object.values(rows).map((row) => windowTotals(row, 5))).toEqual([
      [2640, 3580],
      [744, 724],
      [371, 367],
      [425, 1780],
      [111, 685],
      [76, 72],
      [29, 26],
    ]);
  });
});

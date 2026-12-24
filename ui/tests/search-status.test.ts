import { describe, expect, it } from "vite-plus/test";
import type { AdminSearchResults } from "@/features/search/search-models";
import { describeSearch } from "@/features/search/search-status";
import { domainDefinitions } from "@/shared/navigation/domains";

type SearchedDomain = Readonly<AdminSearchResults["domains"][number]>;

function results(domains: readonly SearchedDomain[]): AdminSearchResults {
  return {
    domains: [...domains],
    limit: 20,
    query: "prod/ord",
    results: [],
    total: 0,
    truncated: domains.some(
      (domain) => domain.nextCursor !== undefined || domain.unavailable !== undefined,
    ),
  };
}

describe("describeSearch", () => {
  it("says that nothing matches after every domain was searched", () => {
    // Arrange
    const search = results([{ domain: "queue" }]);

    // Act
    const status = describeSearch(search);

    // Assert
    expect(status.emptyTitle).toBe("No names start with prod/ord");
  });

  it("says which id was not found", () => {
    // Arrange
    const search = { ...results([{ domain: "queue" }]), id: "77", query: "" };

    // Act
    const status = describeSearch(search);

    // Assert
    expect(status.emptyTitle).toBe("Nothing in memory has the id 77");
  });

  it("does not say that nothing matches while a domain was not searched", () => {
    // Arrange
    const search = results([{ domain: "stream", unavailable: "Route families 1 have failed" }]);

    // Act
    const status = describeSearch(search);

    // Assert
    expect(status).toMatchObject({
      emptyTitle: "Search is incomplete",
      notes: ["Stream: Route families 1 have failed"],
    });
  });

  it("names the domains that hold more matches", () => {
    // Arrange
    const search = results([{ domain: "queue", nextCursor: "next" }, { domain: "rpc" }]);

    // Act
    const status = describeSearch(search);

    // Assert
    expect(status.notes).toEqual(["More matches in Queue."]);
  });
});

describe("domains with operation pages", () => {
  it("are those that the admin search lists operations for", () => {
    // Arrange
    const definitions = Object.values(domainDefinitions);

    // Act
    const withOperations = definitions
      .filter((domain) => (domain.routes.scopeLevels as readonly string[]).includes("operation"))
      .map((domain) => domain.segment)
      .toSorted();

    // Assert
    // The broker side: crates/fitz-server/src/api/admin/search/sources.rs.
    expect(withOperations).toEqual(["notice", "rpc", "schedule"]);
  });
});

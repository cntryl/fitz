import { For } from "@askrjs/askr/control";
import { Block, Card, CardContent, Grid, Skeleton } from "@askrjs/themes/components";

const rowWidths = ["74%", "56%", "65%", "48%"];
const summaryWidths = ["55%", "65%", "75%"];

function Rows({ list = false }: { readonly list?: boolean }) {
  return (
    <Block direction="column" borderTop>
      <For each={rowWidths} by={(width) => width} rowDeps={[list]}>
        {(width) => (
          <Block direction="column" padding="md" borderBottom>
            <Grid columns={list ? "1rem 1fr" : "3fr 1fr 1fr"} gap="md" align="center">
              {list ? <Skeleton /> : null}
              <Skeleton width={width} />
              {list ? null : (
                <>
                  <Skeleton width="55%" />
                  <Skeleton width="70%" />
                </>
              )}
            </Grid>
          </Block>
        )}
      </For>
    </Block>
  );
}

function Facts({ count }: { readonly count: number }) {
  return (
    <Block direction="column" gap="sm">
      <Skeleton width="9rem" height="1.25rem" />
      <div class="domain-facts">
        <For each={Array.from({ length: count }, (_, index) => index)} by={(id) => id} rowDeps={[]}>
          {() => (
            <Block paddingY="sm" paddingX="md" direction="column" gap="sm">
              <Skeleton width="75%" height="0.875rem" />
              <Skeleton width="45%" height="1.5rem" />
            </Block>
          )}
        </For>
      </div>
    </Block>
  );
}

function SummaryCards() {
  return (
    <div class="domain-summary-items">
      <For each={summaryWidths} by={(width) => width} rowDeps={[]}>
        {(width) => (
          <Card class="domain-summary-item" padding="sm">
            <CardContent>
              <Block direction="column" gap="lg">
                <Skeleton width={width} height="1.25rem" />
                <Skeleton width="25%" height="1.625rem" />
              </Block>
            </CardContent>
          </Card>
        )}
      </For>
    </div>
  );
}

export type QuerySkeletonProps =
  | {
      readonly layout?:
        | "table"
        | "inventory"
        | "list"
        | "summary"
        | "sessions"
        | "overview"
        | "metrics"
        | "form";
    }
  | { readonly layout: "facts" | "detail"; readonly factCount: number };

export default function QuerySkeleton(props: QuerySkeletonProps) {
  switch (props.layout) {
    case "inventory":
      return (
        <div class="domain-section">
          <Skeleton width="8rem" height="1.25rem" />
          <div class="domain-inventory-toolbar">
            <div class="domain-inventory-search-shell">
              <Skeleton height="2.5rem" />
            </div>
          </div>
          <Rows />
        </div>
      );
    case "facts":
      return <Facts count={props.factCount} />;
    case "detail":
      return (
        <Block direction="column" gap="md">
          <Facts count={props.factCount} />
          <Skeleton width="12rem" height="1.25rem" />
          <Rows />
        </Block>
      );
    case "list":
      return <Rows list />;
    case "sessions":
      return (
        <Block direction="column" gap="md">
          <SummaryCards />
          <Skeleton width="10rem" height="1.75rem" />
          <Skeleton width="32rem" />
          <div class="session-list">
            <For each={["10rem", "15rem"]} by={(width) => width} rowDeps={[]}>
              {(width) => (
                <div class="session-list-item">
                  <Block direction="column" gap="lg">
                    <Skeleton width={width} height="1.75rem" />
                    <Skeleton width="8rem" />
                    <Skeleton width="60%" height="0.875rem" />
                  </Block>
                </div>
              )}
            </For>
          </div>
        </Block>
      );
    case "summary":
      return (
        <Block direction="column" gap="md">
          <SummaryCards />
          <Skeleton width="11rem" height="1.25rem" />
          <Rows />
        </Block>
      );
    case "overview":
      return (
        <Block direction="column" gap="md">
          <Skeleton height="5.5rem" />
          <Skeleton width="11rem" height="1.25rem" />
          <Skeleton height="4rem" />
          <div class="overview-trend-options">
            <For each={rowWidths} by={(width) => width} rowDeps={[]}>
              {() => <Skeleton height="5rem" />}
            </For>
          </div>
          <Skeleton height="12.5rem" />
        </Block>
      );
    case "metrics":
      return (
        <div class="domain-section">
          <Skeleton width="8rem" height="1.25rem" />
          <div class="chart-grid">
            <For each={rowWidths} by={(width) => width} rowDeps={[]}>
              {(width) => (
                <Card padding="sm">
                  <Skeleton width={width} height="1.25rem" />
                  <Skeleton height="10rem" />
                </Card>
              )}
            </For>
          </div>
        </div>
      );
    case "form":
      return (
        <Block direction="column" gap="xl">
          <Block direction="column" gap="sm">
            <Skeleton width="6rem" />
            <Skeleton height="2.5rem" />
          </Block>
          <Block direction="column" gap="sm">
            <Skeleton width="5rem" />
            <Skeleton height="2.5rem" />
          </Block>
          <Skeleton height="2.5rem" />
        </Block>
      );
    case "table":
    case undefined:
      return <Rows />;
  }
}

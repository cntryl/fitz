import { Alert } from "@askrjs/themes/components";
import { domainTitleForSegment, type DomainSegment } from "@/shared/navigation/domains";
import type { Unanswered } from "@/shared/unanswered";

/**
 * What an answer says that the note of the page does not already say. A section
 * keeps its mark when other families are missing from it than from the page.
 */
export function unsaidUnanswered(
  answer: Unanswered | null | undefined,
  said: Unanswered | null | undefined,
): Unanswered {
  return Object.fromEntries(
    Object.entries(answer ?? {}).filter(([domain, note]) => said?.[domain] !== note),
  );
}

/**
 * Says that values may be out of date because a family did not answer. Takes what
 * each answer on the page said; a family that failed is reported elsewhere.
 */
export function renderUnansweredNote(...answers: ReadonlyArray<Unanswered | null | undefined>) {
  const notes = answers
    .flatMap((answer) => Object.entries(answer ?? {}))
    .filter(
      ([domain, note], index, all) =>
        all.findIndex(([other, said]) => other === domain && said === note) === index,
    );
  if (notes.length === 0) return null;

  const description = notes
    .map(([domain, note]) => {
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- the broker names domains as the routes do.
      return `${domainTitleForSegment(domain as DomainSegment)}: ${note}`;
    })
    .join("; ");

  return <Alert variant="warning" title="May be out of date" description={description} />;
}

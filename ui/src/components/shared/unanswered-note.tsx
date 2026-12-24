import { Alert } from "@askrjs/themes/components";
import { domainTitleForSegment, type DomainSegment } from "@/shared/navigation/domains";
import type { Unanswered } from "@/shared/unanswered";

/**
 * Says that values may be out of date because a family did not answer. Takes what
 * each answer on the page said; a family that failed is reported elsewhere.
 */
export function renderUnansweredNote(...answers: ReadonlyArray<Unanswered | null | undefined>) {
  const notes = answers
    .flatMap((answer) => Object.entries(answer ?? {}))
    .filter(([domain], index, all) => all.findIndex(([other]) => other === domain) === index);
  if (notes.length === 0) return null;

  const description = notes
    .map(([domain, note]) => {
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- the broker names domains as the routes do.
      return `${domainTitleForSegment(domain as DomainSegment)}: ${note}`;
    })
    .join("; ");

  return <Alert variant="warning" title="May be out of date" description={description} />;
}

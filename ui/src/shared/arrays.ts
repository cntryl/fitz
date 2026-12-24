/** A sorted copy. The array itself stays as it is. */
export function sorted<Item>(
  items: Iterable<Item>,
  compare: (first: Item, second: Item) => number,
): Item[] {
  // oxlint-disable-next-line unicorn/no-array-sort -- toSorted needs lib ES2023; this sorts a copy.
  return Array.from(items).sort(compare);
}

/** The last item, for arrays that are known to have one. */
export function lastOf<Item>(items: readonly Item[]): Item {
  // oxlint-disable-next-line unicorn/prefer-at -- Array.at needs lib ES2022.
  return items[items.length - 1];
}

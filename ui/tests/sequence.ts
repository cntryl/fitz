/** Runs the step for each item, each one after the one before it has finished. */
export async function inSequence<Item>(
  items: readonly Item[],
  step: (item: Item) => Promise<void>,
): Promise<void> {
  await items.reduce(async (previous, item) => {
    await previous;
    await step(item);
  }, Promise.resolve());
}

import type { Page } from "@playwright/test";

/** A type whose properties are read-only at every depth; functions stay as they are. */
export type DeepReadonly<T> = T extends (...args: readonly never[]) => unknown
  ? T
  : { readonly [Key in keyof T]: DeepReadonly<T[Key]> };

/** A Playwright page as a parameter type. */
export type ReadonlyPage = DeepReadonly<Page>;

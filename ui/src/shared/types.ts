/** The same object while it is still being built up. */
export type Mutable<Shape> = { -readonly [Key in keyof Shape]: Shape[Key] };

/** For generated response types, which declare their fields and lists as writable. */
export type DeepReadonly<Value> = Value extends (...args: Readonly<never[]>) => unknown
  ? Value
  : Value extends object
    ? { readonly [Key in keyof Value]: DeepReadonly<Value[Key]> }
    : Value;

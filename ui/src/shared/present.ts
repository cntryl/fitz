/** True for text with at least one character. Absent and empty text count as none. */
export function hasText(value: string | null | undefined): value is string {
  return value !== undefined && value !== null && value !== "";
}

/** True for every value except null and undefined, so 0, "" and false count. */
export function isPresent<Value>(value: Value | null | undefined): value is Value {
  return value !== undefined && value !== null;
}

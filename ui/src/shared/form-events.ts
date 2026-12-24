/** The text of the input that raised the event. */
export function inputValue(event: Event): string {
  return event.target instanceof HTMLInputElement ? event.target.value : "";
}

/** Whether the checkbox that raised the event is ticked. */
export function inputChecked(event: Event): boolean {
  return event.target instanceof HTMLInputElement && event.target.checked;
}

/** The fields of the form that the event was raised on. */
export function formFields(event: Event): FormData {
  return new FormData(
    event.currentTarget instanceof HTMLFormElement ? event.currentTarget : undefined,
  );
}

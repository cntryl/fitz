/** The login page, which returns to the current page afterwards. */
export function loginHref() {
  const { hash, pathname, search } = window.location;
  return `/login?${new URLSearchParams({ next: `${pathname}${search}${hash}` })}`;
}

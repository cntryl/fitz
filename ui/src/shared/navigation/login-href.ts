function currentPage() {
  const { hash, pathname, search } = window.location;
  return `${pathname}${search}${hash}`;
}

/** The login page, which returns to the current page afterwards. */
export function loginHref() {
  return `/login?${new URLSearchParams({ next: currentPage() })}`;
}

/**
 * The login page after a refused request. It does not return on its own while the
 * session still counts as valid, because the same request would be refused again.
 */
export function refusedLoginHref() {
  return `/login?${new URLSearchParams({ next: currentPage(), refused: "1" })}`;
}

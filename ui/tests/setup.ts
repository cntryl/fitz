if (typeof window !== "undefined") {
  // jsdom has no viewport to scroll when Askr navigates.
  window.scrollTo = () => {};
}

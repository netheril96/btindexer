/** Returns `true` when an event originated inside an editable input, select, textarea, or contenteditable element. */
export function isEditableEventTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) {
    return false;
  }
  const tag = target.tagName;
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
    return true;
  }
  if (target.isContentEditable) {
    return true;
  }
  const nearest = target.closest("[contenteditable]");
  return nearest !== null && nearest.getAttribute("contenteditable")?.toLowerCase() !== "false";
}

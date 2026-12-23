// A child may exit before draining stdin. Observe EPIPE without losing
// the child's own nonzero exit or signal, and never report false success.
export function sendInput(child, input) {
  let failed = false;
  if (input != null) {
    child.stdin.on("error", () => { failed = true; });
    child.stdin.end(input);
  }
  return () => failed;
}

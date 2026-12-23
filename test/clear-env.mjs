// Preload before test imports so fixtures and their CLI children inherit only
// the Runner and Box settings supplied by the test itself.
for (const name of Object.keys(process.env)) {
  if (name.startsWith("AGENT_RUNNER_") || name.startsWith("AGENT_BOX_")) {
    delete process.env[name];
  }
}

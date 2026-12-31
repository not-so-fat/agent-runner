Read [ARCHITECTURE.md](ARCHITECTURE.md) first.

Use Node.js 22.5 or later. No build step is required. CI uses Node 22.

- Run `npm run lint` for syntax and version checks.
- Run `npm test` for the suite with the repository's environment reset.
- For a focused test, use `node --import ./test/clear-env.mjs --test test/jobs.test.mjs` with the relevant file.
- Use `npm run release:smoke` for packaging changes. Follow the [release runbook](docs/releasing.md) for a release.

Keep user instructions in [README.md](README.md) and detailed references in [docs/](docs/).
Get owner agreement before changing the ownership boundary.
Update the architecture in the same PR when ownership, contracts or deployment change.
If a PR touches `contract/` without updating the architecture, explain why.

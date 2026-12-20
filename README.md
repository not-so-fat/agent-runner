# agent-runner

Standalone Node scheduler and worker runtime, published as the private,
versioned npm package `@not-so-fat/agent-runner` (currently `0.1.0`).
The package has zero dependencies and requires Node >= 20.

## Entry points

| Subpath | Purpose |
| --- | --- |
| `@not-so-fat/agent-runner` | Main entry; re-exports every subpath surface. |
| `@not-so-fat/agent-runner/protocol` | Versioned wire protocol (`PROTOCOL_VERSION`, message types, validation). Side-effect free: loading it starts no service. |
| `@not-so-fat/agent-runner/dispatcher` | In-memory job dispatcher with an injectable clock. |
| `@not-so-fat/agent-runner/node` | Worker node descriptor, hello/heartbeat messages, explicit start/stop. |
| `@not-so-fat/agent-runner/adapters` | Adapter registry plus an in-memory adapter double. |
| `@not-so-fat/agent-runner/client` | Request/response client over an injected transport. |

The package also installs an `agent-runner` binary:

```sh
agent-runner --version   # prints 0.1.0
agent-runner protocol    # prints agent-runner/0.1.0
agent-runner --help
```

Consumers negotiate on the protocol version:

```js
import { PROTOCOL_VERSION } from "@not-so-fat/agent-runner/protocol";
// PROTOCOL_VERSION === "0.1.0"
```

## Local development

No install step is needed (zero dependencies); the committed
`package-lock.json` records the empty dependency graph.

```sh
node --test test/package.test.mjs   # focused packaging checks
```

## Pack and install locally (offline)

Distribution is by private, versioned tarball — the package is marked
`private` and is never published to a public registry.

```sh
# Inspect exactly what would ship (five entry points + binary):
npm pack --dry-run --json

# Build the tarball (not-so-fat-agent-runner-0.1.0.tgz):
npm pack

# Install the tarball offline into a consumer project:
mkdir -p /tmp/consumer && cd /tmp/consumer
npm init -y
npm install --offline --ignore-scripts /path/to/not-so-fat-agent-runner-0.1.0.tgz
./node_modules/.bin/agent-runner --version   # 0.1.0
```

Consumers on a machine without registry access keep working because the
package has no dependencies to fetch.

## Releasing

See [docs/releasing.md](docs/releasing.md) for the reproducible private
tarball release procedure, including checksum recording and verification.

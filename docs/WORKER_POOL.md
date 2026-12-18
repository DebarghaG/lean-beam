# Counterpoint worker pool

Counterpoint distributes independent proof attempts across Linux workers. The gateway
chooses a worker for each `lean-beam run-at` or `lean_run_at` request. Sync, navigation and
save run locally.

A handle lets you resume a proof on the worker that created it. If you profile a request,
keep profiling enabled when you continue from its handle.

Each client gets a private workspace by default. Before each new attempt, Beam sends
your edits and saved modules to the worker. If you change a dependency,
[save it and refresh its importers](SETUP.md#work-across-files).

Use separate local worktrees for agents that edit independently. Beam skips `.worktrees`,
`.codex-worktrees`, `.claude` and `.codex` directories when scanning the project.

## Run locally

The pool is experimental. Clients and workers require Linux. The scripts need Python 3.11
or later. From the Beam checkout, [install Beam](SETUP.md) and generate a shared token.
This command replaces the set of Lean versions in your Beam installation.

```bash
./scripts/install-beam.sh --dont-ask --toolchain "$(cat /path/to/project/lean-toolchain)"
export BEAM_POOL_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
```

Build the project and its dependencies in `/path/to/project`. Copy the whole tree, including
`.olean` files, to `/path/to/prepared-project`. Edit only the original.

Workers run `lean-beam doctor --json` before starting `lean-beam-mcp`. The default
installation is `${BEAM_INSTALL_ROOT:-$HOME/.local/share/beam}/current`. Pass `--installation DIR`
to choose another. The worker identifies the runtime by its `manifest.json`.

Start two workers and a gateway, each in its own terminal with the same `BEAM_POOL_TOKEN`.
By default each worker runs one request at a time.

```bash
scripts/beam-pool worker --root /path/to/prepared-project --listen 127.0.0.1:9001
scripts/beam-pool worker --root /path/to/prepared-project --listen 127.0.0.1:9002
scripts/beam-pool serve --worker 127.0.0.1:9001 --worker 127.0.0.1:9002
```

In a fourth terminal, use the same token to attach the original project. `attach` compares
the file hashes on both sides. If you're using MCP, skip the last command.

```bash
scripts/beam-pool attach --root /path/to/project --config "$PWD/.beam/pool.json"
export BEAM_LEAN_POOL_CONFIG="$PWD/.beam/pool.json"
lean-beam --root /path/to/project serve
```

For MCP, set `BEAM_LEAN_POOL_CONFIG` and `BEAM_POOL_TOKEN` in the server's environment.
Restart Beam after changing either variable or attaching another project. Unattached
projects run locally.

Keep the generated `.inputs.json` files beside the configuration. Beam reads each one on
first use and shares it between projects with identical inputs.

To upgrade from a version older than schema 3, run `attach` once per project. Use the
same new file each time, for example `--config "$PWD/.beam/pool-v3.json"`. Set
`BEAM_LEAN_POOL_CONFIG` to that path and restart Beam. Schema 3 uses inode change times
to catch edits made before the first request, even when file size and modification time
stay the same.

Check `scripts/beam-pool status` for two workers with `"ready": true`. It also reports queue
length and open handles. Use `--help` to see each command's options.

## Reuse a worker between requests

The gateway normally chooses the least busy worker. If loading imports is expensive,
enable worker affinity to reuse a cached workspace. Set `--affinity-contexts 4` on the
gateway to match the workers' default `--max-contexts`.

```bash
scripts/beam-pool serve --worker 127.0.0.1:9001 --worker 127.0.0.1:9002 --affinity-contexts 4
```

With affinity, a request can wait for its previous worker while another sits idle.
The gateway estimates which workspaces each worker has cached. If the cache sizes disagree,
it may wait for a workspace the worker already evicted. New attempts can move to another
worker after a failure or restart.

When no worker has the workspace, the gateway prefers one with spare cache space.

- `--affinity-place free` (default) considers workers that can start immediately.
- `--affinity-place best` may wait for a busy worker to avoid an eviction. Several agents
  can end up waiting for the same worker.

## Share a Lean server

With `--shared-workspace`, one Lean server handles independent proofs in separate source
directories. Two agents can edit different versions of `Proof.lean` and both see the module
name `Proof`. The worker runs `lake setup-file` in each directory to get the library's source
root and options. Both agents import modules from the prepared project.

Shared workspaces reject changes to imported modules, build outputs, configuration files
and anything under `.lake`. Use private workspaces to edit dependencies or import new
checkpoints.

The worker checks imports with `lean --deps-json`. To allow for custom source roots it
checks every possible module name, so `import Proof` can block an edit to `Other/Proof.lean`.
Use a private workspace if names collide or Lean cannot read a header.

This worker caches nine workspaces (`--max-contexts`) and can serve two agents at once
(`--slots 2`). Match `--affinity-contexts` to the cache size.

```bash
scripts/beam-pool worker --root /path/to/prepared-project --listen 127.0.0.1:9001 \
  --shared-workspace --max-contexts 9 --slots 2
scripts/beam-pool serve --worker 127.0.0.1:9001 --affinity-contexts 9
```

The gateway stores 256 revisions by default (`--max-revisions`). Allow at least one per
active agent. Each queued or running request uses one of 512 connections (`--max-connections`).

## Docker Compose

The image includes Mathlib at `/project`. Set `BEAM_POOL_TOKEN` as in [local setup](#run-locally),
then start four workers and a gateway on `127.0.0.1:9000`.

```bash
docker build -f deploy/beam-pool/Dockerfile -t beam-pool:local .
docker compose -f deploy/beam-pool/compose.yaml up -d --scale worker=4
```

Copy `/project` into a new local directory with
`docker compose -f deploy/beam-pool/compose.yaml cp --index 1 worker:/project /path/to/project`.
[Attach the copy](#run-locally) before adding proofs. Use `Proofs.lean` or `Proofs/` so Lake
can save and import checkpoints.

Compose gives each worker 12 GiB of memory and a one-CPU quota without pinning it to a
core. Override the memory limit with `BEAM_POOL_WORKER_MEMORY`.

The same image runs on [Tapis Pods](../deploy/beam-pool/TAPIS.md).

## Kubernetes

For a local cluster, install [kind](https://kind.sigs.k8s.io/docs/user/quick-start/) and
`kubectl`. Use the [image built above](#docker-compose) and the same `BEAM_POOL_TOKEN`.
Leave port 9000 free for the gateway.

```bash
kind create cluster --name beam-pool
kind load docker-image beam-pool:local --name beam-pool
kubectl create namespace beam-pool
kubectl -n beam-pool create secret generic beam-pool-auth --from-literal=token="$BEAM_POOL_TOKEN"
kubectl -n beam-pool apply -f deploy/beam-pool/kubernetes.yaml
kubectl -n beam-pool rollout status deployment/beam-workers
kubectl -n beam-pool rollout status deployment/beam-pool
kubectl -n beam-pool port-forward service/beam-pool 9000:9000
```

Keep the port forward running and [attach your project](#run-locally) in another terminal.
Scale the workers with `kubectl -n beam-pool scale deployment/beam-workers --replicas=6`.
Delete the local cluster with `kind delete cluster --name beam-pool`.

For remote clusters, publish the image and pin both deployments to its digest in the
[manifest](../deploy/beam-pool/kubernetes.yaml).

## Limits

- Changes to `lean-toolchain`, the lakefile or the Lake manifest require a fresh build.
  Replace the workers' copy and run `attach` again. Ordinary edits and saves in private
  workspaces need no new attachment.
- Run one gateway. A restart invalidates every handle. Removing a worker invalidates
  just its handles, so finish those proofs before scaling down.
- [Cancellation is cooperative](STATUS.md#soft-cancellation). Cancelling a queued request
  preserves its handle. A running request may already have consumed a linear handle.
  After three seconds, if the probe is still running, the worker begins closing the private
  workspace or the agent's documents on a shared server. Cleanup and file I/O can take longer.
- If the worker's MCP server exits, the next health check starts a replacement. Its handles
  are lost. If a continuation returns `contentModified`, sync the file and try the proof again.
- Release handles before closing a document. Closing invalidates them locally.
  The gateway expires idle handles after 15 minutes by default.
- The CLI and MCP return messages with the final result. They do not stream progress
  or diagnostics from remote workers.
- Workers cache up to four workspaces by default. Handles keep their workspace in memory.
  For `resourceExhausted`, release unused handles or raise the workspace limit
  (`--max-contexts`) or file cache limit (`--max-project-bytes`). Each revision can change
  up to 8,192 files.
- `attach` hashes inputs twice. After the first attempt loads the project, Beam watches for
  edits to avoid repeated scans. The client polls pending socket operations at intervals
  ranging from 1 to 10 ms.
- The pool sends the token and project data over plain TCP. Use a trusted private network
  or a TLS tunnel.

## Update the Lean version

When the default Lean version changes, update both the Mathlib and test projects from the
repository root.

```bash
python3 scripts/update-beam-pool-fixtures.py
python3 tests/test-beam-pool.py PoolFixtureTest
```

The updater fetches the Mathlib tag matching `lean-toolchain`, checks its compiler and runs
`lake update` in temporary directories. A missing tag leaves both projects untouched.

`PoolFixtureTest` checks both projects and the Mathlib version offline. Review the generated
manifests, rebuild the image and run the container tests.

## Tests

Run these commands from the repository root. The fast suite builds the binaries for the
integration tests. The last two tests need the Docker image, and the TLS test needs OpenSSL.

On Linux, `bash tests/test-beam-toolchain-compat.sh TOOLCHAIN` checks profiled continuations
and compares library options on shared and local MCP servers.

```bash
bash tests/test-beam-fast.sh
python3 tests/test-beam-pool.py
python3 tests/test-beam-pool-tapis.py
python3 tests/test-beam-pool-integration.py
python3 tests/test-beam-pool-compose.py  # needs the Docker image and free port 9000
BEAM_POOL_TEST_MATHLIB=1 BEAM_POOL_TEST_TIMEOUT=720 python3 tests/test-beam-pool-tls.py
```

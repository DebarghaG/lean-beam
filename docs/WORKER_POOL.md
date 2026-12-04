# Worker pool

Beam can send speculative Lean requests to a pool of workers. Agents keep using the same CLI/MCP
commands and continuation handles. Independent requests can use different workers; continuations
stay with the worker that created them. Sync, navigation, and save still run locally.

This is optional and experimental. Build your project and dependencies before copying them to
workers. Attachment needs matching sources and compiled imports, including `.olean` files. After
that, Beam sends source edits, new files, and changed build artifacts automatically. Each client
gets private worker workspaces over the prepared dependencies. Agents keep their usual edit,
sync, probe, and save workflow; edited imports still need the usual save and refresh steps.
Use separate local worktrees for agents that edit independently.
Pool clients and workers require Linux; the pool scripts also require Python 3.11 or later.

## Run locally

Install Beam for the project's Lean toolchain (see [setup](SETUP.md)) and choose a shared token:

```bash
./scripts/install-beam.sh --dont-ask --toolchain "$(cat /path/to/project/lean-toolchain)"
export BEAM_POOL_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
```

Run these in separate terminals with the same token, replacing `/path/to/project` with a prepared
Lean project. Workers start `lean-beam-mcp` from the installed runtime directory,
`${BEAM_INSTALL_ROOT:-$HOME/.local/share/beam}/current` by default; pass `--installation DIR` to
use another installation. The installation's `manifest.json` identifies the worker runtime, so
attachment rejects workers whose installed runtime differs. Each worker admits one request at a
time by default.

```bash
scripts/beam-pool worker --root /path/to/project --listen 127.0.0.1:9001
scripts/beam-pool worker --root /path/to/project --listen 127.0.0.1:9002
scripts/beam-pool serve --worker 127.0.0.1:9001 --worker 127.0.0.1:9002
```

Attach the matching local project and start the usual Beam session:

```bash
scripts/beam-pool attach --root /path/to/project --config "$PWD/.beam/pool.json"
export BEAM_LEAN_POOL_CONFIG="$PWD/.beam/pool.json"
lean-beam --root /path/to/project serve
```

For MCP, set `BEAM_LEAN_POOL_CONFIG` and `BEAM_POOL_TOKEN` in the MCP server's environment instead.
Restart an existing session after changing either setting. Attachment checks file hashes; it does
not copy or build the project. Unattached projects continue to run locally.
Keep the generated `.inputs.json` files beside the config; Beam loads each workspace's inputs on
first use, and matching workspaces share the same file.

`scripts/beam-pool status` shows available workers, queued requests, and retained handles.
Use `--help` on each command for limits and endpoint options.

## Keeping agents on one worker

By default a request goes to the least busy worker, so an agent's requests move between workers and
each of them has to load that agent's workspace. Start the gateway with `--affinity-contexts 4`, the
workers' `--max-contexts`, to keep each agent on the worker that already holds its workspace:

```bash
scripts/beam-pool serve --worker 127.0.0.1:9001 --worker 127.0.0.1:9002 --affinity-contexts 4
```

A request waits while that worker is busy, so concurrent probes from one agent share its slots instead
of using idle workers. An agent moves when its worker is lost, restarts, or fails to serve its
workspace. The gateway infers what workers hold from what it sent them; a wrong number only makes
some choices worse. This is experimental and off by default.

A workspace that no worker holds yet goes to the free worker that would evict least
(`--affinity-place free`, the default). With `--affinity-place best` it waits for the worker that
would evict least even when that worker is busy. That avoids evicting a workspace still in use in a
small pool, but in a large pool every new agent then queues behind the same worker.

## Sharing one workspace per worker

Each agent normally gets its own workspace on a worker, with its own Lean server that imports the
project's dependencies again. Start workers with `--shared-workspace` to serve every agent from one
workspace and one Lean server per worker. Each agent's files are placed in it under their own names
(`Proof.lean` becomes `Proof_<tag>.lean`), so an extra agent costs only its own file. A revision may
change only Lean source files that no other module imports; a revision that changes anything else is
rejected. Raise the workers' `--max-contexts` to keep more agents per worker, set the gateway's
`--affinity-contexts` to the same number, and use `--slots 2` so that a short probe can run beside
another agent's load:

```bash
scripts/beam-pool worker --root /path/to/project --listen 127.0.0.1:9001 \
  --shared-workspace --max-contexts 9 --slots 2
scripts/beam-pool serve --worker 127.0.0.1:9001 --affinity-contexts 9
```

For many agents per gateway, raise `--max-revisions` (project revisions the gateway keeps, at least
one per active agent; default 256) and, if needed, `--max-connections` (concurrent client
connections, one per queued or running request; default 512).

## Containers

The image includes a pinned Mathlib environment. Attach a matching copy on the agent machine,
then add your proofs through normal source synchronization.
Use `Proofs.lean` or `Proofs/` for the image's registered Lean library; this also supports saving
and importing checkpoints.

```bash
docker build -f deploy/beam-pool/Dockerfile -t beam-pool:local .
docker compose -f deploy/beam-pool/compose.yaml up -d --scale worker=4
```

The Compose file gives each worker a one-CPU quota and 12 GiB of memory. This does not pin it
to a particular core. Set `BEAM_POOL_WORKER_MEMORY` to change the memory limit after measuring
your workload. Attach the matching local project as above.

## Kubernetes

For agents on a separate machine and workers on Tapis Pods, see the
[Tapis deployment instructions](../deploy/beam-pool/TAPIS.md).

With [kind](https://kind.sigs.k8s.io/docs/user/quick-start/) and `kubectl` installed, use the image
built above and the same `BEAM_POOL_TOKEN`:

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

Keep port-forward running and attach the matching local project as above. Scale workers with
`kubectl -n beam-pool scale deployment/beam-workers --replicas=6`; keep one gateway.
Remove the local cluster with `kind delete cluster --name beam-pool` when finished.
For a remote cluster, publish the image and use the same immutable digest for both deployments in
the [manifest](../deploy/beam-pool/kubernetes.yaml).

Tested with `tests/pool_project` on a three-node kind v0.33.0 cluster running Kubernetes v1.37.0:
CLI/MCP proofs, six simultaneous requests, scaling 4 → 6 → 2 workers, continuation handles across
scale-up, and worker pod replacement. Handles on a removed worker are invalidated.

## Limits

- Toolchain and Lake configuration changes require a new prepared environment and attachment.
  Ordinary source edits and module saves do not.
- Run one gateway. Restarting it loses handles. Removing a worker loses its handles too; there is
  no automatic migration or graceful scale-down controller.
- Cancellation and timeouts allow three seconds for execution to stop, then retire its private
  workspace if needed. An MCP process failure still loses every handle on that worker. Linear
  handles may be consumed once execution starts. Queued cancellations preserve handles.
- Idle handles expire; explicit release frees them sooner. Closing a local document invalidates
  its handles, but remote cleanup waits for expiry.
- Remote progress and diagnostic events are not streamed. Final results still include messages.
- Workers cache up to four private workspaces by default. Live handles keep their workspace in
  memory. Use `--max-contexts` and `--max-project-bytes` to set workspace and file-cache budgets;
  requests fail with `resourceExhausted` when live state fills them. Each revision allows 8,192
  changed files. Unused state expires or is evicted to make room.
- Attachment hashes the prepared inputs twice. File watching avoids rescanning unchanged projects;
  edits scan metadata and transfer changed content. The first probe on a worker still loads its
  Lean environment. Pending socket operations poll with delays that grow from 1 to 10 ms.
- Transport uses a shared token over plain TCP. Keep it on a trusted private network.

## Tests

```bash
python3 tests/test-beam-pool.py
python3 tests/test-beam-pool-integration.py
python3 tests/test-beam-pool-compose.py  # needs the Docker image and free port 9000
```

The CLI integration test caches runtime bundles in the ignored `.beam/pool-integration-bundles`.

# Run Counterpoint on Tapis

Run the gateway and workers on [Tapis Pods](https://tapis.readthedocs.io/en/latest/technical/pods.html).
On your Linux machine, stunnel forwards requests from the Beam CLI or MCP server to the
gateway over TLS.

Build the [pool image](Dockerfile) with a fixed release tag and test it locally with four
MCP clients. It includes Beam, Lean and a Mathlib project at `/project`. Use the same image
and CPU architecture on all workers. The client needs matching Lean and native libraries.
Keep private proofs, credentials and benchmark results out of the image.

```bash
docker build -f deploy/beam-pool/Dockerfile -t YOUR_ACCOUNT/lean-beam:YOUR_RELEASE .
BEAM_POOL_IMAGE=YOUR_ACCOUNT/lean-beam:YOUR_RELEASE BEAM_POOL_TEST_MATHLIB=1 \
  BEAM_POOL_TEST_CLIENTS=4 BEAM_POOL_TEST_MEMORY=12g BEAM_POOL_TEST_TIMEOUT=1200 \
  python3 tests/test-beam-pool-tls.py
```

Publish the tested image with `docker push YOUR_ACCOUNT/lean-beam:YOUR_RELEASE` and ask a
Tapis administrator to approve the repository.

## Create the pool

Store `TAPIS_URL=https://tacc.tapis.io` and `TAPIS_ACCESS_TOKEN` in `/path/to/tapis.env`
outside the checkout. Generate `BEAM_POOL_TOKEN` once in a separate file, `.beam/pool.env`.
Clients only need the second file.

`plan` writes pod definitions locally. Check the settings below before running `up`, which
starts two workers and a gateway.

```bash
mkdir -p .beam
(umask 077; set -C; python3 -c 'import secrets; print("BEAM_POOL_TOKEN=" + secrets.token_hex(32))' > .beam/pool.env)
python3 deploy/beam-pool/tapis.py plan \
  --image YOUR_ACCOUNT/lean-beam:YOUR_RELEASE --prefix beam \
  > .beam/tapis-plan.json
python3 deploy/beam-pool/tapis.py --env-file /path/to/tapis.env --env-file .beam/pool.env \
  up .beam/tapis-plan.json --workers 2
```

`up` checks image approval and existing pod definitions before creating the shared secret
and missing pods. It starts stopped pods and leaves running ones alone.

The default plan lists 20 worker addresses. Repeat just the `up` command with `--workers 4`
to add two workers. A smaller count leaves extra workers running.

To change the defaults before deployment, edit the plan or regenerate it with these options.

- Each worker gets one CPU, 12 GiB of memory and up to four cached workspaces. Use
  `--memory MIB` to change the memory limit.
- `--snapshot SNAPSHOT_ID` mounts a read-only project at `/project`. Put the built project
  at the snapshot root and use an identical copy on the client.
- Pods stop after 12 hours. For a long-running service, set `time_to_stop_default` to `-1`
  in the plan. A gateway restart invalidates all handles.

Each worker has 105 seconds to load the workspace and run the request. The client's
120-second timeout includes queueing. Loading Mathlib for several new clients at once
can exhaust that time.

`--site` and `--tenant` default to `tacc`. Check that the gateway can reach each worker at
`pods-SITE-TENANT-POD`, for example `pods-tacc-tacc-beamw01`. Keep `local_only` networking
and a separate address per worker so continuations reach the worker holding the proof.

## Connect a client

On the deployment machine, read the gateway hostname from the `beampool` row.

```bash
python3 deploy/beam-pool/tapis.py --env-file /path/to/tapis.env status .beam/tapis-plan.json
```

On the client, install stunnel and copy [stunnel.conf](stunnel.conf). Replace every
`GATEWAY_HOST` with that hostname. Adjust the Debian/Ubuntu CA bundle path if needed.
Run `stunnel /path/to/stunnel.conf` to verify the gateway certificate and listen on
`127.0.0.1:9000`. Leave it running.

Copy `/project` from the image or snapshot to `/path/to/project`. In another terminal,
load `.beam/pool.env` and attach the copy before adding proofs.

```bash
set -a
. .beam/pool.env
set +a
scripts/beam-pool attach --root /path/to/project --endpoint 127.0.0.1:9000 \
  --config "$PWD/.beam/pool.json"
export BEAM_LEAN_POOL_CONFIG="$PWD/.beam/pool.json"
scripts/beam-pool status --endpoint 127.0.0.1:9000
```

Start the CLI or MCP server in this environment. The pool token authenticates TCP requests.
Tapis HTTP `tapis_auth` does not apply here.

Add proofs in `Proofs.lean` or `Proofs/`. Beam sends edits to the workers. Give agents separate
local worktrees if they edit independently.

## Test the deployment

Both checks run locally. The first uses a mock Tapis API. The second starts a Docker pool.

```bash
python3 tests/test-beam-pool-tapis.py
BEAM_POOL_IMAGE=YOUR_ACCOUNT/lean-beam:YOUR_RELEASE python3 tests/test-beam-pool-tls.py
```

Docker runs two workers behind Traefik v3.6.2 and stunnel. Two MCP clients test parallel
proofs, rejected tactics, queued and running cancellation, handle reuse and isolated edits.
The test removes its containers afterwards.

Use `--client` only on an idle pool with exactly two workers. Tapis reports `AVAILABLE`
once a container starts. Wait for `scripts/beam-pool status` to show two ready workers,
no running or queued requests and no handles.

On the client, set `BEAM_POOL_TOKEN` and point `BEAM_POOL_TEST_PROJECT` at an unedited copy
of the project. Set `BEAM_POOL_TEST_ENDPOINT` if stunnel uses a different address. Run
`python3 tests/test-beam-pool-tls.py --client` from the matching checkout with Beam installed.
For Mathlib, set `BEAM_POOL_TEST_MATHLIB=1` to include native tactics and checkpoint imports.

The 2026-09-21 test on `tacc` used `tests/pool_project` and two one-CPU workers. It covered
eight concurrent proofs, rejected tactics, cancellation, handles, isolated edits, TLS,
internal DNS and a second `up`. It predates the current Mathlib image.

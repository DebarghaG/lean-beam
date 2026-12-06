# syntax=docker/dockerfile:1
# Workers, the gateway, and the prepared Mathlib project share one Lean toolchain: the toolchain
# pinned by this repository and by deploy/beam-pool/mathlib/lean-toolchain.
FROM ubuntu:24.04 AS toolchain
ENV ELAN_HOME=/opt/elan PATH="/opt/elan/bin:${PATH}"
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl zstd build-essential git python3
COPY lean-toolchain /tmp/lean-toolchain
RUN curl --fail --location --retry 3 \
      https://raw.githubusercontent.com/leanprover/elan/master/elan-init.sh -o /tmp/elan-init.sh && \
    sh /tmp/elan-init.sh -y --no-modify-path --default-toolchain none && \
    elan toolchain install "$(cat /tmp/lean-toolchain)" && \
    elan default "$(cat /tmp/lean-toolchain)" && \
    rm /tmp/elan-init.sh

FROM toolchain AS build
WORKDIR /src
COPY . .
# Install through the supported installer so workers run a recorded Beam installation.
# The installer stages private directories; the unprivileged runtime user only needs to read them.
RUN BEAM_INSTALL_ROOT=/opt/beam/runtime BEAM_BIN_HOME=/opt/beam/bin \
    ./scripts/install-beam.sh --dont-ask --toolchain "$(cat lean-toolchain)" && \
    chmod -R a+rX,go-w /opt/beam

FROM toolchain AS mathlib-build
WORKDIR /project
COPY deploy/beam-pool/mathlib/lakefile.toml deploy/beam-pool/mathlib/lake-manifest.json deploy/beam-pool/mathlib/lean-toolchain ./
RUN test "$(cat lean-toolchain)" = "$(cat /tmp/lean-toolchain)"
RUN python3 - <<'PY'
import json
import subprocess
from pathlib import Path

for package in json.loads(Path("lake-manifest.json").read_text())["packages"]:
    directory = Path(".lake/packages") / package["name"]
    subprocess.run(["git", "init", "-q", str(directory)], check=True)
    def git(*args):
        subprocess.run(["git", "-C", str(directory), *args], check=True)
    git("remote", "add", "origin", package["url"])
    git("fetch", "-q", "--depth=1", "origin", package["rev"])
    git("checkout", "-q", "--detach", "FETCH_HEAD")
PY
RUN lake exe cache get && \
    test "$(cat .lake/packages/mathlib/lean-toolchain)" = "$(cat lean-toolchain)"
# Lake needs the generated build files when an editor opens a proof.
RUN rm -f /project/.lake/packages/mathlib/.lake/build/bin/cache*
RUN python3 - <<'PY'
import subprocess
from pathlib import Path

for package in Path(".lake/packages").iterdir():
    subprocess.run(["git", "-C", str(package), "sparse-checkout", "set", "--no-cone",
        "/*", "!/.github/", "!/doc/", "!/docs/", "!/scripts/", "!/test/", "!/tests/",
        "!/MathlibTest/"], check=True)
PY
COPY tests/pool_mathlib/Proofs.lean /tmp/Proofs.lean
RUN --network=none lake --no-build setup-file /tmp/Proofs.lean > /tmp/setup.json && \
    lake env lean /tmp/Proofs.lean

FROM ubuntu:24.04 AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends python3 libgmp10 libuv1t64 \
    ca-certificates git stunnel4 && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/elan /opt/elan
COPY --from=build /opt/beam /opt/beam
COPY --from=build /src/LICENSE /opt/beam/
COPY --from=build /src/scripts/beam_pool /opt/beam/scripts/beam_pool
COPY --from=mathlib-build --chown=1000:1000 /project /project
ENV ELAN_HOME=/opt/elan BEAM_INSTALL_ROOT=/opt/beam/runtime \
    PATH="/opt/beam/bin:/opt/elan/bin:${PATH}"
WORKDIR /opt/beam
USER 1000:1000
ENTRYPOINT ["python3", "-m", "scripts.beam_pool"]
CMD ["worker", "--root", "/project", "--listen", "0.0.0.0:9001"]

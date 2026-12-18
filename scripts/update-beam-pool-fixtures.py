#!/usr/bin/env python3
"""Refresh both worker projects from the repository's pinned Lean release."""

import os
import re
import shutil
import subprocess
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATHLIB = ROOT / "deploy/beam-pool/mathlib"
SMOKE = ROOT / "tests/pool_project"


def main() -> None:
    selector = (ROOT / "lean-toolchain").read_text().strip()
    release = selector.removeprefix("leanprover/lean4:")
    if not re.fullmatch(r"v\d+\.\d+\.\d+(-rc\d+)?", release):
        raise SystemExit(f"expected a Lean release selector, got {selector!r}")

    # A missing Mathlib tag or failed Lake update should leave both fixtures untouched.
    with tempfile.TemporaryDirectory(prefix="beam-pool-fixtures-") as temporary:
        for project in (MATHLIB, SMOKE):
            stage = Path(temporary) / project.name
            stage.mkdir()
            shutil.copyfile(ROOT / "lean-toolchain", stage / "lean-toolchain")
            config = (project / "lakefile.toml").read_text()
            if project == MATHLIB:
                config, count = re.subn(r'^rev = "[^"]*"$', f'rev = "{release}"', config, flags=re.MULTILINE)
                if count != 1:
                    raise SystemExit("expected one Mathlib revision in the pool lakefile")
                dependency, = tomllib.loads(config)["require"]
                checkout = stage / ".lake/packages/mathlib"
                subprocess.run(["git", "clone", "--quiet", "--depth=1", "--branch", release,
                                dependency["git"], checkout], check=True)
                if (checkout / "lean-toolchain").read_text().strip() != selector:
                    raise SystemExit(f"Mathlib {release} does not use {selector}")
            (stage / "lakefile.toml").write_text(config)
            subprocess.run([ROOT / "scripts/with-beam-lake-cache", "lake", "--keep-toolchain", "update"],
                           cwd=stage, env=dict(os.environ, MATHLIB_NO_CACHE_ON_UPDATE="1"), check=True)

        for project in (MATHLIB, SMOKE):
            for name in ("lean-toolchain", "lakefile.toml", "lake-manifest.json"):
                source = Path(temporary) / project.name / name
                if not (project / name).exists() or source.read_bytes() != (project / name).read_bytes():
                    shutil.copyfile(source, project / name)


if __name__ == "__main__":
    main()

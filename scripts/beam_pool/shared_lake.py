#!/usr/bin/env python3
"""Run Lean's setup-file in the owning client's project so Lake finds the correct library."""

import os
import sys
from pathlib import Path


def main() -> None:
    lake = str(Path(os.environ["LEAN_SYSROOT"]) / "bin/lake")
    os.environ["LAKE"] = lake
    args = sys.argv[1:]
    if len(args) >= 2 and args[0] == "setup-file":
        source = Path(args[1]).absolute()
        for root in os.environ["BEAM_POOL_SHARED_ROOTS"].split(os.pathsep):
            if source.is_relative_to(root):
                os.chdir(root)
                args[1] = str(source)
                break
    # Preserve Lean's header on stdin, the setup JSON on stdout, and cancellation signals.
    os.execv(lake, [lake, *args])


if __name__ == "__main__":
    main()

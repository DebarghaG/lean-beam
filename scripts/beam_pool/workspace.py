"""Private source files over a prepared dependency tree; no mounts or project-wide copies."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import uuid
from collections.abc import Iterable
from functools import cached_property
from pathlib import Path

from .protocol import CONFIG_FILES, EXCLUDED_DIRS, Failure, relative_path, source_file
from .revisions import Revisions


class Workspace:
    def __init__(self, root: Path, base: Path, store: Revisions):
        self.root, self.base, self.store = root, base, store
        self.files: dict[str, str | None] = {}
        root.mkdir()
        self.link_directory(root, base)
        # Lake may compile its configuration. Keep that cache and the runtime's files private.
        self.expand(root / ".lake")
        for name in CONFIG_FILES:
            if (root / name).is_file():
                self.copy_source(name)
        for name in ("lakefile.olean", "lakefile.olean.trace", "lakefile.ilean"):
            if (root / ".lake" / name).is_file():
                self.copy_source(".lake/" + name)

    def link_directory(self, target: Path, original: Path) -> None:
        if not original.is_dir():
            return
        for entry in original.iterdir():
            if entry.name not in EXCLUDED_DIRS:
                (target / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())

    def expand(self, path: Path) -> None:
        if path == self.root:
            return
        self.expand(path.parent)
        if path.is_symlink():
            original = path.resolve()
            if not original.is_dir():
                raise Failure("invalidParams", "project input parent is not a directory")
            path.unlink()
            path.mkdir()
            self.link_directory(path, original)
        elif not path.exists():
            path.mkdir()
        elif not path.is_dir():
            raise Failure("invalidParams", "project input parent is not a directory")

    def copy_source(self, name: str, original: Path | None = None) -> Path:
        relative_path(name)
        target = self.root / name
        self.expand(target.parent)
        if original is None:
            if not target.is_symlink():
                return target
            original = target.resolve(strict=True)
        temporary = target.with_name(target.name + "." + uuid.uuid4().hex)
        try:
            shutil.copyfile(original, temporary)
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)
        return target

    def apply(self, files: dict[str, str | None]) -> None:
        for name in self.files.keys() | files.keys():
            if name in self.files and name in files and self.files[name] == files[name]:
                continue
            target = self.root / name
            self.expand(target.parent)
            if name not in files:
                target.unlink(missing_ok=True)
                original = self.base / name
                if original.exists():
                    target.symlink_to(original)
            elif files[name] is None:
                target.unlink(missing_ok=True)
            elif source_file(name):
                self.copy_source(name, self.store.blob(files[name]))
            else:
                temporary = target.with_name(target.name + "." + uuid.uuid4().hex)
                temporary.symlink_to(self.store.blob(files[name]))
                os.replace(temporary, target)
        self.files = dict(files)

    def source(self, name: str, text: str) -> Path:
        relative_path(name)
        if not source_file(name):
            raise Failure("invalidParams", "request needs a Lean source file")
        target = self.copy_source(name)
        try:
            matches = target.read_bytes().decode("utf-8") == text
        except (OSError, UnicodeError):
            matches = False
        if not matches:
            raise Failure("contentModified", "request source does not match its project revision")
        return target

    def close(self) -> None:
        shutil.rmtree(self.root)


def project_source(name: str) -> bool:
    return source_file(name) and ".lake" not in Path(name).parts


def imported_modules(root: Path, paths: Iterable[Path]) -> set[str]:
    """Ask Lean to read headers in one invocation, without elaborating any source."""
    names = [str(path) for path in paths]
    if not names:
        return set()
    if any("\n" in name or "\r" in name for name in names):
        raise Failure("invalidParams", "shared workspace source paths must fit on one line")
    try:
        result = subprocess.run(["lean", "--deps-json", "--stdin"], cwd=root, check=True,
                                input="\n".join(names) + "\n", capture_output=True, text=True, timeout=30)
        headers = json.loads(result.stdout)["imports"]
        modules = set()
        for name, header in zip(names, headers, strict=True):
            if header["errors"]:
                raise Failure("invalidParams", f"cannot check shared workspace imports in {name}")
            for entry in header["result"]["imports"]:
                # Lean escapes non-identifier components when printing a module name.
                modules.add(entry["module"].replace("«", "").replace("»", ""))
        return modules
    except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError) as error:
        raise Failure("setupFailed", "cannot read shared workspace imports with lean --deps-json") from error


class SharedWorkspace(Workspace):
    """Fixed source roots let one Lean server resolve client files under their original names."""

    def __init__(self, root: Path, base: Path, store: Revisions, sources: Iterable[str], limit: int):
        super().__init__(root, base, store)
        self.imports = imported_modules(base, (base / name for name in sources if project_source(name)))
        prefix = ".beam-pool-" + uuid.uuid4().hex[:12]
        self.tags = [f"{prefix}-{index}" for index in range(limit)]
        self.source_roots = [str(self.root / tag / "project") for tag in self.tags]

    def view(self) -> SharedView:
        # The worker serializes allocation. A retiring context owns its directory until
        # both the last user and the MCP close have finished.
        for tag in self.tags:
            if not (self.root / tag).exists():
                return SharedView(self, tag)
        raise Failure("resourceExhausted", "shared workspace is still retiring a client")

    def check_revision(self, files: dict[str, str | None]) -> None:
        if not all(project_source(relative_path(name)) for name in files):
            raise Failure("invalidParams", "a shared workspace takes project Lean sources only")
        imports = self.imports | imported_modules(self.base, (self.store.blob(d) for d in files.values() if d))
        for name in files:
            # The package or a library can set srcDir. Conservatively check every
            # module suffix so a custom source root cannot hide a dependency.
            parts = Path(name).with_suffix("").parts
            if any(".".join(parts[i:]) in imports for i in range(len(parts))):
                raise Failure("invalidParams", f"shared workspace cannot change imported module {name}")


class SharedView:
    """One client's independent proof files, over the shared prepared imports."""

    def __init__(self, shared: SharedWorkspace, tag: str):
        self.shared, self.tag = shared, tag
        self.root, self.base, self.store = shared.root, shared.base, shared.store
        self.files: dict[str, str | None] = {}
        (self.root / tag).mkdir()

    @cached_property
    def project(self) -> Workspace:
        # The first filesystem operation runs in the context's file I/O thread.
        # Give Lake the same configuration and prepared imports as a private client.
        return Workspace(self.root / self.tag / "project", self.base, self.store)

    def mcp_path(self, name: str) -> str:
        return f"{self.tag}/project/{relative_path(name)}"

    def client_path(self, name: str) -> str:
        return name.removeprefix(self.tag + "/project/")

    def place(self, name: str, data: bytes | None) -> None:
        target = self.root / self.mcp_path(name)
        self.project.expand(target.parent)
        if data is None:
            target.unlink(missing_ok=True)
            return
        temporary = target.with_name(target.name + "." + uuid.uuid4().hex)
        try:
            temporary.write_bytes(data)
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)

    def apply(self, files: dict[str, str | None]) -> None:
        if files == self.files:
            return
        self.shared.check_revision(files)
        for name in self.files.keys() | files.keys():
            if name in self.files and name in files and self.files[name] == files[name]:
                continue
            if name in files and files[name] is not None:
                self.place(name, self.store.blob(files[name]).read_bytes())
            elif name not in files and (self.base / name).is_file():
                self.place(name, (self.base / name).read_bytes())
            else:
                self.place(name, None)
        self.files = dict(files)

    def source(self, name: str, text: str) -> Path:
        return self.project.source(name, text)

    def close(self) -> None:
        shutil.rmtree(self.root / self.tag)

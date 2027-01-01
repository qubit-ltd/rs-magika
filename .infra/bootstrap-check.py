#!/usr/bin/env python3
"""Check managed bootstrap files against the last installed source snapshot."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import sys


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    journal = root / ".infra/bootstrap-transaction.json"
    if journal.is_symlink() or journal.exists():
        print("infrastructure update interrupted; run ./update-infra.sh to resume", file=sys.stderr)
        return 1
    snapshot_path = root / ".infra/bootstrap-source.json"
    try:
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        print(f"infra bootstrap snapshot unavailable: {error}", file=sys.stderr)
        return 1
    drift: list[str] = []
    for target, expected in snapshot.get("files", {}).items():
        rel = PurePosixPath(target)
        if rel.is_absolute() or ".." in rel.parts or "\\" in target:
            print(f"invalid path in bootstrap snapshot: {target}", file=sys.stderr)
            return 2
        path = root.joinpath(*rel.parts)
        if path.is_symlink() or not path.is_file():
            drift.append(target)
            continue
        # Git for Windows may materialize managed text files with CRLF endings.
        # Compare canonical LF content, matching the hashes written by sync.py.
        content = path.read_bytes().replace(b"\r\n", b"\n")
        digest = hashlib.sha256(content).hexdigest()
        executable = bool(path.stat().st_mode & stat.S_IXUSR)
        mode_matches = os.name == "nt" or executable == expected.get("executable")
        if digest != expected.get("sha256") or not mode_matches:
            drift.append(target)
    if drift:
        print("managed bootstrap files differ from the installed upstream snapshot:")
        for path in drift:
            print(f"  {path}")
        print("run ./update-infra.sh to restore the upstream versions", file=sys.stderr)
        return 1
    def read(target: str) -> bytes | None:
        path = root / target
        if not path.is_symlink() and not path.exists():
            return None
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"expected regular file: {target}")
        return path.read_bytes()

    sys.dont_write_bytecode = True
    if ".infra/tools/defaults.toml" in snapshot.get("files", {}):
        from project_toolchain import DEFAULTS, project_version_updates

        try:
            updates = project_version_updates(root, read(DEFAULTS), read, root / ".infra/vendor")
            if updates:
                raise ValueError("Rust version differs from the shared build toolchain: " + ", ".join(updates))
        except (OSError, ValueError) as error:
            print(f"{error}; run ./update-infra.sh", file=sys.stderr)
            return 1
    if ".infra/project_workflows.py" in snapshot.get("files", {}):
        from project_workflows import project_workflow_updates

        try:
            workflow_updates = project_workflow_updates(root, read)
            if workflow_updates:
                raise ValueError("GitHub CI workflow ref must use @main: " + ", ".join(workflow_updates))
        except (OSError, ValueError) as error:
            print(f"{error}; run ./update-infra.sh", file=sys.stderr)
            return 1
    print("managed bootstrap files match the installed upstream snapshot")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

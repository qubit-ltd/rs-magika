"""Ensure project GitHub workflows reference rs-infra-ci reusable workflows at @main."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path, PurePosixPath
import re

WORKFLOW_USES_REF = re.compile(
    rb"(?m)^([ \t]*(?:-[ \t]+)?uses:[ \t]*)"
    rb"(['\"]?)"
    rb"(qubit-ltd/rs-infra-ci/\.github/workflows/[A-Za-z0-9._-]+\.ya?ml@)"
    rb"([^\s'\"#\r\n]+)"
    rb"(\2[ \t]*(?:#[^\r\n]*)?)(?=\r?$)"
)


def is_workflow_target(target: str) -> bool:
    rel = PurePosixPath(target)
    return (
        len(rel.parts) == 3
        and rel.parts[:2] == (".github", "workflows")
        and (rel.name.endswith(".yml") or rel.name.endswith(".yaml"))
    )


def workflow_files(root: Path):
    github_dir = root / ".github"
    workflows_dir = github_dir / "workflows"
    if github_dir.is_symlink() or workflows_dir.is_symlink() or not workflows_dir.is_dir():
        return
    for path in sorted(workflows_dir.iterdir()):
        if path.name.endswith((".yml", ".yaml")):
            yield path


def update_workflow(data: bytes) -> bytes | None:
    def replace(match: re.Match[bytes]) -> bytes:
        if match[4] == b"main":
            return match[0]
        return match[1] + match[2] + match[3] + b"main" + match[5]

    updated = WORKFLOW_USES_REF.sub(replace, data)
    return updated if updated != data else None


def project_workflow_updates(
    root: Path, read: Callable[[str], bytes | None],
) -> dict[str, bytes]:
    updates: dict[str, bytes] = {}
    for path in workflow_files(root):
        target = path.relative_to(root).as_posix()
        # Only register affected workflows in the update transaction.
        if path.is_symlink() or not path.is_file() or update_workflow(path.read_bytes()) is None:
            continue
        data = read(target)
        if data is not None:
            updated = update_workflow(data)
            if updated is not None:
                updates[target] = updated
    return updates

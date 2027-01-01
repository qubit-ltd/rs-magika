"""Synchronize the project's rustup channel with the shared build default."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import os
from pathlib import Path
import re
import sys

DEFAULTS = ".infra/tools/defaults.toml"
TOOLCHAIN = "rust-toolchain.toml"
LEGACY_TOOLCHAIN = "rust-toolchain"
WHEEL = "tomlkit-0.13.3-py3-none-any.whl"
RUST_VERSION_MARKER = re.compile(rb"(<!-- rust-version -->)\d+\.\d+(?:\.\d+)?(<!-- /rust-version -->)")
RUST_BADGE = re.compile(rb"(https://img\.shields\.io/badge/rust-)\d+\.\d+(?:\.\d+)?(\+-)")


def parse_toml(data: bytes, target: str, vendor: Path):
    wheel = str(vendor / WHEEL)
    if wheel not in sys.path:
        sys.path.insert(0, wheel)
    import tomlkit
    from tomlkit.exceptions import TOMLKitError

    try:
        return tomlkit.parse(data.decode("utf-8"))
    except (UnicodeError, TOMLKitError) as error:
        raise ValueError(f"cannot parse {target}: {error}") from error


def has_parent_workspace(root: Path, vendor: Path) -> bool:
    # The Git boundary may be a directory or a gitfile (worktrees and submodules).
    if (root / ".git").exists():
        return False
    parents = []
    for parent in root.parents:
        parents.append(parent)
        if (parent / ".git").exists():
            break
    else:
        return False
    for parent in parents:
        manifest = parent / "Cargo.toml"
        if manifest.is_file() and "workspace" in parse_toml(manifest.read_bytes(), str(manifest), vendor):
            return True
    return False


def project_version_updates(
    root: Path, defaults: bytes, read: Callable[[str], bytes | None], vendor: Path,
) -> dict[str, bytes]:
    channel = parse_toml(defaults, DEFAULTS, vendor).get("build_toolchain")
    if not isinstance(channel, str) or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", channel):
        raise ValueError(f"{DEFAULTS}: build_toolchain must be a full stable Rust version")
    cargo = read("Cargo.toml")
    doc = parse_toml(cargo, "Cargo.toml", vendor) if cargo is not None else None
    updates = {}
    if doc is None or "workspace" in doc or not has_parent_workspace(root, vendor):
        target, data = toolchain_update(channel, read, vendor)
        if data is not None:
            updates[target] = data
    else:
        # The workspace owns version files for nested crates, including excluded packages.
        doc = None
    if doc is not None:
        package = doc.get("package")
        workspace = doc.get("workspace")
        workspace_package = workspace.get("package") if isinstance(workspace, Mapping) else None
        changed = False
        for table in (package, workspace_package):
            if not isinstance(table, Mapping):
                continue
            version = table.get("rust-version")
            if isinstance(version, Mapping) and version.get("workspace") is True:
                if workspace_package is None:
                    raise ValueError("Cargo.toml: rust-version inherits from a workspace outside this manifest")
                continue
            if version != channel:
                table["rust-version"] = channel
                changed = True
        if changed:
            updates["Cargo.toml"] = doc.as_string().encode("utf-8")

    expected = channel.encode("ascii")
    for path in version_documents(root):
        target = path.relative_to(root).as_posix()
        # Only register affected documents in the update transaction.
        if path.is_symlink() or not path.is_file() or not update_document(path.read_bytes(), expected, path.name):
            continue
        data = read(target)
        if data is not None:
            updated = update_document(data, expected, path.name)
            if updated is not None:
                updates[target] = updated
    return updates


def version_documents(root: Path):
    yield from sorted(root.glob("*.md"))
    for directory in (root / "doc", root / "docs"):
        if directory.is_symlink():
            continue
        for current, dirs, files in os.walk(directory):
            dirs[:] = sorted(name for name in dirs if not name.startswith("."))
            for name in sorted(files):
                if name.endswith(".md"):
                    yield Path(current) / name


def update_document(data: bytes, version: bytes, name: str) -> bytes | None:
    def replace(match: re.Match[bytes]) -> bytes:
        return match[1] + version + match[2]

    updated = RUST_VERSION_MARKER.sub(replace, data)
    if name.startswith("README"):
        updated = RUST_BADGE.sub(replace, updated)
    return updated if updated != data else None


def toolchain_update(
    channel: str, read: Callable[[str], bytes | None], vendor: Path,
) -> tuple[str, bytes | None]:

    data = read(TOOLCHAIN)
    legacy = read(LEGACY_TOOLCHAIN)
    if data is not None and legacy is not None:
        raise ValueError(f"keep only one of {TOOLCHAIN} and {LEGACY_TOOLCHAIN}")
    target = TOOLCHAIN
    if legacy is not None:
        target, data = LEGACY_TOOLCHAIN, legacy
        match = re.fullmatch(rb"(\s*)([A-Za-z0-9._-]+)(\s*)", legacy)
        if match:
            expected = channel.encode("ascii")
            if match[2] == expected:
                return target, None
            return target, match[1] + expected + match[3]
    if data is None:
        return target, f'[toolchain]\nchannel = "{channel}"\n'.encode("utf-8")

    doc = parse_toml(data, target, vendor)
    if "toolchain" not in doc:
        doc["toolchain"] = {}
    toolchain = doc["toolchain"]
    if not isinstance(toolchain, Mapping):
        raise ValueError(f"{target}: expected a toolchain table")
    if "path" in toolchain:
        raise ValueError(f"{target}: remove toolchain.path to use the shared build channel")
    if toolchain.get("channel") == channel:
        return target, None
    toolchain["channel"] = channel
    return target, doc.as_string().encode("utf-8")

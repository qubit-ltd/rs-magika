#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)

command -v cargo >/dev/null 2>&1 || {
    echo "error: Cargo is required to update project dependencies" >&2
    exit 2
}

echo "Updating Cargo dependencies in $project_root"

has_cargo_target() {
    local manifest=$1
    local crate_dir=${manifest%/Cargo.toml}
    local target_dir

    if awk '
        /^[[:space:]]*\[workspace\][[:space:]]*$/ { found = 1 }
        /^[[:space:]]*\[lib\][[:space:]]*$/ { found = 1 }
        /^[[:space:]]*\[\[(bin|example|test|bench)\]\][[:space:]]*$/ { found = 1 }
        END { exit !found }
    ' "$manifest"; then
        return 0
    fi

    for target_dir in src/bin examples tests benches; do
        if compgen -G "$crate_dir/$target_dir/*.rs" >/dev/null \
            || compgen -G "$crate_dir/$target_dir/*/main.rs" >/dev/null; then
            return 0
        fi
    done

    [[ -f "$crate_dir/src/lib.rs" || -f "$crate_dir/src/main.rs" ]]
}

is_workspace_detachment_error() {
    local output=$1 error_count
    error_count=$(printf '%s\n' "$output" | grep -Ec '^error(\[E[0-9]+\])?: ' || true)
    [[ "$error_count" -eq 1 ]] || return 1
    printf '%s\n' "$output" | grep -Fxq "error: current package believes it's in a workspace when it's not:" \
        || printf '%s\n' "$output" | grep -Fxq "error: current package believes it's in a workspace when it's not"
}

is_lockfile_checksum_mismatch() {
    local output=$1
    printf '%s\n' "$output" | grep -Fq 'checksum for `' \
        && printf '%s\n' "$output" | grep -Fq 'changed between lock files'
}

update_lockfile() {
    local crate_dir=$1 manifest=${2:-} output status
    local -a update_args=(update) generate_args=(generate-lockfile)
    if [[ -n "$manifest" ]]; then
        update_args+=(--manifest-path "$manifest")
        generate_args+=(--manifest-path "$manifest")
    fi

    if output=$(cd "$crate_dir" && CARGO_TERM_COLOR=never cargo "${update_args[@]}" 2>&1); then
        printf '%s\n' "$output"
        return 0
    else
        status=$?
    fi

    if [[ -n "$manifest" ]] && is_workspace_detachment_error "$output"; then
        return 10
    fi

    if is_lockfile_checksum_mismatch "$output"; then
        printf '%s\n' "$output" >&2
        echo "Regenerating stale Cargo.lock in $crate_dir after checksum mismatch" >&2
        if output=$(cd "$crate_dir" && CARGO_TERM_COLOR=never cargo "${generate_args[@]}" 2>&1); then
            printf '%s\n' "$output"
            return 0
        else
            status=$?
            printf '%s\n' "$output" >&2
            return "$status"
        fi
    fi

    printf '%s\n' "$output" >&2
    return "$status"
}

update_lockfile "$project_root"

while IFS= read -r -d '' manifest; do
    [[ "$manifest" == "$project_root/Cargo.toml" ]] && continue
    crate_dir=${manifest%/Cargo.toml}
    if ! has_cargo_target "$manifest"; then
        echo "Skipping Cargo manifest without targets: $manifest"
        continue
    fi
    echo "Updating Cargo dependencies in $crate_dir"
    if update_lockfile "$crate_dir" "$manifest"; then
        continue
    else
        status=$?
        if [[ "$status" -eq 10 ]]; then
            echo "Skipping Cargo manifest outside its workspace: $manifest"
            continue
        fi
        exit "$status"
    fi
done < <(
    find "$project_root" \
        -type d \( \
            -name .git -o \
            -name .infra -o \
            -name target -o \
            -name build -o \
            -name dist -o \
            -name out -o \
            -name node_modules -o \
            -name artifacts -o \
            -name coverage -o \
            -name vendor \
        \) -prune -o \
        -type f -name Cargo.toml -print0
)

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd -P)"
script="$root/scripts/release-clean.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

dist_rel="$scratch/dist/release"
dist_pub="$scratch/dist/published"

# 1. Clean with no lock succeeds and removes staging + anchors.
mkdir -p "$dist_rel" "$dist_pub"
printf 'stale\n' > "$dist_rel/artifact"
printf 'anchor\n' > "${dist_rel}.anchor"
printf 'anchor\n' > "${dist_pub}.anchor"
"$script" "$dist_rel" "$dist_pub" > /dev/null
[[ -d "$dist_rel" && ! -e "$dist_rel/artifact" && ! -e "${dist_rel}.anchor" && ! -e "$dist_pub" && ! -e "${dist_pub}.anchor" ]] || {
    echo "error: basic release-clean did not reset staging" >&2
    exit 1
}

# 2. Refuses when prepublish lock exists without GONIMBUS_RELEASE_CLEAN_LOCK=1,
#    including trailing slash and '/.' path spellings.
printf '{"tag":"v0.6.1","release_id":1,"record":"%s.prepublish.json"}\n' "$dist_rel" > "${dist_rel}.prepublish.lock"
printf '{"tag":"v0.6.1"}\n' > "${dist_rel}.prepublish.json"
printf 'keep\n' > "$dist_rel/artifact"
for spelling in "$dist_rel" "${dist_rel}/" "${dist_rel}/." "${dist_rel}///."; do
    if "$script" "$spelling" "$dist_pub" > /dev/null 2>&1; then
        echo "error: release-clean succeeded without GONIMBUS_RELEASE_CLEAN_LOCK=1 for spelling=$spelling" >&2
        exit 1
    fi
done
[[ -f "${dist_rel}.prepublish.lock" && -f "${dist_rel}.prepublish.json" && -f "$dist_rel/artifact" ]] || {
    echo "error: refused release-clean mutated lock or staging" >&2
    exit 1
}

# 3. Refuses when GONIMBUS_RELEASE_CLEAN_LOCK=1 but GONIMBUS_RELEASE_TAG is unset.
if GONIMBUS_RELEASE_CLEAN_LOCK=1 "$script" "$dist_rel" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean cleared lock without GONIMBUS_RELEASE_TAG" >&2
    exit 1
fi

# 4. Refuses when GONIMBUS_RELEASE_TAG matches the lock's tag (active ceremony).
if GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.1 "$script" "$dist_rel" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean cleared active tag lock" >&2
    exit 1
fi

# 5. Succeeds for a new tag: archives prior record and removes lock.
GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "${dist_rel}/" "$dist_pub" > /dev/null
[[ ! -e "${dist_rel}.prepublish.lock" && ! -e "${dist_rel}.prepublish.json" && ! -e "$dist_rel/artifact" ]] || {
    echo "error: release-clean did not clear prior tag lock and staging" >&2
    exit 1
}
[[ -f "$scratch/dist/prepublish-archive/release.prepublish.json.v0.6.1" ]] || {
    echo "error: prior prepublish record was not archived" >&2
    exit 1
}

# 6. Collision on existing archive filename allocates a unique file without overwriting.
printf '{"tag":"v0.6.1","release_id":2,"record":"%s.prepublish.json"}\n' "$dist_rel" > "${dist_rel}.prepublish.lock"
printf '{"tag":"v0.6.1","attempt":2}\n' > "${dist_rel}.prepublish.json"
GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "$dist_rel" "$dist_pub" > /dev/null
[[ ! -e "${dist_rel}.prepublish.lock" && ! -e "${dist_rel}.prepublish.json" ]] || {
    echo "error: collision archive did not clear lock/record" >&2
    exit 1
}
archive_count="$(find "$scratch/dist/prepublish-archive" -maxdepth 1 -type f -name 'release.prepublish.json.v0.6.1*' | wc -l | tr -d ' ')"
[[ "$archive_count" -eq 2 ]] || {
    echo "error: expected 2 archived records after collision, got $archive_count" >&2
    exit 1
}
grep -Fq '{"tag":"v0.6.1"}' "$scratch/dist/prepublish-archive/release.prepublish.json.v0.6.1" || {
    echo "error: original archived record was overwritten" >&2
    exit 1
}

# 7. Refuses symlink lock.
ln -s "$scratch/nonexistent" "${dist_rel}.prepublish.lock"
if GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "$dist_rel" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean accepted symlink prepublish lock" >&2
    exit 1
fi
rm -f "${dist_rel}.prepublish.lock"

# 8. Refuses overlapping staging paths (lexical and symlinked realpath) and
#    non-regular anchor sidecars (directory or symlink).
if "$script" "$dist_rel" "$scratch/dist/prepublish-archive" > /dev/null 2>&1; then
    echo "error: release-clean accepted dist_published == archive_dir" >&2
    exit 1
fi
if "$script" "$dist_rel" "$scratch/dist" > /dev/null 2>&1; then
    echo "error: release-clean accepted dist_published containing archive_dir and sidecars" >&2
    exit 1
fi
if "$script" "$scratch/dist" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean accepted dist_release containing sibling anchor" >&2
    exit 1
fi
if "$script" "$dist_rel" "$scratch/dist/prepublish-archive/release.prepublish.json.v0.6.1" > /dev/null 2>&1; then
    echo "error: release-clean accepted dist_published inside archive_dir" >&2
    exit 1
fi
ln -s "$scratch/dist" "$scratch/alias-dist"
if "$script" "$dist_rel" "$scratch/alias-dist/prepublish-archive" > /dev/null 2>&1; then
    echo "error: release-clean accepted symlinked alias to archive_dir" >&2
    exit 1
fi
rm -f "$scratch/alias-dist"
mkdir -p "${dist_pub}.anchor"
if "$script" "$dist_rel" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean accepted directory at anchor sidecar" >&2
    exit 1
fi
rmdir "${dist_pub}.anchor"
[[ -f "$scratch/dist/prepublish-archive/release.prepublish.json.v0.6.1" ]] || {
    echo "error: refused overlapping release-clean deleted archived record" >&2
    exit 1
}

# 9. Refuses malformed lock JSON (valid object followed by trailing garbage).
printf '{"tag":"v0.6.1","release_id":3,"record":"%s.prepublish.json"}\n{"truncated":' "$dist_rel" > "${dist_rel}.prepublish.lock"
if GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "$dist_rel" "$dist_pub" > /dev/null 2>&1; then
    echo "error: release-clean accepted malformed lock JSON" >&2
    exit 1
fi
[[ -f "${dist_rel}.prepublish.lock" ]] || {
    echo "error: malformed lock was deleted" >&2
    exit 1
}
rm -f "${dist_rel}.prepublish.lock"

# 10. Custom record inside staging is archived before deletion; external custom record is preserved untouched.
mkdir -p "$dist_rel"
printf '{"tag":"v0.6.0","custom":"in-stage"}\n' > "$dist_rel/custom-rec.json"
printf '{"tag":"v0.6.0","release_id":4,"record":"%s/custom-rec.json"}\n' "$dist_rel" > "${dist_rel}.prepublish.lock"
GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "$dist_rel" "$dist_pub" > /dev/null
[[ -f "$scratch/dist/prepublish-archive/custom-rec.json.v0.6.0" ]] || {
    echo "error: in-staging custom record was not archived" >&2
    exit 1
}

ext_rec="$scratch/external-rec.json"
printf '{"tag":"v0.6.0","custom":"external"}\n' > "$ext_rec"
printf '{"tag":"v0.6.0","release_id":5,"record":"%s"}\n' "$ext_rec" > "${dist_rel}.prepublish.lock"
GONIMBUS_RELEASE_CLEAN_LOCK=1 GONIMBUS_RELEASE_TAG=v0.6.2 "$script" "$dist_rel" "$dist_pub" > /dev/null
[[ -f "$ext_rec" ]] || {
    echo "error: external custom record was deleted" >&2
    exit 1
}

echo "[ok] release-clean controls passed"

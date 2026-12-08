#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
# shellcheck source=scripts/release-gh.sh
source "$(dirname "${BASH_SOURCE[0]}")/release-gh.sh"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
recovery="${GONIMBUS_UPLOAD_RECOVERY:-0}"
positional=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --recovery) recovery=1; shift ;;
        --) shift; positional+=("$@"); break ;;
        -*)
            echo "usage: $0 [--recovery] vX.Y.Z [dir]" >&2
            exit 1
            ;;
        *) positional+=("$1"); shift ;;
    esac
done
TAG="${positional[0]:-}"
DIR="${positional[1]:-dist/release}"
REPO="3leaps/gonimbus"

if [[ -z "${TAG}" ]]; then
    echo "usage: $0 [--recovery] vX.Y.Z [dir]" >&2
    exit 1
fi

for tool in gh jq; do
    if ! command -v "$tool" > /dev/null 2>&1; then
        echo "❌ $tool not found in PATH" >&2
        exit 1
    fi
done

if [[ ! -d "${DIR}" ]]; then
    echo "❌ Directory not found: ${DIR}" >&2
    exit 1
fi

if [[ -e "${DIR}.prepublish.json" || -L "${DIR}.prepublish.json" ]]; then
    echo "❌ Refusing to mutate draft: pre-publication record already exists (${DIR}.prepublish.json)" >&2
    exit 1
fi
if [[ -e "${DIR}.prepublish.lock" || -L "${DIR}.prepublish.lock" ]]; then
    echo "❌ Refusing to mutate draft: pre-publication lock already exists (${DIR}.prepublish.lock)" >&2
    exit 1
fi
if [[ -n "${GONIMBUS_PREPUBLISH_RECORD:-}" && ( -e "${GONIMBUS_PREPUBLISH_RECORD}" || -L "${GONIMBUS_PREPUBLISH_RECORD}" ) ]]; then
    echo "❌ Refusing to mutate draft: pre-publication record already exists (${GONIMBUS_PREPUBLISH_RECORD})" >&2
    exit 1
fi

scratch_dir="$(mktemp -d)"
trap 'rm -rf "${scratch_dir}"' EXIT

verify_manifest_matches_draft() {
    local tag="$1"
    local manifest_name="$2"
    local local_path="$3"

    local tmpdir="${scratch_dir}/${manifest_name}"
    rm -rf "${tmpdir}"
    mkdir -p "${tmpdir}"

    if ! release_gh release download "${tag}" --repo "${REPO}" --pattern "${manifest_name}" --dir "${tmpdir}" --clobber > /dev/null 2>&1 ||
        [[ ! -f "${tmpdir}/${manifest_name}" ]]; then
        echo "❌ Failed to download '${manifest_name}' from release ${tag}" >&2
        exit 1
    fi

    if ! cmp -s "${tmpdir}/${manifest_name}" "${local_path}"; then
        echo "❌ Refusing to upload: local ${manifest_name} does not match draft release asset" >&2
        echo "   Re-run: make release-download (or regenerate manifests carefully)" >&2
        exit 1
    fi

    echo "✅ Verified ${manifest_name} matches draft release asset"
}

anchor="${DIR}.anchor"
if [[ ! -f "$anchor" || -L "$anchor" ]]; then
    echo "❌ Missing ${anchor} (stage packages with make release-download first)" >&2
    exit 1
fi
if [[ "$(awk -F= '$1=="tag" {print $2}' "$anchor")" != "${TAG}" ]]; then
    echo "❌ Staged anchor ${anchor} is for a different tag" >&2
    exit 1
fi
anchor_commit="$(awk -F= '$1=="commit" {print $2}' "$anchor")"
if [[ ! "$anchor_commit" =~ ^[0-9a-f]{40}$ ]]; then
    echo "❌ Malformed commit in ${anchor}" >&2
    exit 1
fi

assets=()
while IFS= read -r _name; do
    [[ -n "$_name" ]] && assets+=("${DIR}/${_name}")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$TAG" --group provenance)
manifests=()
while IFS= read -r _name; do
    [[ -n "$_name" ]] && manifests+=("$_name")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$TAG" --group manifests)
unset _name

if [[ ${#assets[@]} -eq 0 ]]; then
    echo "❌ No provenance assets declared in config/release/release-assets.json at ${anchor_commit}" >&2
    exit 1
fi

for required in ${assets[@]+"${assets[@]}"}; do
    if [[ ! -f "${required}" || -L "${required}" ]]; then
        echo "❌ Missing required provenance asset: ${required}" >&2
        echo "   Ensure you ran: make release-sign && make release-export-keys && make release-notes" >&2
        exit 1
    fi
done

for _manifest in ${manifests[@]+"${manifests[@]}"}; do
    verify_manifest_matches_draft "${TAG}" "${_manifest}" "${DIR}/${_manifest}"
done
unset _manifest

release_view_json="$(release_gh release view "${TAG}" --repo "${REPO}" --json isDraft,assets)"
is_draft="$(jq -r '.isDraft' <<< "$release_view_json")"
if [[ "${is_draft}" != "true" ]]; then
    echo "❌ Refusing to upload: release ${TAG} is not a draft (isDraft=${is_draft})" >&2
    exit 1
fi

if [[ "$recovery" == "1" ]]; then
    echo "⚠️  [recovery] overwriting pre-record draft provenance assets on ${TAG} (--clobber)" >&2
    echo "→ Uploading ${#assets[@]} provenance assets to ${TAG} (recovery clobber enabled)"
    release_gh release upload "${TAG}" --repo "${REPO}" ${assets[@]+"${assets[@]}"} --clobber
else
    existing_names="$(jq -r '.assets[]?.name // empty' <<< "$release_view_json")"
    missing_assets=()
    for asset_path in ${assets[@]+"${assets[@]}"}; do
        asset_base="$(basename "$asset_path")"
        if ! grep -Fxq "$asset_base" <<< "$existing_names"; then
            missing_assets+=("$asset_path")
        fi
    done
    if [[ ${#missing_assets[@]} -eq 0 ]]; then
        echo "✅ All ${#assets[@]} provenance assets already present on draft ${TAG} (use --recovery to overwrite)"
        exit 0
    fi
    echo "→ Uploading ${#missing_assets[@]} missing provenance asset(s) to ${TAG} (no-clobber)"
    release_gh release upload "${TAG}" --repo "${REPO}" ${missing_assets[@]+"${missing_assets[@]}"}
fi

echo "✅ Upload complete"

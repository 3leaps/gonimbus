#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
# shellcheck source=scripts/release-gh.sh
source "$(dirname "${BASH_SOURCE[0]}")/release-gh.sh"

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

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
REPO="3leaps/gonimbus"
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

final_assets=()
while IFS= read -r _name; do
    [[ -z "$_name" ]] && continue
    if [[ ! -f "${DIR}/${_name}" || -L "${DIR}/${_name}" ]]; then
        echo "❌ Missing declared release asset: ${DIR}/${_name}" >&2
        exit 1
    fi
    final_assets+=("${DIR}/${_name}")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$TAG" --group all)
unset _name

if [[ ${#final_assets[@]} -eq 0 ]]; then
    echo "❌ No release assets declared for ${TAG}" >&2
    exit 1
fi

release_view_json="$(release_gh release view "${TAG}" --repo "${REPO}" --json isDraft,assets)"
is_draft="$(jq -r '.isDraft' <<< "$release_view_json")"
if [[ "${is_draft}" != "true" ]]; then
    echo "❌ Refusing to upload: release ${TAG} is not a draft (isDraft=${is_draft})" >&2
    exit 1
fi

if [[ "$recovery" == "1" ]]; then
    echo "⚠️  [recovery] overwriting pre-record draft assets on ${TAG} (--clobber)" >&2
    echo "→ Uploading ${#final_assets[@]} assets to ${TAG} (recovery clobber enabled)"
    release_gh release upload "${TAG}" --repo "${REPO}" ${final_assets[@]+"${final_assets[@]}"} --clobber
else
    existing_names="$(jq -r '.assets[]?.name // empty' <<< "$release_view_json")"
    missing_assets=()
    for asset_path in ${final_assets[@]+"${final_assets[@]}"}; do
        asset_base="$(basename "$asset_path")"
        if ! grep -Fxq "$asset_base" <<< "$existing_names"; then
            missing_assets+=("$asset_path")
        fi
    done
    if [[ ${#missing_assets[@]} -eq 0 ]]; then
        echo "✅ All ${#final_assets[@]} assets already present on draft ${TAG} (use --recovery to overwrite)"
        exit 0
    fi
    echo "→ Uploading ${#missing_assets[@]} missing asset(s) to ${TAG} (no-clobber)"
    release_gh release upload "${TAG}" --repo "${REPO}" ${missing_assets[@]+"${missing_assets[@]}"}
fi

echo "✅ Upload complete"

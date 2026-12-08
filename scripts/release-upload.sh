#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
# shellcheck source=scripts/release-gh.sh
source "$(dirname "${BASH_SOURCE[0]}")/release-gh.sh"

TAG="${1:-}"
DIR="${2:-dist/release}"

if [[ -z "${TAG}" ]]; then
    echo "usage: $0 vX.Y.Z [dir]" >&2
    exit 1
fi

if ! command -v gh > /dev/null 2>&1; then
    echo "❌ gh (GitHub CLI) not found in PATH" >&2
    echo "Install: https://cli.github.com/" >&2
    exit 1
fi

if [[ ! -d "${DIR}" ]]; then
    echo "❌ Directory not found: ${DIR}" >&2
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

is_draft="$(release_gh release view "${TAG}" --repo "${REPO}" --json isDraft --jq .isDraft)"
if [[ "${is_draft}" != "true" ]]; then
    echo "❌ Refusing to upload: release ${TAG} is not a draft (isDraft=${is_draft})" >&2
    exit 1
fi

echo "→ Uploading ${#final_assets[@]} assets to ${TAG} (clobber enabled)"
release_gh release upload "${TAG}" --repo "${REPO}" ${final_assets[@]+"${final_assets[@]}"} --clobber

echo "✅ Upload complete"

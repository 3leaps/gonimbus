#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=scripts/release-tag-common.sh
source "$(dirname "$0")/release-tag-common.sh"
cd "$tag_root"
"$tag_root/scripts/release-verify-tag.sh"
"$tag_root/scripts/release-inspect-tag-ruleset.sh" "$GONIMBUS_RELEASE_TAG"
remote_tag_absent || tag_die 'remote tag already exists'
git push origin "refs/tags/$GONIMBUS_RELEASE_TAG"
"$tag_root/scripts/release-verify-remote-tag.sh"
_tag_object="$(git rev-parse "refs/tags/$GONIMBUS_RELEASE_TAG")"
_tag_commit="$(git rev-parse "refs/tags/$GONIMBUS_RELEASE_TAG^{commit}")"
printf '# %s: compare with the approval record, then export for downstream ceremony steps:\n' "$GONIMBUS_RELEASE_TAG"
printf 'export GONIMBUS_EXPECTED_TAG_OBJECT=%s\n' "$_tag_object"
printf 'export GONIMBUS_EXPECTED_COMMIT=%s\n' "$_tag_commit"
unset _tag_object _tag_commit

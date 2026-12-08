#!/usr/bin/env bash
# Create and verify a signed tag locally; publication is a separate command.
set -euo pipefail
# shellcheck source=scripts/release-tag-common.sh
source "$(dirname "$0")/release-tag-common.sh"
cd "$tag_root"
message=""
# Cleanup must be armed before public verification homes are created.
# The operator signing home and its agent/card state are never discarded.
trap 'tag_cleanup_homes; rm -f "$message"' EXIT
trap 'tag_cleanup_homes; rm -f "$message"; exit 143' TERM INT
tag_version
tag_identity
tag_key_selector
tag_checkout
remote_tag_absent || tag_die 'remote tag already exists'
[[ -z "$(git show-ref --tags "refs/tags/$GONIMBUS_RELEASE_TAG" || true)" ]] || tag_die 'local tag already exists'
tag_prepare_signing_home
message="$(mktemp)"
trap 'tag_cleanup_homes; rm -f "$message"' EXIT
trap 'tag_cleanup_homes; rm -f "$message"; exit 143' TERM INT
tag_expected_message > "$message"
export GIT_COMMITTER_NAME="$GONIMBUS_TAGGER_NAME" GIT_COMMITTER_EMAIL="$GONIMBUS_TAGGER_EMAIL"
# Host git may be configured for SSH signing (gpg.format=ssh) or a custom GPG
# program. Report any override (PDR-0008 §2.10), then force OpenPGP/gpg so the
# committed pin is always what signs the tag.
_cfg_format="$(git config --get gpg.format 2> /dev/null || true)"
_cfg_program="$(git config --get gpg.program 2> /dev/null || true)"
_cfg_openpgp_program="$(git config --get gpg.openpgp.program 2> /dev/null || true)"
if [[ -n "$_cfg_format" && "$_cfg_format" != openpgp ]]; then
    echo "[note] host git gpg.format=$_cfg_format overridden to openpgp for release tag signing" >&2
fi
if [[ -n "$_cfg_program" && "$_cfg_program" != gpg ]]; then
    echo "[note] host git gpg.program=$_cfg_program overridden to gpg for release tag signing" >&2
fi
if [[ -n "$_cfg_openpgp_program" && "$_cfg_openpgp_program" != gpg ]]; then
    echo "[note] host git gpg.openpgp.program=$_cfg_openpgp_program overridden to gpg for release tag signing" >&2
fi
unset _cfg_format _cfg_program _cfg_openpgp_program
git -c gpg.format=openpgp -c gpg.program=gpg -c gpg.openpgp.program=gpg tag -s -a --cleanup=verbatim \
    -u "$GONIMBUS_PGP_KEY_ID" -F "$message" "$GONIMBUS_RELEASE_TAG" HEAD
"$tag_root/scripts/release-verify-tag.sh"
echo '[ok] signed tag is local only'

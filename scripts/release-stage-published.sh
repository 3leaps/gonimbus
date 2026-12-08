#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Clean-room download and full verification of the published GitHub release
# against the retained pre-publication verification record and forge release
# attestations (PDR-0008 / PDR-0010).
#
# Exit codes:
#   0  COMPLETE                       clean-room download, record match, signatures, and attestations verified
#   1  NO_ACTION                      invalid inputs or missing prerequisites
#   5  PUBLISHED_VERIFICATION_FAILED  published release failed integrity, record, or attestation checks
set -euo pipefail
for _git_var in $(compgen -e); do
    case "$_git_var" in
        GIT_COMMITTER_NAME | GIT_COMMITTER_EMAIL | GIT_AUTHOR_NAME | GIT_AUTHOR_EMAIL) ;;
        GIT_*) unset "$_git_var" ;;
    esac
done
unset _git_var
export GIT_NO_REPLACE_OBJECTS=1

fail_with() {
    local code="$1" status="$2" msg="$3"
    echo "error: $msg" >&2
    echo "STATUS=$status" >&2
    exit "$code"
}
die() {
    fail_with 1 NO_ACTION "$*"
}
fail_verify() {
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "$*"
}

caller_pwd="$(pwd -P)"
root="$(cd "$(dirname "$0")/.." && pwd -P)"
cd "$root"
# shellcheck source=scripts/release-gh.sh
source "$root/scripts/release-gh.sh"
# shellcheck source=scripts/release-decernor.sh
source "$root/scripts/release-decernor.sh"
resolve_release_decernor ceremony || die 'trusted Decernor identity/version check failed'

record_path="${GONIMBUS_PREPUBLISH_RECORD:-}"
positional=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --prepublish-record | --record)
            [[ $# -ge 2 ]] || die "$1 requires a path"
            record_path="$2"
            shift 2
            ;;
        --) shift; positional+=("$@"); break ;;
        -*) die "unknown flag: $1" ;;
        *) positional+=("$1"); shift ;;
    esac
done

if [[ "${positional[0]:-}" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
    export GONIMBUS_RELEASE_TAG="${positional[0]}"
    dest="${positional[1]:-dist/published}"
else
    dest="${positional[0]:-dist/published}"
fi
tag="${GONIMBUS_RELEASE_TAG:-}"
[[ "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || die 'canonical GONIMBUS_RELEASE_TAG required'
repo="3leaps/gonimbus"
binary="gonimbus"

# Pre-publication verification record is required (PDR-0010 A2).
if [[ -z "$record_path" ]]; then
    record_path="$caller_pwd/dist/release.prepublish.json"
fi
[[ "$record_path" == /* ]] || record_path="$caller_pwd/$record_path"
python3 -I - "$record_path" << 'PY' || die "unsafe or symlink pre-publication record path: $record_path"
import pathlib, sys
p = pathlib.Path(sys.argv[1])
if not p.is_absolute() or '..' in p.parts:
    raise SystemExit('unsafe record path')
cur = pathlib.Path(p.anchor)
for part in p.parts[1:]:
    cur = cur / part
    if cur.is_symlink():
        raise SystemExit(f'symlink component in record path: {cur}')
PY
[[ -f "$record_path" && ! -L "$record_path" && -s "$record_path" ]] ||
    die "missing pre-publication verification record: $record_path"

while [[ "$dest" == */ && "$dest" != "/" ]]; do
    dest="${dest%/}"
done
[[ -n "$dest" && "$dest" != "." && "$dest" != ".." && "$dest" != "/" ]] || die 'unsafe published staging destination'
[[ "$dest" == /* ]] || dest="$caller_pwd/$dest"
while [[ "$dest" == */ && "$dest" != "/" ]]; do
    dest="${dest%/}"
done
[[ "$dest" != "/" && "$dest" != "$root" && "$dest" != "$caller_pwd" && ! -L "$dest" && ! -L "$dest.anchor" ]] ||
    die 'unsafe published staging destination'
python3 -I - "$dest" "$dest.anchor" << 'PY' || die 'unsafe published staging destination (symlink ancestor)'
import pathlib, sys
for raw in sys.argv[1:]:
    p = pathlib.Path(raw)
    if not p.is_absolute() or '..' in p.parts:
        raise SystemExit(f'unsafe destination path: {raw}')
    cur = pathlib.Path(p.anchor)
    for part in p.parts[1:]:
        cur = cur / part
        if cur.is_symlink():
            raise SystemExit(f'symlink component in destination path: {cur}')
PY
rm -rf "$dest" "$dest.anchor"

scratch="$(mktemp -d)"
staged="$scratch/staged"
mkdir -p "$staged"
staged_ok=0
cleanup() {
    rm -rf "$scratch"
    if [[ "$staged_ok" -ne 1 ]]; then
        rm -rf "$dest" "$dest.anchor"
    fi
}
trap cleanup EXIT

GONIMBUS_RELEASE_TAG="$tag" GONIMBUS_ANCHOR_OUT="$scratch/anchor" "$root/scripts/release-verify-published-tag.sh" > /dev/null ||
    fail_verify "published tag $tag failed verification"
commit="$(awk -F= '$1=="commit" {print $2}' "$scratch/anchor")"
object="$(awk -F= '$1=="object" {print $2}' "$scratch/anchor")"
[[ "$commit" =~ ^[0-9a-f]{40}$ && "$object" =~ ^[0-9a-f]{40}$ ]] || fail_verify 'verification returned no valid anchor'

# Load committed release asset declaration from the verified tagged commit.
decl_sha256="$(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" field --commit "$commit" --name sha256)" ||
    fail_verify 'could not read config/release/release-assets.json from tagged commit'
packages=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && packages+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$commit" --tag "$tag" --group packages)
expected=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && expected+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$commit" --tag "$tag" --group all)
repo_pairs=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && repo_pairs+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$commit" --tag "$tag" --group repo-pairs)
unset _line
[[ ${#packages[@]} -gt 0 && ${#expected[@]} -gt 0 ]] || fail_verify 'release-assets.json declared no assets'

# Validate pre-publication record binds this exact tag, object, commit, declaration, release_id, and asset set.
python3 -I - "$record_path" "$repo" "$tag" "$object" "$commit" "$decl_sha256" ${expected[@]+"${expected[@]}"} << 'PY' || fail_verify 'pre-publication verification record does not match verified tag or declaration'
import json, os, pathlib, sys
rec_path, repo, tag, obj, commit, decl_sha, *expected = sys.argv[1:]
rfd = os.open(rec_path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
with os.fdopen(rfd, 'rb') as rfh:
    rec = json.loads(rfh.read().decode('utf-8'))
if rec.get('schema_version') != 1:
    raise SystemExit('invalid schema_version')
if rec.get('repository') != repo or rec.get('tag') != tag:
    raise SystemExit('repository/tag mismatch')
if rec.get('tag_object') != obj or rec.get('commit') != commit:
    raise SystemExit('tag_object/commit mismatch')
rid = rec.get('release_id')
if not isinstance(rid, int) or isinstance(rid, bool) or rid <= 0:
    raise SystemExit('invalid release_id in pre-publication record')
if rec.get('declaration_sha256') != decl_sha:
    raise SystemExit('declaration_sha256 mismatch')
assets = rec.get('assets')
if not isinstance(assets, dict) or sorted(assets.keys()) != sorted(expected):
    raise SystemExit('asset set mismatch in pre-publication record')
for name, meta in assets.items():
    if not isinstance(meta, dict):
        raise SystemExit(f'invalid asset entry {name}')
    if 'id' in meta and meta['id'] is not None:
        aid = meta['id']
        if not isinstance(aid, int) or isinstance(aid, bool) or aid <= 0:
            raise SystemExit(f'invalid asset id for {name}')
intent = rec.get('intent')
if not isinstance(intent, dict) or not isinstance(intent.get('prerelease'), bool) or not isinstance(intent.get('latest'), bool):
    raise SystemExit('invalid intent in pre-publication record')
PY

record_release_id="$(jq -r '.release_id' "$record_path")"
intent_prerelease="$(jq -r '.intent.prerelease' "$record_path")"
intent_latest="$(jq -r '.intent.latest' "$record_path")"

release_gh api "repos/$repo/releases/tags/$tag" > "$scratch/release.json" ||
    fail_verify "could not read published release metadata for $tag"
jq -e --arg tag "$tag" --argjson rid "$record_release_id" --argjson pre "$intent_prerelease" \
    '.id == $rid and .tag_name == $tag and .draft == false and .immutable == true and .prerelease == $pre' "$scratch/release.json" > /dev/null ||
    fail_verify 'release is not a published immutable release matching recorded release_id and prerelease intent'

if [[ "$intent_latest" == true ]]; then
    latest_meta="$(release_gh api "repos/$repo/releases/latest")" ||
        fail_verify "could not read repos/$repo/releases/latest"
    [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]] ||
        fail_verify "published release $tag is not marked latest as recorded"
else
    if latest_meta="$(release_gh api "repos/$repo/releases/latest" 2> /dev/null)"; then
        if [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]]; then
            fail_verify "published release $tag is unexpectedly marked latest despite latest=false intent"
        fi
    fi
fi

printf '%s\n' ${expected[@]+"${expected[@]}"} | LC_ALL=C sort > "$scratch/expected.names"
jq -r '.assets[].name' "$scratch/release.json" | LC_ALL=C sort > "$scratch/remote.names"
cmp -s "$scratch/expected.names" "$scratch/remote.names" || fail_verify 'published release asset names do not match expected set'

mkdir -p "$scratch/download"
release_gh release download "$tag" --repo "$repo" --dir "$scratch/download" ||
    fail_verify 'could not download published release assets'

while IFS= read -r name; do
    file="$scratch/download/$name"
    [[ -f "$file" && ! -L "$file" && -s "$file" ]] || fail_verify "missing downloaded asset $name"
    size="$(wc -c < "$file" | tr -d ' ')"
    sha_hex="$(python3 -I -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$file")"
    digest="sha256:$sha_hex"
    # Verify against BOTH GitHub release metadata AND the retained pre-publication record!
    jq -e --arg name "$name" --argjson size "$size" --arg digest "$digest" \
        '.assets[] | select(.name == $name and .size == $size and .digest == $digest)' "$scratch/release.json" > /dev/null ||
        fail_verify "downloaded asset $name does not match published release metadata"
    jq -e --arg name "$name" --argjson size "$size" --arg sha "$sha_hex" \
        '.assets[$name].size == $size and .assets[$name].sha256 == $sha' "$record_path" > /dev/null ||
        fail_verify "downloaded asset $name does not match retained pre-publication verification record"
    rec_asset_id="$(jq -r --arg name "$name" '.assets[$name].id // empty' "$record_path")"
    if [[ -n "$rec_asset_id" ]]; then
        jq -e --arg name "$name" --argjson aid "$rec_asset_id" \
            '.assets[] | select(.name == $name and .id == $aid)' "$scratch/release.json" > /dev/null ||
            fail_verify "published asset $name id does not match retained pre-publication verification record"
    fi
    mv "$file" "$staged/$name"
done < "$scratch/expected.names"

[[ -z "$(find "$scratch/download" -mindepth 1 -maxdepth 1 -print)" ]] || fail_verify 'unexpected downloaded files'

# Forge release attestation checks (PDR-0010 A5): release-level + per-asset.
release_gh release verify "$tag" --repo "github.com/$repo" --format json > "$scratch/attestation.json" ||
    fail_verify "release attestation verification command failed for $tag"
python3 -I - "$scratch/attestation.json" "$record_path" "$repo" "$tag" "$object" << 'PY' || fail_verify 'release attestation verification failed'
import json, pathlib, sys

att_path, rec_path, repo, tag, tag_object = sys.argv[1:]
att_raw = json.loads(pathlib.Path(att_path).read_text(encoding='utf-8'))
rec = json.loads(pathlib.Path(rec_path).read_text(encoding='utf-8'))

entries = att_raw if isinstance(att_raw, list) else [att_raw]
if not entries:
    raise SystemExit('empty release attestation')

expected_uri = f'pkg:github/{repo}@{tag}'
expected_assets = {name: meta['sha256'] for name, meta in rec['assets'].items()}

matched = False
for entry in entries:
    if not isinstance(entry, dict):
        continue
    vr = entry.get('verificationResult')
    stmt = vr.get('statement', entry) if isinstance(vr, dict) else entry.get('statement', entry)
    if not isinstance(stmt, dict):
        continue
    if stmt.get('predicateType') != 'https://in-toto.io/attestation/release/v0.2':
        continue
    pred = stmt.get('predicate', {})
    if pred.get('tag') != tag:
        continue
    pred_repo = pred.get('repository', '')
    if pred_repo not in (repo, f'github.com/{repo}', f'https://github.com/{repo}'):
        continue
    subjects = stmt.get('subject', [])
    tag_ok = False
    seen_assets = {}
    for subj in subjects:
        dig = subj.get('digest', {})
        if subj.get('uri') == expected_uri and dig.get('sha1') == tag_object:
            tag_ok = True
        name = subj.get('name')
        if name and 'sha256' in dig:
            seen_assets[name] = dig['sha256']
    if tag_ok and seen_assets == expected_assets:
        matched = True
        break

if not matched:
    raise SystemExit('no valid release attestation matching tag object and declared assets')
PY

while IFS= read -r name; do
    release_gh release verify-asset "$tag" "$staged/$name" --repo "github.com/$repo" --format json > /dev/null ||
        fail_verify "asset attestation verification command failed for $name"
done < "$scratch/expected.names"

# Verify checksums cover all declared packages and match
for bits in 256 512; do
    diff <(awk '{sub(/^\*/, "", $2); print $2}' "$staged/SHA${bits}SUMS" | LC_ALL=C sort) \
        <(printf '%s\n' ${packages[@]+"${packages[@]}"} | LC_ALL=C sort) > /dev/null ||
        fail_verify "SHA${bits}SUMS does not list exactly the expected packages"
done
"$root/scripts/verify-checksums.sh" "$staged" > /dev/null || fail_verify 'checksum verification failed'

# Verify staged public files match the tagged commit blobs (from declaration repo-pairs)
for pair in ${repo_pairs[@]+"${repo_pairs[@]}"}; do
    repo_path="${pair%%:*}"
    staged_name="${pair##*:}"
    git --no-replace-objects -C "$root" cat-file -e "$commit:$repo_path" 2> /dev/null || fail_verify "missing $repo_path at tagged commit $commit"
    git --no-replace-objects -C "$root" cat-file blob "$commit:$repo_path" > "$scratch/expected.blob"
    cmp -s "$scratch/expected.blob" "$staged/$staged_name" ||
        fail_verify "staged $staged_name differs from $repo_path at tagged commit $commit"
done

"$RELEASE_DECERNOR_BIN" fingerprint verify \
    --anchors "$staged/expected-fingerprints.txt" \
    --anchors-ndjson "$staged/expected-fingerprints.ndjson" \
    --gpg "$staged/${binary}-release-signing-key.asc" \
    --minisign "$staged/${binary}-minisign.pub" > /dev/null ||
    fail_verify 'published identity files failed decernor fingerprint verify'

"$root/scripts/release-verify-signatures.sh" --tag "$tag" "$staged" > /dev/null ||
    fail_verify 'manifest signature verification failed'

mkdir -p "$(dirname "$dest")"
python3 -I - "$dest" "$dest.anchor" << 'PY' || fail_verify 'unsafe published staging destination (symlink ancestor)'
import pathlib, sys
for raw in sys.argv[1:]:
    p = pathlib.Path(raw)
    if not p.is_absolute() or '..' in p.parts:
        raise SystemExit(f'unsafe destination path: {raw}')
    cur = pathlib.Path(p.anchor)
    for part in p.parts[1:]:
        cur = cur / part
        if cur.is_symlink():
            raise SystemExit(f'symlink component in destination path: {cur}')
PY
mv "$staged" "$dest"
python3 -I - "$scratch/anchor" "$dest.anchor" << 'PY' || fail_verify 'could not write published anchor exclusively'
import os, pathlib, sys
src_path, dst_path = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
payload = src_path.read_bytes()
flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
fd = os.open(str(dst_path), flags, 0o600)
try:
    with os.fdopen(fd, 'wb') as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
except Exception:
    dst_path.unlink(missing_ok=True)
    raise
dir_fd = os.open(str(dst_path.parent), os.O_RDONLY)
try:
    os.fsync(dir_fd)
finally:
    os.close(dir_fd)
PY
staged_ok=1
echo "[ok] published release $tag staged and verified in $dest"
echo "STATUS=COMPLETE"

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

scratch="$(mktemp -d)"
chmod 700 "$scratch"
staged="$scratch/staged"
mkdir -p "$staged"
cleanup() {
    rm -rf "$scratch"
}
trap cleanup EXIT

# Read external pre-publication record ONCE via pinned dir_fd traversal into $scratch/prepublish.json.
# All subsequent checks operate exclusively on $scratch/prepublish.json.
python3 -I - "$record_path" "$scratch/prepublish.json" << 'PY' || die "missing or unsafe pre-publication verification record: $record_path"
import os, pathlib, sys
rec_path, out_path = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
if not rec_path.is_absolute() or '..' in rec_path.parts or len(rec_path.parts) < 2:
    raise SystemExit('unsafe record path')
dir_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
cur_fd = os.open(rec_path.anchor, dir_flags)
try:
    for part in rec_path.parts[1:-1]:
        next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
        os.close(cur_fd)
        cur_fd = next_fd
    rfd = os.open(rec_path.parts[-1], os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0), dir_fd=cur_fd)
finally:
    os.close(cur_fd)
with os.fdopen(rfd, 'rb') as rfh:
    data = rfh.read()
if not data:
    raise SystemExit('empty pre-publication verification record')
wfd = os.open(str(out_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600)
with os.fdopen(wfd, 'wb') as wfh:
    wfh.write(data)
PY

# Verify no symlink ancestors exist along $dest / $dest.anchor and neither target already exists.
python3 -I - "$dest" "$dest.anchor" << 'PY' || die 'unsafe or existing published staging destination'
import os, pathlib, stat, sys
dir_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
for raw in sys.argv[1:]:
    p = pathlib.Path(raw)
    if not p.is_absolute() or '..' in p.parts or len(p.parts) < 2:
        raise SystemExit(f'unsafe destination path: {raw}')
    cur_fd = os.open(p.anchor, dir_flags)
    try:
        for part in p.parts[1:-1]:
            try:
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            except FileNotFoundError:
                break
            os.close(cur_fd)
            cur_fd = next_fd
        else:
            try:
                st = os.lstat(p.parts[-1], dir_fd=cur_fd)
                if stat.S_ISLNK(st.st_mode):
                    raise SystemExit(f'symlink leaf in destination path: {raw}')
                raise SystemExit(f'destination already exists: {raw}')
            except FileNotFoundError:
                pass
    finally:
        os.close(cur_fd)
PY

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

# Validate private pre-publication record binds this exact tag, object, commit, declaration, release_id, and asset set (with positive int asset IDs).
python3 -I - "$scratch/prepublish.json" "$repo" "$tag" "$object" "$commit" "$decl_sha256" ${expected[@]+"${expected[@]}"} << 'PY' || fail_verify 'pre-publication verification record does not match verified tag or declaration'
import json, pathlib, sys
rec_path, repo, tag, obj, commit, decl_sha, *expected = sys.argv[1:]
rec = json.loads(pathlib.Path(rec_path).read_text(encoding='utf-8'))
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
    aid = meta.get('id')
    if not isinstance(aid, int) or isinstance(aid, bool) or aid <= 0:
        raise SystemExit(f'missing or invalid asset id for {name}')
intent = rec.get('intent')
if not isinstance(intent, dict) or not isinstance(intent.get('prerelease'), bool) or not isinstance(intent.get('latest'), bool):
    raise SystemExit('invalid intent in pre-publication record')
PY

record_release_id="$(jq -r '.release_id' "$scratch/prepublish.json")"
intent_prerelease="$(jq -r '.intent.prerelease' "$scratch/prepublish.json")"
intent_latest="$(jq -r '.intent.latest' "$scratch/prepublish.json")"

release_gh api "repos/$repo/releases/tags/$tag" > "$scratch/release.json" ||
    fail_verify "could not read published release metadata for $tag"
jq -e --arg tag "$tag" --argjson rid "$record_release_id" --argjson pre "$intent_prerelease" \
    '.id == $rid and .tag_name == $tag and .draft == false and .immutable == true and .prerelease == $pre' "$scratch/release.json" > /dev/null ||
    fail_verify 'release is not a published immutable release matching recorded release_id and prerelease intent'

# Verify published release body matches anchored docs/releases/<tag>.md byte-for-byte and matches notes_sha256.
git --no-replace-objects -C "$root" cat-file -e "$commit:docs/releases/$tag.md" 2> /dev/null ||
    fail_verify "missing docs/releases/$tag.md at tagged commit $commit"
git --no-replace-objects -C "$root" cat-file blob "$commit:docs/releases/$tag.md" > "$scratch/expected.notes.md"
python3 -I - "$scratch/release.json" "$scratch/prepublish.json" "$scratch/expected.notes.md" << 'PY' || fail_verify 'published release body differs from anchored release notes or notes_sha256'
import hashlib, json, pathlib, sys
rel = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))
rec = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8'))
expected_bytes = pathlib.Path(sys.argv[3]).read_bytes()
if hashlib.sha256(expected_bytes).hexdigest() != rec.get('notes_sha256'):
    raise SystemExit('notes_sha256 mismatch')
body = rel.get('body')
if not isinstance(body, str) or body.encode('utf-8') != expected_bytes:
    raise SystemExit('published release body mismatch')
PY

if [[ "$intent_latest" == true ]]; then
    latest_meta="$(release_gh api "repos/$repo/releases/latest")" ||
        fail_verify "could not read repos/$repo/releases/latest"
    [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]] ||
        fail_verify "published release $tag is not marked latest as recorded"
else
    latest_rc=0
    release_gh api -i "repos/$repo/releases/latest" > "$scratch/latest.out" 2> "$scratch/latest.err" || latest_rc=$?
    python3 -I - "$latest_rc" "$scratch/latest.out" "$scratch/latest.err" "$tag" << 'PY' || fail_verify "latest release verification failed for latest=false intent"
import json, pathlib, re, sys
rc = int(sys.argv[1])
out_text = pathlib.Path(sys.argv[2]).read_text(encoding='utf-8', errors='replace')
tag = sys.argv[4]

status = None
body = out_text
m = re.match(r'^HTTP/[0-9.]+ ([0-9]{3})\b', out_text)
if m:
    status = int(m.group(1))
    if '\r\n\r\n' in out_text:
        body = out_text.split('\r\n\r\n', 1)[1]
    elif '\n\n' in out_text:
        body = out_text.split('\n\n', 1)[1]
    else:
        body = ''

if rc != 0:
    if status == 404:
        raise SystemExit(0)
    if status is None:
        try:
            parsed = json.loads(body)
        except Exception:
            parsed = None
        if isinstance(parsed, dict) and str(parsed.get('status', '')) == '404':
            raise SystemExit(0)
    raise SystemExit(f'unexpected error querying releases/latest (rc={rc}, status={status})')

if status is not None and status != 200:
    raise SystemExit(f'unexpected HTTP status {status} from releases/latest')
data = json.loads(body)
if not isinstance(data, dict):
    raise SystemExit('malformed releases/latest response')
latest_tag = data.get('tag_name')
if not isinstance(latest_tag, str) or not latest_tag:
    raise SystemExit('missing tag_name in releases/latest response')
if latest_tag == tag:
    raise SystemExit(f'published release {tag} is unexpectedly marked latest despite latest=false intent')
PY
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
        '.assets[$name].size == $size and .assets[$name].sha256 == $sha' "$scratch/prepublish.json" > /dev/null ||
        fail_verify "downloaded asset $name does not match retained pre-publication verification record"
    rec_asset_id="$(jq -r --arg name "$name" '.assets[$name].id' "$scratch/prepublish.json")"
    jq -e --arg name "$name" --argjson aid "$rec_asset_id" \
        '.assets[] | select(.name == $name and .id == $aid)' "$scratch/release.json" > /dev/null ||
        fail_verify "published asset $name id does not match retained pre-publication verification record"
    mv "$file" "$staged/$name"
done < "$scratch/expected.names"

[[ -z "$(find "$scratch/download" -mindepth 1 -maxdepth 1 -print)" ]] || fail_verify 'unexpected downloaded files'

# Forge release attestation checks (PDR-0010 A5): release-level + per-asset.
release_gh release verify "$tag" --repo "github.com/$repo" --format json > "$scratch/attestation.json" ||
    fail_verify "release attestation verification command failed for $tag"
python3 -I - "$scratch/attestation.json" "$scratch/prepublish.json" "$repo" "$tag" "$object" << 'PY' || fail_verify 'release attestation verification failed'
import json, pathlib, sys

att_path, rec_path, repo, tag, tag_object = sys.argv[1:]
att_raw = json.loads(pathlib.Path(att_path).read_text(encoding='utf-8'))
rec = json.loads(pathlib.Path(rec_path).read_text(encoding='utf-8'))

entries = att_raw if isinstance(att_raw, list) else [att_raw]
if not entries:
    raise SystemExit('empty release attestation')

expected_uri = f'pkg:github/{repo}@{tag}'
expected_release_id = rec['release_id']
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
    if not isinstance(pred, dict):
        continue
    if pred.get('tag') != tag:
        continue
    pred_repo = pred.get('repository', '')
    if pred_repo not in (repo, f'github.com/{repo}', f'https://github.com/{repo}'):
        continue
    if 'databaseId' in pred and pred['databaseId'] is not None:
        dbid = pred['databaseId']
        if isinstance(dbid, bool):
            continue
        if isinstance(dbid, str):
            if dbid != str(expected_release_id):
                continue
        elif not isinstance(dbid, int) or dbid != expected_release_id:
            continue
    if 'purl' in pred and pred['purl'] is not None:
        if pred['purl'] != expected_uri:
            continue
    subjects = stmt.get('subject')
    if not isinstance(subjects, list):
        continue
    tag_ok = False
    seen_assets = {}
    subjects_ok = True
    for subj in subjects:
        if not isinstance(subj, dict):
            subjects_ok = False
            break
        dig = subj.get('digest')
        if not isinstance(dig, dict):
            subjects_ok = False
            break
        if subj.get('uri') == expected_uri and 'name' not in subj:
            if dig.get('sha1') == tag_object and not tag_ok:
                tag_ok = True
            else:
                subjects_ok = False
                break
        else:
            name = subj.get('name')
            sha256 = dig.get('sha256')
            if not isinstance(name, str) or not name or not isinstance(sha256, str) or not sha256:
                subjects_ok = False
                break
            if name in seen_assets:
                subjects_ok = False
                break
            seen_assets[name] = sha256
    if not subjects_ok:
        continue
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

python3 -I - "$staged" "$scratch/anchor" "$dest" << 'PY' || fail_verify 'could not install published staging directory and anchor exclusively'
import os, pathlib, sys

staged_path, anchor_src, dest_raw = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
if not dest_raw.is_absolute() or '..' in dest_raw.parts or len(dest_raw.parts) < 2:
    raise SystemExit(f'unsafe destination path: {dest_raw}')

dir_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
parent_fd = os.open(dest_raw.anchor, dir_flags)
try:
    for part in dest_raw.parts[1:-1]:
        try:
            next_fd = os.open(part, dir_flags, dir_fd=parent_fd)
        except FileNotFoundError:
            try:
                os.mkdir(part, 0o755, dir_fd=parent_fd)
            except FileExistsError:
                pass
            next_fd = os.open(part, dir_flags, dir_fd=parent_fd)
        os.close(parent_fd)
        parent_fd = next_fd

    dest_name = dest_raw.parts[-1]
    anchor_name = f'{dest_name}.anchor'
    tmp_name = f'.{dest_name}.tmp.{os.getpid()}'

    # Assemble verified files inside a private 0700 sibling temp dir in pinned parent_fd,
    # then atomically publish via same-filesystem dir_fd rename and verify (st_dev, st_ino).
    os.mkdir(tmp_name, 0o700, dir_fd=parent_fd)
    tmp_fd = -1
    created_files = []
    renamed = False
    anchor_created = False
    try:
        tmp_fd = os.open(tmp_name, dir_flags, dir_fd=parent_fd)
        tmp_stat = os.fstat(tmp_fd)
        for item in sorted(staged_path.iterdir()):
            if not item.is_file() or item.is_symlink():
                raise SystemExit(f'unexpected staged item: {item.name}')
            data = item.read_bytes()
            wfd = os.open(item.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o644, dir_fd=tmp_fd)
            created_files.append(item.name)
            with os.fdopen(wfd, 'wb') as wfh:
                wfh.write(data)
                wfh.flush()
                os.fsync(wfh.fileno())
        os.fsync(tmp_fd)

        try:
            os.lstat(dest_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        else:
            raise SystemExit(f'destination already exists: {dest_raw}')

        os.rename(tmp_name, dest_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        renamed = True
        dest_stat = os.lstat(dest_name, dir_fd=parent_fd)
        if (dest_stat.st_dev, dest_stat.st_ino) != (tmp_stat.st_dev, tmp_stat.st_ino):
            raise SystemExit(f'destination identity changed across rename: {dest_raw}')
        os.fchmod(tmp_fd, 0o755)
        os.fsync(parent_fd)

        anchor_payload = anchor_src.read_bytes()
        afd = os.open(anchor_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600, dir_fd=parent_fd)
        anchor_created = True
        with os.fdopen(afd, 'wb') as afh:
            afh.write(anchor_payload)
            afh.flush()
            os.fsync(afh.fileno())
        os.fsync(parent_fd)
    except Exception:
        if anchor_created:
            try:
                os.unlink(anchor_name, dir_fd=parent_fd)
            except OSError:
                pass
        if not renamed:
            if tmp_fd != -1:
                for fname in created_files:
                    try:
                        os.unlink(fname, dir_fd=tmp_fd)
                    except OSError:
                        pass
                os.close(tmp_fd)
                tmp_fd = -1
            try:
                os.rmdir(tmp_name, dir_fd=parent_fd)
            except OSError:
                pass
        raise
    finally:
        if tmp_fd != -1:
            os.close(tmp_fd)
finally:
    os.close(parent_fd)
PY
echo "[ok] published release $tag staged and verified in $dest"
echo "STATUS=COMPLETE"

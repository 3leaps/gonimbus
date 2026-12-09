#!/usr/bin/env bash
# Promote a draft release to published, only after the draft on GitHub is shown
# to be exactly the locally verified set (PDR-0008 / PDR-0010).
#
# Usage:
#   release-publish.sh [--prerelease|--no-prerelease] [--latest|--no-latest] \
#       [--stage-only] [--resume] [--record <path>] vX.Y.Z [source_dir]
#
# Exit codes (PDR-0010):
#   0  COMPLETE                       published and post-publish checks passed
#   1  NO_ACTION                      pre-flight or verification failed before promote
#   3  STAGED_UNPUBLISHED             pre-pub record written, promote not attempted
#   4  PUBLICATION_FAILED             promote failed; release confirmed still draft
#   5  PUBLISHED_VERIFICATION_FAILED  release published, post-publish verification failed
#   6  PUBLICATION_STATE_UNKNOWN      promote failed and state could not be confirmed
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

intent_prerelease="${GONIMBUS_RELEASE_PRERELEASE:-}"
intent_latest="${GONIMBUS_RELEASE_LATEST:-}"
record_path="${GONIMBUS_PREPUBLISH_RECORD:-}"
stage_only=0
resume=0
positional=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --prerelease) intent_prerelease=true; shift ;;
        --no-prerelease) intent_prerelease=false; shift ;;
        --latest) intent_latest=true; shift ;;
        --no-latest) intent_latest=false; shift ;;
        --stage-only) stage_only=1; shift ;;
        --resume) resume=1; shift ;;
        --record)
            [[ $# -ge 2 ]] || die '--record requires a path'
            record_path="$2"
            shift 2
            ;;
        --) shift; positional+=("$@"); break ;;
        -*) die "unknown flag: $1" ;;
        *) positional+=("$1"); shift ;;
    esac
done

tag="${positional[0]:-}"
src="${positional[1]:-dist/release}"
[[ "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] ||
    die 'usage: release-publish.sh [--prerelease|--no-prerelease] [--latest|--no-latest] [--stage-only] [--resume] [--record <path>] vX.Y.Z [source_dir]'

caller_pwd="$(pwd -P)"
root="$(cd "$(dirname "$0")/.." && pwd -P)"
# shellcheck source=scripts/release-gh.sh
source "$root/scripts/release-gh.sh"
# shellcheck source=scripts/release-decernor.sh
source "$root/scripts/release-decernor.sh"
resolve_release_decernor ceremony || die 'trusted Decernor identity/version check failed'

repo="3leaps/gonimbus"
binary="gonimbus"
for tool in gh jq minisign gpg gpgconf cmp git python3; do
    command -v "$tool" > /dev/null 2>&1 || die "$tool not found in PATH"
done
[[ -d "$src" && ! -L "$src" ]] || die "source dir not found: $src"

# 1. Read staged anchor and verify published tag against it.
anchor="$src.anchor"
[[ -f "$anchor" && ! -L "$anchor" ]] || die "missing $anchor; stage packages with make release-download"
[[ "$(awk -F= '$1=="tag" {print $2}' "$anchor")" == "$tag" ]] || die 'staged anchor is for a different tag'
anchor_object="$(awk -F= '$1=="object" {print $2}' "$anchor")"
anchor_commit="$(awk -F= '$1=="commit" {print $2}' "$anchor")"
[[ "$anchor_object" =~ ^[0-9a-f]{40}$ && "$anchor_commit" =~ ^[0-9a-f]{40}$ ]] || die 'staged anchor is malformed'

GONIMBUS_RELEASE_TAG="$tag" GONIMBUS_EXPECTED_TAG_OBJECT="$anchor_object" GONIMBUS_EXPECTED_COMMIT="$anchor_commit" \
    "$root/scripts/release-verify-published-tag.sh" > /dev/null ||
    die 'published tag no longer matches the verified anchor'

# Load committed release asset declaration from the anchored commit (never working tree).
decl_sha256="$(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" field --commit "$anchor_commit" --name sha256)" ||
    die 'could not read config/release/release-assets.json from anchored commit'
packages=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && packages+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$tag" --group packages)
provenance=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && provenance+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$tag" --group provenance)
expected=()
while IFS= read -r _line; do
    [[ -n "$_line" ]] && expected+=("$_line")
done < <(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --commit "$anchor_commit" --tag "$tag" --group all)
unset _line
[[ ${#packages[@]} -gt 0 && ${#expected[@]} -gt 0 ]] || die 'release-assets.json declared no assets'

# Resolve publish intent (default from declaration; explicit flags override).
if [[ -z "$intent_prerelease" || -z "$intent_latest" ]]; then
    read -r _def_pre _def_lat < <(python3 -I - "$root" "$anchor_commit" << 'PY'
import json, subprocess, sys
raw = subprocess.check_output(['git', '--no-replace-objects', '-C', sys.argv[1], 'cat-file', 'blob', f'{sys.argv[2]}:config/release/release-assets.json'])
intent = json.loads(raw)['default_publish_intent']
print('true' if intent['prerelease'] else 'false', 'true' if intent['latest'] else 'false')
PY
    )
    [[ -n "$intent_prerelease" ]] || intent_prerelease="$_def_pre"
    [[ -n "$intent_latest" ]] || intent_latest="$_def_lat"
    unset _def_pre _def_lat
fi
[[ "$intent_prerelease" == true || "$intent_prerelease" == false ]] || die "invalid prerelease intent: $intent_prerelease"
[[ "$intent_latest" == true || "$intent_latest" == false ]] || die "invalid latest intent: $intent_latest"
if [[ "$intent_prerelease" == true && "$intent_latest" == true ]]; then
    die 'prerelease=true and latest=true cannot both be set'
fi

gpg_home="$(mktemp -d)"
fresh="$(mktemp -d)"
pinned="$(mktemp -d)"
trap 'gpgconf --homedir "$gpg_home" --kill all > /dev/null 2>&1 || true; rm -rf "$gpg_home" "$fresh" "$pinned"' EXIT
chmod 700 "$gpg_home" "$pinned"
verified="$pinned/verified"
mkdir -p "$verified"

# Snapshot expected local files once into private $verified via O_NOFOLLOW;
# all subsequent verification, draft comparison, and pre-pub hashing operate on $verified only.
for want in ${expected[@]+"${expected[@]}"}; do
    [[ -f "$src/$want" && ! -L "$src/$want" && -s "$src/$want" ]] || die "missing local release file: $want"
done
python3 -I - "$src" "$verified" ${expected[@]+"${expected[@]}"} << 'PY' || die 'failed to snapshot local release files'
import os, pathlib, sys
src_dir, dst_dir, *names = sys.argv[1:]
src_fd = os.open(src_dir, os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0))
try:
    for name in names:
        rfd = os.open(name, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0), dir_fd=src_fd)
        with os.fdopen(rfd, 'rb') as rfh:
            data = rfh.read()
        if not data:
            raise SystemExit(f'empty local release file: {name}')
        wfd = os.open(str(pathlib.Path(dst_dir) / name), os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600)
        with os.fdopen(wfd, 'wb') as wfh:
            wfh.write(data)
finally:
    os.close(src_fd)
PY

# The notes asset must match docs/releases/<tag>.md at the anchored tag commit.
tagged_notes="$(git -C "$root" rev-parse --verify --quiet "$anchor_commit:docs/releases/$tag.md")" ||
    die "docs/releases/$tag.md is absent at the tagged commit"
[[ "$(git -C "$root" hash-object -- "$verified/release-notes-$tag.md")" == "$tagged_notes" ]] ||
    die "release-notes-$tag.md differs from docs/releases/$tag.md at the tagged commit"

# 2. Read back draft release metadata (tag_name, target_commitish, prerelease, body, assets, id).
releases_json="$(release_gh api "repos/$repo/releases?per_page=100")" ||
    die "could not list releases for $repo"
draft_json="$(jq -c --arg tag "$tag" '[.[] | select(.tag_name == $tag)]' <<< "$releases_json")"
[[ "$(jq 'length' <<< "$draft_json")" == 1 ]] || die "expected exactly one release for $tag"
draft_obj="$(jq -c '.[0]' <<< "$draft_json")"
[[ "$(jq -r '.draft' <<< "$draft_obj")" == true ]] || die "$tag is not a draft; refusing to re-promote"
release_id="$(jq -r '.id' <<< "$draft_obj")"
[[ "$release_id" =~ ^[1-9][0-9]*$ ]] || die "invalid release id for $tag"
draft_target="$(jq -r '.target_commitish // ""' <<< "$draft_obj")"
[[ "$draft_target" == "$anchor_commit" || "$draft_target" == "$tag" ]] ||
    die "draft target_commitish ($draft_target) does not match anchored commit ($anchor_commit)"

# Compare draft body directly from JSON against exact tagged UTF-8 blob bytes.
git -C "$root" cat-file blob "$anchor_commit:docs/releases/$tag.md" > "$pinned/notes.md"
printf '%s\n' "$draft_obj" > "$pinned/draft.json"
python3 -I - "$pinned/notes.md" "$pinned/draft.json" << 'PY' || die 'draft release body differs from committed release notes'
import json, pathlib, sys
expected = pathlib.Path(sys.argv[1]).read_bytes().decode('utf-8')
actual = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8')).get('body')
if not isinstance(actual, str) or actual != expected:
    raise SystemExit(1)
PY

diff <(jq -r '.assets[].name' <<< "$draft_obj" | LC_ALL=C sort) <(printf '%s\n' ${expected[@]+"${expected[@]}"} | LC_ALL=C sort) > /dev/null ||
    die 'draft assets differ from the expected set'

# 3. Each manifest lists exactly the packages, and they match.
for bits in 256 512; do
    diff <(awk '{sub(/^\*/, "", $2); print $2}' "$verified/SHA${bits}SUMS" | LC_ALL=C sort) \
        <(printf '%s\n' ${packages[@]+"${packages[@]}"} | LC_ALL=C sort) > /dev/null ||
        die "SHA${bits}SUMS does not list exactly the expected packages"
    if command -v "sha${bits}sum" > /dev/null 2>&1; then
        (cd "$verified" && "sha${bits}sum" -c "SHA${bits}SUMS" > /dev/null)
    else
        (cd "$verified" && shasum -a "$bits" -c "SHA${bits}SUMS" > /dev/null)
    fi || die 'local packages do not match the manifests'
done

# 4. Signatures verify against pins committed in the anchored tag commit (inert blobs).
tagged_blob() {
    local path="$1" out="$2" mode
    mode="$(git -C "$root" ls-tree "$anchor_commit" -- "$path" | awk '{print $1}')"
    [[ "$mode" == 100644 || "$mode" == 100755 ]] || die "committed $path required in the tagged commit"
    git -C "$root" cat-file blob "$anchor_commit:$path" > "$out"
    [[ -s "$out" ]] || die "committed $path is empty in the tagged commit"
}
tagged_blob keys/expected-fingerprints.txt "$pinned/anchors"
tagged_blob keys/expected-fingerprints.ndjson "$pinned/anchors.ndjson"
tagged_blob docs/security/release-signing-keys.asc "$pinned/pgp.asc"
tagged_blob "docs/security/${binary}-minisign.pub" "$pinned/minisign.pub"
pin_gpg="$(awk '$1=="gpg" {print $2}' "$pinned/anchors")"
pin_minisign="$(awk '$1=="minisign" {print $2}' "$pinned/anchors")"
[[ "$pin_gpg" =~ ^[0-9A-F]{40}$ && "$pin_minisign" =~ ^[0-9a-f]{64}$ ]] || die 'committed pins are malformed'
"$RELEASE_DECERNOR_BIN" fingerprint verify \
    --anchors "$pinned/anchors" \
    --anchors-ndjson "$pinned/anchors.ndjson" \
    --gpg "$pinned/pgp.asc" --minisign "$pinned/minisign.pub" > /dev/null ||
    die 'tagged public exports do not match the fingerprint anchors'

cmp -s "$pinned/minisign.pub" "$verified/${binary}-minisign.pub" ||
    die 'staged minisign key is not the key committed in the tagged commit (not byte-identical to the tagged commit)'
cmp -s "$pinned/anchors" "$verified/expected-fingerprints.txt" ||
    die 'staged expected-fingerprints.txt is not byte-identical to keys/expected-fingerprints.txt at the tagged commit'
cmp -s "$pinned/anchors.ndjson" "$verified/expected-fingerprints.ndjson" ||
    die 'staged expected-fingerprints.ndjson is not byte-identical to keys/expected-fingerprints.ndjson at the tagged commit'

gpg --homedir "$gpg_home" --batch --quiet --import "$pinned/pgp.asc" 2> /dev/null || die 'committed PGP key failed to import'
listing="$(gpg --homedir "$gpg_home" --batch --with-colons --with-subkey-fingerprint --list-keys)"
[[ "$(awk -F: '$1=="pub" {n++} END {print n+0}' <<< "$listing")" == 1 ]] || die 'committed PGP key must hold exactly one primary'
[[ "$(awk -F: '$1=="fpr" {print $10; exit}' <<< "$listing")" == "$pin_gpg" ]] || die 'committed PGP key is not the anchored primary'
pin_subkey="$(awk -F: '$1=="sub" {s=1; cap=$12; next} s && $1=="fpr" {if (cap ~ /s/) print $10; s=0}' <<< "$listing")"
[[ "$pin_subkey" =~ ^[0-9A-F]{40}$ ]] || die 'committed PGP key must hold exactly one signing subkey'

staged_home="$(mktemp -d)"
chmod 700 "$staged_home"
staged_key="$verified/${binary}-release-signing-key.asc"
check_staged_key() {
    local listing
    gpg --homedir "$staged_home" --batch --list-packets "$staged_key" > "$staged_home/packets" 2> /dev/null ||
        return 1
    ! grep -qE ':secret (key|sub key) packet:' "$staged_home/packets" || return 2
    gpg --homedir "$staged_home" --batch --quiet --import "$staged_key" 2> /dev/null || return 1
    listing="$(gpg --homedir "$staged_home" --batch --with-colons --with-subkey-fingerprint --list-keys)"
    [[ "$(awk -F: '$1=="sec" {n++} END {print n+0}' <<< "$listing")" == 0 ]] || return 2
    [[ "$(awk -F: '$1=="pub" {n++} END {print n+0}' <<< "$listing")" == 1 ]] || return 3
    [[ "$(awk -F: '$1=="fpr" {print $10; exit}' <<< "$listing")" == "$pin_gpg" ]] || return 3
    [[ "$(awk -F: '$1=="sub" {s=1; cap=$12; next} s && $1=="fpr" {if (cap ~ /s/) print $10; s=0}' <<< "$listing")" == "$pin_subkey" ]] ||
        return 3
}
staged_rc=0
check_staged_key || staged_rc=$?
gpgconf --homedir "$staged_home" --kill all > /dev/null 2>&1 || true
rm -rf "$staged_home"
case "$staged_rc" in
    0) ;;
    2) die 'staged PGP key asset contains secret key material' ;;
    3) die 'staged PGP key asset is not the committed primary with its pinned signing subkey' ;;
    *) die 'staged PGP key asset is not a readable OpenPGP public key' ;;
esac
cmp -s "$pinned/pgp.asc" "$verified/${binary}-release-signing-key.asc" ||
    die 'staged PGP key asset is not byte-identical to docs/security/release-signing-keys.asc at the tagged commit'

for manifest in SHA256SUMS SHA512SUMS; do
    minisign -Vq -p "$pinned/minisign.pub" -m "$verified/$manifest" -x "$verified/$manifest.minisig" ||
        die "minisign verification failed for $manifest"
    gpg --homedir "$gpg_home" --batch --status-fd 1 --verify "$verified/$manifest.asc" "$verified/$manifest" 2> /dev/null |
        awk -v primary="$pin_gpg" -v subkey="$pin_subkey" '
          $2=="VALIDSIG" {valid++; signer=$3; signer_primary=$NF}
          $2=="GOODSIG" {good++}
          $2 ~ /^(EXPKEYSIG|EXPSIG|REVKEYSIG|KEYREVOKED|BADSIG|ERRSIG)$/ {bad++}
          END { exit !(valid==1 && good==1 && !bad && signer==subkey && signer_primary==primary) }' ||
        die "PGP signature on $manifest is not a good signature by the pinned signing subkey"
done

# 5. Re-read draft state and byte-verify every draft asset against local verified set.
pre_promote="$(release_gh api "repos/$repo/releases/$release_id")" || die "could not re-read draft release $release_id"
printf '%s\n' "$pre_promote" > "$pinned/pre_promote.json"
jq -e --argjson rid "$release_id" --arg tag "$tag" --arg commit "$anchor_commit" \
    '.id == $rid and .draft == true and .tag_name == $tag and (.target_commitish == $commit or .target_commitish == $tag)' \
    "$pinned/pre_promote.json" > /dev/null ||
    die "$tag draft metadata changed immediately before promote"
python3 -I - "$pinned/notes.md" "$pinned/pre_promote.json" << 'PY' || die 'draft release body changed immediately before promote'
import json, pathlib, sys
expected = pathlib.Path(sys.argv[1]).read_bytes().decode('utf-8')
actual = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8')).get('body')
if not isinstance(actual, str) or actual != expected:
    raise SystemExit(1)
PY
diff <(jq -r '.assets[].name' "$pinned/pre_promote.json" | LC_ALL=C sort) <(printf '%s\n' ${expected[@]+"${expected[@]}"} | LC_ALL=C sort) > /dev/null ||
    die 'draft assets differ from the expected set immediately before promote'
release_gh release download "$tag" --repo "$repo" --dir "$fresh" || die 'could not download the draft assets'
for want in ${expected[@]+"${expected[@]}"}; do
    cmp -s "$fresh/$want" "$verified/$want" || die "draft asset differs from the verified local file: $want"
done

# 6. Write (or --resume and verify) retained pre-publication verification record
#    via pinned dir_fd traversal (noclobber, O_NOFOLLOW, mode 0600, fsync),
#    record a lock marker beside $src.anchor, and retain a private copy in
#    $pinned/prepublish.json for post-publish checks.
[[ -n "$record_path" ]] || record_path="$src.prepublish.json"
[[ "$record_path" == /* ]] || record_path="$caller_pwd/$record_path"
lock_path="$src.prepublish.lock"
[[ "$lock_path" == /* ]] || lock_path="$caller_pwd/$lock_path"
python3 -I - "$record_path" "$lock_path" "$pinned/prepublish.json" "$resume" "$pinned/pre_promote.json" "$tag" "$anchor_object" "$anchor_commit" "$repo" "$release_id" \
    "$decl_sha256" "$intent_prerelease" "$intent_latest" "$verified" ${expected[@]+"${expected[@]}"} << 'PY' || die "could not write or verify pre-publication record $record_path"
import hashlib, json, os, pathlib, stat, sys

(
    record_path,
    lock_path,
    private_record_path,
    resume_flag,
    pre_promote_path,
    tag,
    tag_object,
    commit,
    repo,
    release_id_str,
    decl_sha256,
    intent_pre,
    intent_lat,
    verified_dir,
    *asset_names,
) = sys.argv[1:]

release_id = int(release_id_str)
if release_id <= 0:
    raise SystemExit('invalid release_id')

def open_parent_dir_fd(path: pathlib.Path, create_missing: bool) -> tuple[int, str]:
    if not path.is_absolute() or '..' in path.parts or len(path.parts) < 2:
        raise SystemExit(f'unsafe path: {path}')
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
    cur_fd = os.open(path.anchor, dir_flags)
    try:
        for part in path.parts[1:-1]:
            try:
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            except FileNotFoundError:
                if not create_missing:
                    raise
                try:
                    os.mkdir(part, 0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd, path.parts[-1]
    except Exception:
        os.close(cur_fd)
        raise

pre_promote = json.loads(pathlib.Path(pre_promote_path).read_text(encoding='utf-8'))
draft_asset_ids = {}
for item in pre_promote.get('assets', []):
    if isinstance(item, dict) and isinstance(item.get('name'), str):
        aid = item.get('id')
        if isinstance(aid, int) and not isinstance(aid, bool) and aid > 0:
            if item['name'] in draft_asset_ids:
                raise SystemExit(f"duplicate draft asset name: {item['name']}")
            draft_asset_ids[item['name']] = aid

vdir = pathlib.Path(verified_dir)
assets = {}
for name in sorted(asset_names):
    if name not in draft_asset_ids:
        raise SystemExit(f'missing valid positive integer draft asset id for {name}')
    data = (vdir / name).read_bytes()
    assets[name] = {
        'id': draft_asset_ids[name],
        'size': len(data),
        'sha256': hashlib.sha256(data).hexdigest(),
    }

notes_bytes = (vdir / f'release-notes-{tag}.md').read_bytes()
record = {
    'schema_version': 1,
    'repository': repo,
    'tag': tag,
    'tag_object': tag_object,
    'commit': commit,
    'release_id': release_id,
    'declaration_path': 'config/release/release-assets.json',
    'declaration_commit': commit,
    'declaration_sha256': decl_sha256,
    'notes_sha256': hashlib.sha256(notes_bytes).hexdigest(),
    'intent': {
        'prerelease': intent_pre == 'true',
        'latest': intent_lat == 'true',
    },
    'signatures': [
        {'manifest': 'SHA256SUMS', 'scheme': 'minisign', 'asset': 'SHA256SUMS.minisig', 'verified': True},
        {'manifest': 'SHA256SUMS', 'scheme': 'openpgp', 'asset': 'SHA256SUMS.asc', 'verified': True},
        {'manifest': 'SHA512SUMS', 'scheme': 'minisign', 'asset': 'SHA512SUMS.minisig', 'verified': True},
        {'manifest': 'SHA512SUMS', 'scheme': 'openpgp', 'asset': 'SHA512SUMS.asc', 'verified': True},
    ],
    'assets': assets,
}
payload = (json.dumps(record, indent=2, sort_keys=True) + '\n').encode('utf-8')

target = pathlib.Path(record_path)
resumed = False
if resume_flag == '1':
    try:
        parent_fd, leaf = open_parent_dir_fd(target, create_missing=False)
    except FileNotFoundError:
        parent_fd, leaf = -1, ''
    if parent_fd != -1:
        try:
            rfd = os.open(leaf, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0), dir_fd=parent_fd)
            with os.fdopen(rfd, 'rb') as rfh:
                existing_bytes = rfh.read()
            existing = json.loads(existing_bytes.decode('utf-8'))
            if not isinstance(existing, dict):
                raise SystemExit('existing pre-publication record is not a JSON object')
            for key in ('schema_version', 'repository', 'tag', 'tag_object', 'commit', 'release_id', 'declaration_sha256', 'notes_sha256', 'intent'):
                if existing.get(key) != record[key]:
                    raise SystemExit(f'existing pre-publication record {key} mismatch on --resume')
            ex_assets = existing.get('assets')
            if not isinstance(ex_assets, dict) or sorted(ex_assets.keys()) != sorted(assets.keys()):
                raise SystemExit('existing pre-publication record asset set mismatch on --resume')
            for name, exp_meta in assets.items():
                ex_meta = ex_assets[name]
                if not isinstance(ex_meta, dict):
                    raise SystemExit(f'invalid asset entry {name} in existing pre-publication record')
                ex_aid = ex_meta.get('id')
                if not isinstance(ex_aid, int) or isinstance(ex_aid, bool) or ex_aid != exp_meta['id']:
                    raise SystemExit(f'existing pre-publication record asset {name} id mismatch on --resume')
                if ex_meta.get('size') != exp_meta['size'] or ex_meta.get('sha256') != exp_meta['sha256']:
                    raise SystemExit(f'existing pre-publication record asset {name} digest/size mismatch on --resume')
            payload = existing_bytes
            resumed = True
        except FileNotFoundError:
            pass
        finally:
            os.close(parent_fd)

# Write and fsync lock marker beside $src.anchor via pinned dir_fd BEFORE creating
# the pre-publication record (so a lock failure can never leave an unlocked record).
lock_target = pathlib.Path(lock_path)
lock_parent_fd, lock_leaf = open_parent_dir_fd(lock_target, create_missing=False)
try:
    write_lock = True
    if resumed:
        try:
            st = os.lstat(lock_leaf, dir_fd=lock_parent_fd)
            if stat.S_ISLNK(st.st_mode):
                raise SystemExit(f'refusing symlink lock marker: {lock_path}')
            write_lock = False
        except FileNotFoundError:
            write_lock = True
    if write_lock:
        lock_payload = (json.dumps({'tag': tag, 'release_id': release_id, 'record': record_path}, sort_keys=True) + '\n').encode('utf-8')
        lflags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
        lfd = os.open(lock_leaf, lflags, 0o600, dir_fd=lock_parent_fd)
        try:
            with os.fdopen(lfd, 'wb') as lfh:
                lfh.write(lock_payload)
                lfh.flush()
                os.fsync(lfh.fileno())
        except Exception:
            try:
                os.unlink(lock_leaf, dir_fd=lock_parent_fd)
            except OSError:
                pass
            raise
        os.fsync(lock_parent_fd)
finally:
    os.close(lock_parent_fd)

if not resumed:
    parent_fd, leaf = open_parent_dir_fd(target, create_missing=True)
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
        fd = os.open(leaf, flags, 0o600, dir_fd=parent_fd)
        try:
            with os.fdopen(fd, 'wb') as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
        except Exception:
            try:
                os.unlink(leaf, dir_fd=parent_fd)
            except OSError:
                pass
            raise
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)

pfd = os.open(private_record_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600)
with os.fdopen(pfd, 'wb') as pfh:
    pfh.write(payload)
PY

if [[ "$stage_only" -eq 1 ]]; then
    echo "[ok] pre-publication verification record written to $record_path (stage-only)"
    echo "STATUS=STAGED_UNPUBLISHED"
    exit 3
fi

# 7. Re-verify published tag immediately before promote (PDR-0010 A4).
GONIMBUS_RELEASE_TAG="$tag" GONIMBUS_EXPECTED_TAG_OBJECT="$anchor_object" GONIMBUS_EXPECTED_COMMIT="$anchor_commit" \
    "$root/scripts/release-verify-published-tag.sh" > /dev/null ||
    fail_with 3 STAGED_UNPUBLISHED 'published tag changed immediately before promote; release left as draft'

# 8. Promote via bound numeric release_id with explicit prerelease & make_latest intent.
make_latest_str="$intent_latest"
promote_rc=0
release_gh api -X PATCH "repos/$repo/releases/$release_id" \
    -F draft=false \
    -F "prerelease=$intent_prerelease" \
    -f "make_latest=$make_latest_str" > /dev/null || promote_rc=$?

if [[ "$promote_rc" -ne 0 ]]; then
    # Re-read release state to classify accurately (PDR-0010 A6).
    if reread="$(release_gh api "repos/$repo/releases/$release_id" 2> /dev/null)"; then
        printf '%s\n' "$reread" > "$pinned/reread.json"
        reread_state="$(python3 -I - "$release_id" "$pinned/reread.json" << 'PY' 2> /dev/null || echo invalid
import json, pathlib, sys
rid = int(sys.argv[1])
data = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8'))
if not isinstance(data, dict) or data.get('id') != rid or not isinstance(data.get('draft'), bool):
    raise SystemExit(1)
print('draft' if data['draft'] else 'published')
PY
)"
        case "$reread_state" in
            draft)
                fail_with 4 PUBLICATION_FAILED "promote API call failed; release $tag confirmed still draft"
                ;;
            published)
                # Release transitioned to published despite error response — run post-publish verification.
                ;;
            *)
                fail_with 6 PUBLICATION_STATE_UNKNOWN "promote API call failed and release state response was invalid"
                ;;
        esac
    else
        fail_with 6 PUBLICATION_STATE_UNKNOWN "promote API call failed and release state could not be re-read"
    fi
fi

# 9. Post-publication verification: re-fetch by ID and tag, reconcile metadata, body, and assets
#    against private pre-pub snapshot ($pinned/prepublish.json), verify latest intent, and verify forge attestation.
release_by_id="$(release_gh api "repos/$repo/releases/$release_id")" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not re-read published release $release_id by id"
printf '%s\n' "$release_by_id" > "$pinned/post_id.json"

release_meta="$(release_gh api "repos/$repo/releases/tags/$tag")" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not read published release metadata for $tag"
printf '%s\n' "$release_meta" > "$pinned/post_tag.json"

jq -e --argjson pre "$intent_prerelease" \
    '.draft == false and .immutable == true and .prerelease == $pre' "$pinned/post_tag.json" > /dev/null ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "published release $tag failed immutability or prerelease check"

python3 -I - "$pinned/post_id.json" "$pinned/post_tag.json" "$pinned/prepublish.json" "$pinned/notes.md" "$release_id" "$tag" "$anchor_commit" "$intent_prerelease" << 'PY' || fail_with 5 PUBLISHED_VERIFICATION_FAILED "published release $tag metadata, body, or assets failed reconciliation against retained pre-publication record"
import hashlib, json, pathlib, sys

post_id_path, post_tag_path, rec_path, notes_path, rid_str, tag, commit, pre_str = sys.argv[1:]
rid = int(rid_str)
pre_expected = pre_str == 'true'

rec = json.loads(pathlib.Path(rec_path).read_text(encoding='utf-8'))
expected_assets = rec.get('assets', {})
expected_notes_bytes = pathlib.Path(notes_path).read_bytes()
if hashlib.sha256(expected_notes_bytes).hexdigest() != rec.get('notes_sha256'):
    raise SystemExit('notes_sha256 mismatch between anchored notes and retained record')

for label, p in (('by_id', post_id_path), ('by_tag', post_tag_path)):
    rel = json.loads(pathlib.Path(p).read_text(encoding='utf-8'))
    if rel.get('id') != rid:
        raise SystemExit(f'{label}: release id mismatch')
    if rel.get('tag_name') != tag:
        raise SystemExit(f'{label}: tag_name mismatch')
    if rel.get('draft') is not False:
        raise SystemExit(f'{label}: release is still draft')
    if rel.get('immutable') is not True:
        raise SystemExit(f'{label}: release is not immutable')
    if rel.get('prerelease') is not pre_expected:
        raise SystemExit(f'{label}: prerelease mismatch')
    if rel.get('target_commitish') not in (commit, tag):
        raise SystemExit(f'{label}: target_commitish mismatch')
    body = rel.get('body')
    if not isinstance(body, str) or body.encode('utf-8') != expected_notes_bytes:
        raise SystemExit(f'{label}: published release body differs from anchored release notes')
    remote_assets = rel.get('assets')
    if not isinstance(remote_assets, list):
        raise SystemExit(f'{label}: missing assets list')
    by_name = {}
    for a in remote_assets:
        if not isinstance(a, dict) or not isinstance(a.get('name'), str):
            raise SystemExit(f'{label}: malformed asset entry')
        name = a['name']
        if name in by_name:
            raise SystemExit(f'{label}: duplicate asset {name}')
        by_name[name] = a
    if sorted(by_name.keys()) != sorted(expected_assets.keys()):
        raise SystemExit(f'{label}: asset set mismatch')
    for name, exp in expected_assets.items():
        ra = by_name[name]
        exp_aid = exp.get('id')
        if not isinstance(exp_aid, int) or isinstance(exp_aid, bool) or exp_aid <= 0:
            raise SystemExit(f'{label}: missing valid recorded asset id for {name}')
        if ra.get('id') != exp_aid:
            raise SystemExit(f'{label}: asset id mismatch for {name}')
        if ra.get('size') != exp['size']:
            raise SystemExit(f'{label}: size mismatch for {name}')
        if ra.get('digest') != f"sha256:{exp['sha256']}":
            raise SystemExit(f'{label}: digest mismatch for {name}')
PY

if [[ "$intent_latest" == true ]]; then
    latest_meta="$(release_gh api "repos/$repo/releases/latest")" ||
        fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not read repos/$repo/releases/latest"
    [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]] ||
        fail_with 5 PUBLISHED_VERIFICATION_FAILED "latest release is not $tag after promotion"
else
    latest_rc=0
    release_gh api -i "repos/$repo/releases/latest" > "$pinned/latest.out" 2> "$pinned/latest.err" || latest_rc=$?
    python3 -I - "$latest_rc" "$pinned/latest.out" "$pinned/latest.err" "$tag" << 'PY' || fail_with 5 PUBLISHED_VERIFICATION_FAILED "latest release verification failed for latest=false intent"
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
    raise SystemExit(f'release {tag} was unexpectedly marked latest despite latest=false intent')
PY
fi

release_gh release verify "$tag" --repo "github.com/$repo" --format json > "$pinned/attestation.json" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "release attestation verification command failed for $tag"
python3 -I - "$pinned/attestation.json" "$pinned/prepublish.json" "$repo" "$tag" "$anchor_object" << 'PY' || fail_with 5 PUBLISHED_VERIFICATION_FAILED "release attestation verification failed for $tag"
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

echo "[ok] $tag published from ${#expected[@]} byte-verified asset(s) (record: $record_path)"
echo "STATUS=COMPLETE"

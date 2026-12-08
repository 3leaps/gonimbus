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

for want in ${expected[@]+"${expected[@]}"}; do
    [[ -f "$src/$want" && ! -L "$src/$want" && -s "$src/$want" ]] || die "missing local release file: $want"
done

# The notes asset must match docs/releases/<tag>.md at the anchored tag commit.
tagged_notes="$(git -C "$root" rev-parse --verify --quiet "$anchor_commit:docs/releases/$tag.md")" ||
    die "docs/releases/$tag.md is absent at the tagged commit"
[[ "$(git -C "$root" hash-object -- "$src/release-notes-$tag.md")" == "$tagged_notes" ]] ||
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

gpg_home="$(mktemp -d)"
fresh="$(mktemp -d)"
pinned="$(mktemp -d)"
trap 'gpgconf --homedir "$gpg_home" --kill all > /dev/null 2>&1 || true; rm -rf "$gpg_home" "$fresh" "$pinned"' EXIT
chmod 700 "$gpg_home"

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
    diff <(awk '{sub(/^\*/, "", $2); print $2}' "$src/SHA${bits}SUMS" | LC_ALL=C sort) \
        <(printf '%s\n' ${packages[@]+"${packages[@]}"} | LC_ALL=C sort) > /dev/null ||
        die "SHA${bits}SUMS does not list exactly the expected packages"
    if command -v "sha${bits}sum" > /dev/null 2>&1; then
        (cd "$src" && "sha${bits}sum" -c "SHA${bits}SUMS" > /dev/null)
    else
        (cd "$src" && shasum -a "$bits" -c "SHA${bits}SUMS" > /dev/null)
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

cmp -s "$pinned/minisign.pub" "$src/${binary}-minisign.pub" ||
    die 'staged minisign key is not the key committed in the tagged commit (not byte-identical to the tagged commit)'
cmp -s "$pinned/anchors" "$src/expected-fingerprints.txt" ||
    die 'staged expected-fingerprints.txt is not byte-identical to keys/expected-fingerprints.txt at the tagged commit'
cmp -s "$pinned/anchors.ndjson" "$src/expected-fingerprints.ndjson" ||
    die 'staged expected-fingerprints.ndjson is not byte-identical to keys/expected-fingerprints.ndjson at the tagged commit'

gpg --homedir "$gpg_home" --batch --quiet --import "$pinned/pgp.asc" 2> /dev/null || die 'committed PGP key failed to import'
listing="$(gpg --homedir "$gpg_home" --batch --with-colons --with-subkey-fingerprint --list-keys)"
[[ "$(awk -F: '$1=="pub" {n++} END {print n+0}' <<< "$listing")" == 1 ]] || die 'committed PGP key must hold exactly one primary'
[[ "$(awk -F: '$1=="fpr" {print $10; exit}' <<< "$listing")" == "$pin_gpg" ]] || die 'committed PGP key is not the anchored primary'
pin_subkey="$(awk -F: '$1=="sub" {s=1; cap=$12; next} s && $1=="fpr" {if (cap ~ /s/) print $10; s=0}' <<< "$listing")"
[[ "$pin_subkey" =~ ^[0-9A-F]{40}$ ]] || die 'committed PGP key must hold exactly one signing subkey'

staged_home="$(mktemp -d)"
chmod 700 "$staged_home"
staged_key="$src/${binary}-release-signing-key.asc"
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
cmp -s "$pinned/pgp.asc" "$src/${binary}-release-signing-key.asc" ||
    die 'staged PGP key asset is not byte-identical to docs/security/release-signing-keys.asc at the tagged commit'

for manifest in SHA256SUMS SHA512SUMS; do
    minisign -Vq -p "$pinned/minisign.pub" -m "$src/$manifest" -x "$src/$manifest.minisig" ||
        die "minisign verification failed for $manifest"
    gpg --homedir "$gpg_home" --batch --status-fd 1 --verify "$src/$manifest.asc" "$src/$manifest" 2> /dev/null |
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
    cmp -s "$fresh/$want" "$src/$want" || die "draft asset differs from the verified local file: $want"
done

# 6. Write (or --resume and verify) retained pre-publication verification record (noclobber, O_NOFOLLOW, mode 0600, fsync).
[[ -n "$record_path" ]] || record_path="$src.prepublish.json"
[[ "$record_path" == /* ]] || record_path="$caller_pwd/$record_path"
python3 -I - "$record_path" "$resume" "$pinned/pre_promote.json" "$tag" "$anchor_object" "$anchor_commit" "$repo" "$release_id" \
    "$decl_sha256" "$intent_prerelease" "$intent_latest" "$src" ${expected[@]+"${expected[@]}"} << 'PY' || die "could not write or verify pre-publication record $record_path"
import hashlib, json, os, pathlib, sys

(
    record_path,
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
    src_dir,
    *asset_names,
) = sys.argv[1:]

release_id = int(release_id_str)
if release_id <= 0:
    raise SystemExit('invalid release_id')

def reject_symlink_ancestors(path: pathlib.Path) -> None:
    if not path.is_absolute() or '..' in path.parts:
        raise SystemExit(f'unsafe path: {path}')
    cur = pathlib.Path(path.anchor)
    for part in path.parts[1:]:
        cur = cur / part
        if cur.is_symlink():
            raise SystemExit(f'refusing symlink component in path: {cur}')

target = pathlib.Path(record_path)
reject_symlink_ancestors(target)

pre_promote = json.loads(pathlib.Path(pre_promote_path).read_text(encoding='utf-8'))
draft_asset_ids = {}
for item in pre_promote.get('assets', []):
    if isinstance(item, dict) and isinstance(item.get('name'), str):
        aid = item.get('id')
        if isinstance(aid, int) and not isinstance(aid, bool) and aid > 0:
            draft_asset_ids[item['name']] = aid

src = pathlib.Path(src_dir)
assets = {}
for name in sorted(asset_names):
    data = (src / name).read_bytes()
    meta = {
        'size': len(data),
        'sha256': hashlib.sha256(data).hexdigest(),
    }
    if name in draft_asset_ids:
        meta['id'] = draft_asset_ids[name]
    assets[name] = meta

notes_bytes = (src / f'release-notes-{tag}.md').read_bytes()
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

if resume_flag == '1' and target.exists():
    rflags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
    rfd = os.open(str(target), rflags)
    with os.fdopen(rfd, 'rb') as rfh:
        existing = json.loads(rfh.read().decode('utf-8'))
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
        if ex_meta.get('size') != exp_meta['size'] or ex_meta.get('sha256') != exp_meta['sha256']:
            raise SystemExit(f'existing pre-publication record asset {name} digest/size mismatch on --resume')
        if 'id' in ex_meta and 'id' in exp_meta and ex_meta['id'] != exp_meta['id']:
            raise SystemExit(f'existing pre-publication record asset {name} id mismatch on --resume')
    raise SystemExit(0)

parent = target.parent
parent.mkdir(parents=True, exist_ok=True)
reject_symlink_ancestors(target)

payload = (json.dumps(record, indent=2, sort_keys=True) + '\n').encode('utf-8')
flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
fd = os.open(str(target), flags, 0o600)
try:
    with os.fdopen(fd, 'wb') as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
except Exception:
    target.unlink(missing_ok=True)
    raise
dir_fd = os.open(str(parent), os.O_RDONLY)
try:
    os.fsync(dir_fd)
finally:
    os.close(dir_fd)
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
        if [[ "$(jq -r '.draft' <<< "$reread")" == true ]]; then
            fail_with 4 PUBLICATION_FAILED "promote API call failed; release $tag confirmed still draft"
        fi
        # Release transitioned to published despite error response — run post-publish verification.
    else
        fail_with 6 PUBLICATION_STATE_UNKNOWN "promote API call failed and release state could not be re-read"
    fi
fi

# 9. Post-publication verification: re-fetch by ID and tag, reconcile assets against retained record,
#    verify latest intent, and verify forge release attestation.
release_by_id="$(release_gh api "repos/$repo/releases/$release_id")" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not re-read published release $release_id by id"
printf '%s\n' "$release_by_id" > "$pinned/post_id.json"

release_meta="$(release_gh api "repos/$repo/releases/tags/$tag")" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not read published release metadata for $tag"
printf '%s\n' "$release_meta" > "$pinned/post_tag.json"

jq -e --argjson pre "$intent_prerelease" \
    '.draft == false and .immutable == true and .prerelease == $pre' "$pinned/post_tag.json" > /dev/null ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "published release $tag failed immutability or prerelease check"

python3 -I - "$pinned/post_id.json" "$pinned/post_tag.json" "$record_path" "$release_id" "$tag" "$anchor_commit" "$intent_prerelease" << 'PY' || fail_with 5 PUBLISHED_VERIFICATION_FAILED "published release $tag metadata or assets failed reconciliation against retained pre-publication record"
import json, os, pathlib, sys

post_id_path, post_tag_path, rec_path, rid_str, tag, commit, pre_str = sys.argv[1:]
rid = int(rid_str)
pre_expected = pre_str == 'true'

rfd = os.open(rec_path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
with os.fdopen(rfd, 'rb') as rfh:
    rec = json.loads(rfh.read().decode('utf-8'))
expected_assets = rec.get('assets', {})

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
        if ra.get('size') != exp['size']:
            raise SystemExit(f'{label}: size mismatch for {name}')
        if ra.get('digest') != f"sha256:{exp['sha256']}":
            raise SystemExit(f'{label}: digest mismatch for {name}')
        if 'id' in exp and ra.get('id') != exp['id']:
            raise SystemExit(f'{label}: asset id mismatch for {name}')
PY

if [[ "$intent_latest" == true ]]; then
    latest_meta="$(release_gh api "repos/$repo/releases/latest")" ||
        fail_with 5 PUBLISHED_VERIFICATION_FAILED "could not read repos/$repo/releases/latest"
    [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]] ||
        fail_with 5 PUBLISHED_VERIFICATION_FAILED "latest release is not $tag after promotion"
else
    if latest_meta="$(release_gh api "repos/$repo/releases/latest" 2> /dev/null)"; then
        if [[ "$(jq -r '.tag_name // ""' <<< "$latest_meta")" == "$tag" ]]; then
            fail_with 5 PUBLISHED_VERIFICATION_FAILED "release $tag was unexpectedly marked latest despite latest=false intent"
        fi
    fi
fi

release_gh release verify "$tag" --repo "github.com/$repo" --format json > "$pinned/attestation.json" ||
    fail_with 5 PUBLISHED_VERIFICATION_FAILED "release attestation verification command failed for $tag"
python3 -I - "$pinned/attestation.json" "$record_path" "$repo" "$tag" "$anchor_object" << 'PY' || fail_with 5 PUBLISHED_VERIFICATION_FAILED "release attestation verification failed for $tag"
import json, os, pathlib, sys

att_path, rec_path, repo, tag, tag_object = sys.argv[1:]
att_raw = json.loads(pathlib.Path(att_path).read_text(encoding='utf-8'))
rfd = os.open(rec_path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
with os.fdopen(rfd, 'rb') as rfh:
    rec = json.loads(rfh.read().decode('utf-8'))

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

echo "[ok] $tag published from ${#expected[@]} byte-verified asset(s) (record: $record_path)"
echo "STATUS=COMPLETE"

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Tests for scripts/release-stage-published.sh with throwaway keys and stub gh.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
# shellcheck source=scripts/testdata/sha-helpers.sh
source "$root/scripts/testdata/sha-helpers.sh"
bin="${GONIMBUS_DECERNOR_BIN:-$(command -v decernor || true)}"
[[ -n "$bin" && -x "$bin" && "$bin" == /* && ! -L "$bin" ]] || {
    echo 'error: GONIMBUS_DECERNOR_BIN required' >&2
    exit 1
}
export GONIMBUS_DECERNOR_BIN="$bin"
scratch="$(cd "$(mktemp -d)" && pwd -P)"
cleanup() {
    gpgconf --homedir "$scratch/gpg" --kill all > /dev/null 2>&1 || true
    rm -rf "$scratch"
}
trap cleanup EXIT

repo="$scratch/repo"
mkdir -p "$repo/scripts" "$repo/keys" "$repo/docs/security" "$repo/docs/releases" "$repo/config/release" "$scratch/bin" "$scratch/gpg"
chmod 700 "$scratch/gpg"
cp "$root/scripts/release-stage-published.sh" "$root/scripts/release-gh.sh" \
    "$root/scripts/release-decernor.sh" "$root/scripts/verify-checksums.sh" \
    "$root/scripts/release-verify-signatures.sh" "$root/scripts/release-assets.py" "$repo/scripts/"
cp "$root/config/release/release-assets.json" "$repo/config/release/"
chmod +x "$repo/scripts/release-stage-published.sh"

home="$scratch/gpg"
gpg --homedir "$home" --batch --quiet --pinentry-mode loopback --passphrase '' \
    --quick-generate-key 'Synthetic signing <signing@example.invalid>' ed25519 cert,sign 1d > /dev/null 2>&1
primary="$(gpg --homedir "$home" --batch --with-colons --fingerprint --list-keys | awk -F: '$1=="fpr" {print $10;exit}')"
gpg --homedir "$home" --batch --quiet --pinentry-mode loopback --passphrase '' --quick-add-key "$primary" ed25519 sign 1d > /dev/null 2>&1
subkey="$(gpg --homedir "$home" --batch --with-colons --with-subkey-fingerprint --list-keys | awk -F: '$1=="sub" {s=1;next} s && $1=="fpr" {print $10;exit}')"
gpg --homedir "$home" --batch --armor --export "$primary" > "$repo/docs/security/release-signing-keys.asc"
minisign -G -W -p "$scratch/minisign.pub" -s "$scratch/minisign.key" > /dev/null
cp "$scratch/minisign.pub" "$repo/docs/security/gonimbus-minisign.pub"
"$bin" fingerprint "$repo/docs/security/release-signing-keys.asc" --class public --kind gpg \
    --format ndjson --path-mode none --gpg-role primary > "$scratch/gpg.ndjson"
"$bin" fingerprint "$repo/docs/security/gonimbus-minisign.pub" --class public --kind minisign \
    --format ndjson --path-mode none > "$scratch/minisign.ndjson"
python3 - "$scratch" "$repo/keys" << 'PY'
import json, pathlib, sys
base, keys = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
g = [json.loads(line) for line in (base / 'gpg.ndjson').read_text().splitlines() if line]
m = [json.loads(line) for line in (base / 'minisign.ndjson').read_text().splitlines() if line and json.loads(line).get('fingerprint_scheme') == 'minisign-public-blob-sha256-v1']
(keys / 'expected-fingerprints.ndjson').write_text(''.join(json.dumps(r, separators=(',', ':')) + '\n' for r in (g[0], m[0])))
(keys / 'expected-fingerprints.txt').write_text('gpg ' + g[0]['fingerprint'] + '\nminisign ' + m[0]['fingerprint'] + '\n')
PY
printf '# notes v1.2.3\n' > "$repo/docs/releases/v1.2.3.md"

git -C "$repo" init -q -b main
git -C "$repo" config commit.gpgsign false
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid add .
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture
commit="$(git -C "$repo" rev-parse HEAD)"
git -C "$repo" tag v1.2.3 "$commit"
object="$(printf '%040d' 7)"

cat > "$repo/scripts/release-verify-published-tag.sh" << SH
#!/usr/bin/env bash
[[ "\${FIXTURE_TAG_FAIL:-0}" == 0 ]] || exit 1
if [[ -n "\${GONIMBUS_ANCHOR_OUT:-}" ]]; then
    printf 'tag=v1.2.3\nobject=%s\ncommit=%s\n' "$object" "$commit" > "\$GONIMBUS_ANCHOR_OUT"
fi
SH
chmod +x "$repo/scripts/release-verify-published-tag.sh"

remote="$scratch/remote"
stage_remote() {
    rm -rf "$remote"
    mkdir -p "$remote"
    for f in darwin-arm64 linux-amd64 linux-arm64 windows-amd64.exe windows-arm64.exe; do
        printf 'pkg %s\n' "$f" > "$remote/gonimbus-$f"
    done
    (cd "$remote" && sha_sum 256 gonimbus-darwin-arm64 gonimbus-linux-amd64 gonimbus-linux-arm64 gonimbus-windows-amd64.exe gonimbus-windows-arm64.exe > SHA256SUMS && sha_sum 512 gonimbus-darwin-arm64 gonimbus-linux-amd64 gonimbus-linux-arm64 gonimbus-windows-amd64.exe gonimbus-windows-arm64.exe > SHA512SUMS)
    for m in SHA256SUMS SHA512SUMS; do
        minisign -S -s "$scratch/minisign.key" -m "$remote/$m" -x "$remote/$m.minisig" > /dev/null
        gpg --homedir "$home" --batch --pinentry-mode loopback --passphrase '' \
            --local-user "$subkey!" --armor --detach-sign --output "$remote/$m.asc" "$remote/$m" 2> /dev/null
    done
    cp "$repo/docs/security/gonimbus-minisign.pub" "$remote/gonimbus-minisign.pub"
    cp "$repo/docs/security/release-signing-keys.asc" "$remote/gonimbus-release-signing-key.asc"
    cp "$repo/keys/expected-fingerprints.txt" "$remote/expected-fingerprints.txt"
    cp "$repo/keys/expected-fingerprints.ndjson" "$remote/expected-fingerprints.ndjson"
    cp "$repo/docs/releases/v1.2.3.md" "$remote/release-notes-v1.2.3.md"
}

write_prepub_record() {
    local target="$1"
    python3 - "$target" "$remote" "$repo/config/release/release-assets.json" "$object" "$commit" "${FIXTURE_REC_RELEASE_ID:-42}" "${FIXTURE_REC_LATEST:-true}" << 'PY'
import hashlib, json, pathlib, sys
out, rem, decl, obj, commit, rid_str, lat_str = sys.argv[1:]
assets = {}
for idx, p in enumerate(sorted(pathlib.Path(rem).iterdir()), start=1001):
    if p.is_file():
        data = p.read_bytes()
        assets[p.name] = {'id': idx, 'size': len(data), 'sha256': hashlib.sha256(data).hexdigest()}
decl_sha = hashlib.sha256(pathlib.Path(decl).read_bytes()).hexdigest()
rec = {
    'schema_version': 1,
    'repository': '3leaps/gonimbus',
    'tag': 'v1.2.3',
    'tag_object': obj,
    'commit': commit,
    'release_id': int(rid_str),
    'declaration_path': 'config/release/release-assets.json',
    'declaration_commit': commit,
    'declaration_sha256': decl_sha,
    'notes_sha256': assets['release-notes-v1.2.3.md']['sha256'],
    'intent': {'prerelease': False, 'latest': lat_str == 'true'},
    'assets': assets,
}
pathlib.Path(out).write_text(json.dumps(rec, indent=2) + '\n', encoding='utf-8')
PY
}

cat > "$scratch/bin/gh" << 'SH'
#!/usr/bin/env bash
case "$1 $2" in
"api -i"*)
    if [[ "$3" == *releases/latest ]]; then
        if [[ -n "${FIXTURE_LATEST_HTTP_STATUS:-}" ]]; then
            printf 'HTTP/2.0 %s\r\nContent-Type: application/json\r\n\r\n%s\n' \
                "$FIXTURE_LATEST_HTTP_STATUS" "${FIXTURE_LATEST_HTTP_BODY:-{}}"
            [[ "${FIXTURE_LATEST_HTTP_STATUS}" == 200* ]] || exit 1
            exit 0
        fi
        if [[ -n "${FIXTURE_LATEST_ERR:-}" ]]; then
            echo "$FIXTURE_LATEST_ERR" >&2
            exit 1
        fi
        if [[ "${FIXTURE_LATEST_EMPTY:-0}" == 1 ]]; then
            printf 'HTTP/2.0 200 OK\r\nContent-Type: application/json\r\n\r\n{}\n'
            exit 0
        fi
        printf 'HTTP/2.0 200 OK\r\nContent-Type: application/json\r\n\r\n'
        jq -n --arg t "${FIXTURE_LATEST_TAG:-v1.2.3}" '{tag_name: $t}'
        exit 0
    fi
    exit 1
    ;;
"api repos/"*)
    if [[ "$2" == *releases/latest ]]; then
        if [[ -n "${FIXTURE_LATEST_ERR:-}" ]]; then
            echo "$FIXTURE_LATEST_ERR" >&2
            exit 1
        fi
        if [[ "${FIXTURE_LATEST_EMPTY:-0}" == 1 ]]; then
            echo '{}'
            exit 0
        fi
        jq -n --arg t "${FIXTURE_LATEST_TAG:-v1.2.3}" '{tag_name: $t}'
        exit 0
    fi
    python3 - "$FIXTURE_REMOTE" "${FIXTURE_DRAFT:-false}" "${FIXTURE_IMMUTABLE:-true}" "${FIXTURE_BAD_DIGEST:-0}" "${FIXTURE_BAD_ASSET_ID:-0}" "${FIXTURE_POST_BODY:-# notes v1.2.3}" << 'PY'
import hashlib, json, pathlib, sys
remote = pathlib.Path(sys.argv[1])
draft = sys.argv[2] == "true"
immutable = sys.argv[3] == "true"
bad_digest = sys.argv[4] == "1"
bad_asset_id = sys.argv[5] == "1"
body = sys.argv[6] + "\n"
assets = []
for idx, p in enumerate(sorted(remote.iterdir()), start=1001):
    if p.is_file():
        digest = "sha256:" + ("0" * 64 if bad_digest and p.name == "SHA256SUMS" else hashlib.sha256(p.read_bytes()).hexdigest())
        aid = 999999 if (bad_asset_id and p.name == "SHA256SUMS") else idx
        assets.append({"id": aid, "name": p.name, "size": p.stat().st_size, "digest": digest})
print(json.dumps({"id": 42, "tag_name": "v1.2.3", "draft": draft, "immutable": immutable, "prerelease": False, "body": body, "assets": assets}))
PY
    ;;
"release download")
    dir=""
    while [[ $# -gt 0 ]]; do
        [[ "$1" == --dir ]] && dir="$2"
        shift
    done
    cp "$FIXTURE_REMOTE"/* "$dir/"
    ;;
"release verify")
    [[ "${FIXTURE_ATT_FAIL:-0}" == 0 ]] || exit 1
    python3 - "$FIXTURE_REMOTE" "$FIXTURE_OBJECT" "${FIXTURE_ATT_BAD_ASSET:-0}" "${FIXTURE_ATT_DBID:-42}" "${FIXTURE_ATT_DBID_INT:-0}" << 'PY'
import hashlib, json, pathlib, sys
remote = pathlib.Path(sys.argv[1])
obj = sys.argv[2]
bad = sys.argv[3] == "1"
dbid = int(sys.argv[4]) if sys.argv[5] == "1" else sys.argv[4]
subjects = [{"uri": "pkg:github/3leaps/gonimbus@v1.2.3", "digest": {"sha1": obj}}]
for p in sorted(remote.iterdir()):
    if p.is_file():
        h = "0" * 64 if (bad and p.name == "SHA256SUMS") else hashlib.sha256(p.read_bytes()).hexdigest()
        subjects.append({"name": p.name, "digest": {"sha256": h}})
print(json.dumps([{
    "verificationResult": {
        "statement": {
            "predicateType": "https://in-toto.io/attestation/release/v0.2",
            "predicate": {
                "repository": "3leaps/gonimbus",
                "tag": "v1.2.3",
                "databaseId": dbid,
                "purl": "pkg:github/3leaps/gonimbus@v1.2.3",
            },
            "subject": subjects,
        }
    }
}]))
PY
    ;;
"release verify-asset")
    [[ "${FIXTURE_ATT_ASSET_FAIL:-0}" == 0 ]] || exit 1
    echo '[{"verified":true}]'
    ;;
*) exit 1 ;;
esac
SH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" FIXTURE_REMOTE="$remote" FIXTURE_OBJECT="$object"
record="$scratch/release.prepublish.json"
export GONIMBUS_PREPUBLISH_RECORD="$record"

stage_remote
write_prepub_record "$record"
(cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub") > /dev/null
[[ -f "$scratch/pub/SHA256SUMS" && -f "$scratch/pub/expected-fingerprints.txt" && -f "$scratch/pub/expected-fingerprints.ndjson" ]]
[[ -f "$scratch/pub.anchor" ]]

# Fail closed on draft release
if (cd "$repo" && FIXTURE_DRAFT=true GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-draft") > /dev/null 2>&1; then
    echo 'error: accepted draft release' >&2
    exit 1
fi
[[ ! -e "$scratch/pub-draft" && ! -e "$scratch/pub-draft.anchor" ]]

# Fail closed on non-immutable release
if (cd "$repo" && FIXTURE_IMMUTABLE=false GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-mut") > /dev/null 2>&1; then
    echo 'error: accepted mutable release' >&2
    exit 1
fi
[[ ! -e "$scratch/pub-mut" && ! -e "$scratch/pub-mut.anchor" ]]

# Fail closed on digest mismatch
if (cd "$repo" && FIXTURE_BAD_DIGEST=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-baddig") > /dev/null 2>&1; then
    echo 'error: accepted digest mismatch' >&2
    exit 1
fi
[[ ! -e "$scratch/pub-baddig" && ! -e "$scratch/pub-baddig.anchor" ]]

# Fail closed on non-byte-identical gonimbus-release-signing-key.asc (after download)
# and ensure neither $dest nor $dest.anchor remains on disk
stage_remote
printf '\n' >> "$remote/gonimbus-release-signing-key.asc"
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-badpgp") > /dev/null 2>&1; then
    echo 'error: accepted non-byte-identical gonimbus-release-signing-key.asc' >&2
    exit 1
fi
[[ ! -e "$scratch/pub-badpgp" && ! -e "$scratch/pub-badpgp.anchor" ]]

# Fail closed on missing expected-fingerprints.ndjson
stage_remote
rm "$remote/expected-fingerprints.ndjson"
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-missing") > /dev/null 2>&1; then
    echo 'error: accepted missing expected-fingerprints.ndjson' >&2
    exit 1
fi
[[ ! -e "$scratch/pub-missing" && ! -e "$scratch/pub-missing.anchor" ]]

# Fail closed on symlink destination with trailing slash, symlink ancestor (without deleting sentinel), and existing regular directory
stage_remote
write_prepub_record "$record"
mkdir -p "$scratch/real-target/child"
printf 'keep\n' > "$scratch/real-target/sentinel"
printf 'keep-child\n' > "$scratch/real-target/child/sentinel"
ln -s "$scratch/real-target" "$scratch/sym-dest"
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/sym-dest/") > /dev/null 2>&1; then
    echo 'error: accepted symlink destination with trailing slash' >&2
    exit 1
fi
[[ -f "$scratch/real-target/sentinel" && ! -e "$scratch/sym-dest.anchor" ]]
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/sym-dest/child") > /dev/null 2>&1; then
    echo 'error: accepted symlink ancestor in destination' >&2
    exit 1
fi
[[ -f "$scratch/real-target/child/sentinel" ]]

mkdir -p "$scratch/existing-dest"
printf 'preserve\n' > "$scratch/existing-dest/sentinel"
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/existing-dest") > /dev/null 2>&1; then
    echo 'error: accepted existing regular directory as destination' >&2
    exit 1
fi
[[ -f "$scratch/existing-dest/sentinel" && ! -d "$scratch/existing-dest/staged" && ! -e "$scratch/existing-dest.anchor" ]]

# Fail closed on release_id mismatch and per-asset id mismatch
stage_remote
FIXTURE_REC_RELEASE_ID=99 write_prepub_record "$record"
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-rid") > /dev/null 2>&1; then
    echo 'error: accepted mismatched release_id' >&2
    exit 1
fi
stage_remote
write_prepub_record "$record"
if (cd "$repo" && FIXTURE_BAD_ASSET_ID=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-aid") > /dev/null 2>&1; then
    echo 'error: accepted mismatched asset id' >&2
    exit 1
fi

# Fail closed when latest=false and releases/latest returns $tag, empty JSON, or non-404 HTTP error (even with 404/Not Found substrings); pass on literal HTTP 404
stage_remote
FIXTURE_REC_LATEST=false write_prepub_record "$record"
if (cd "$repo" && FIXTURE_LATEST_TAG=v1.2.3 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-lat") > /dev/null 2>&1; then
    echo 'error: accepted latest=false when releases/latest returned tag' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_LATEST_EMPTY=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-empty-lat") > /dev/null 2>&1; then
    echo 'error: accepted latest=false when releases/latest returned empty JSON' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_LATEST_HTTP_STATUS='500 Internal Server Error' FIXTURE_LATEST_HTTP_BODY='{"message":"request_id=404abc"}' GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-err500-lat") > /dev/null 2>&1; then
    echo 'error: accepted latest=false when releases/latest failed with HTTP 500 containing 404 substring' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_LATEST_HTTP_STATUS='502 Bad Gateway' FIXTURE_LATEST_HTTP_BODY='{"message":"upstream Not Found"}' GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-err502-lat") > /dev/null 2>&1; then
    echo 'error: accepted latest=false when releases/latest failed with HTTP 502 containing Not Found substring' >&2
    exit 1
fi
(cd "$repo" && FIXTURE_LATEST_HTTP_STATUS='404 Not Found' FIXTURE_LATEST_HTTP_BODY='{"message":"Not Found","status":"404"}' GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-404-lat") > /dev/null
[[ -f "$scratch/pub-404-lat/SHA256SUMS" && -f "$scratch/pub-404-lat.anchor" ]]

# Fail closed on published release body mismatch or attestation databaseId mismatch
stage_remote
write_prepub_record "$record"
if (cd "$repo" && FIXTURE_POST_BODY='# tampered' GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-body") > /dev/null 2>&1; then
    echo 'error: accepted tampered published release body' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_ATT_DBID=999 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-dbid") > /dev/null 2>&1; then
    echo 'error: accepted mismatched attestation databaseId' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_ATT_DBID=042 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-bad-dbid-pad") > /dev/null 2>&1; then
    echo 'error: accepted non-canonical string attestation databaseId' >&2
    exit 1
fi
(cd "$repo" && FIXTURE_ATT_DBID_INT=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-int-dbid") > /dev/null
[[ -f "$scratch/pub-int-dbid/SHA256SUMS" ]]

# PDR-0010 A5: fail closed on missing/invalid release or asset attestation.
stage_remote
write_prepub_record "$record"
if (cd "$repo" && FIXTURE_ATT_FAIL=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-att") > /dev/null 2>&1; then
    echo 'error: accepted failed gh release verify' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_ATT_BAD_ASSET=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-att2") > /dev/null 2>&1; then
    echo 'error: accepted mismatched attestation asset digest' >&2
    exit 1
fi
if (cd "$repo" && FIXTURE_ATT_ASSET_FAIL=1 GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-att3") > /dev/null 2>&1; then
    echo 'error: accepted failed gh release verify-asset' >&2
    exit 1
fi

# PDR-0010 A7: internally consistent replacement asset set signed by the SAME keys
# must still be rejected because it disagrees with the retained pre-pub record.
stage_remote
write_prepub_record "$record"
# Replace all 5 packages with different bytes, regenerate manifests & valid signatures!
for f in darwin-arm64 linux-amd64 linux-arm64 windows-amd64.exe windows-arm64.exe; do
    printf 'replaced-pkg %s\n' "$f" > "$remote/gonimbus-$f"
done
(cd "$remote" && sha_sum 256 gonimbus-darwin-arm64 gonimbus-linux-amd64 gonimbus-linux-arm64 gonimbus-windows-amd64.exe gonimbus-windows-arm64.exe > SHA256SUMS && sha_sum 512 gonimbus-darwin-arm64 gonimbus-linux-amd64 gonimbus-linux-arm64 gonimbus-windows-amd64.exe gonimbus-windows-arm64.exe > SHA512SUMS)
for m in SHA256SUMS SHA512SUMS; do
    minisign -S -s "$scratch/minisign.key" -m "$remote/$m" -x "$remote/$m.minisig" > /dev/null
    gpg --homedir "$home" --batch --pinentry-mode loopback --passphrase '' \
        --local-user "$subkey!" --armor --detach-sign --yes --output "$remote/$m.asc" "$remote/$m" 2> /dev/null
done
rc=0
(cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-stage-published.sh "$scratch/pub-replaced") > /dev/null 2>&1 || rc=$?
[[ "$rc" == 5 ]] || { echo "error: expected exit 5 rejecting consistent replacement set, got $rc" >&2; exit 1; }
[[ ! -e "$scratch/pub-replaced" && ! -e "$scratch/pub-replaced.anchor" ]]

# PDR-0010 A7: mutation pass — removing the retained-record asset check causes the
# replacement-set control above to pass (proving the control actually tests the gate).
mut_stage="$repo/scripts/release-stage-published-mutated.sh"
python3 - "$repo/scripts/release-stage-published.sh" "$mut_stage" << 'PY'
import pathlib, sys
src = pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')
# Remove the pre-pub record digest comparison and attestation asset digest comparison
mut = src.replace(
    "'.assets[$name].size == $size and .assets[$name].sha256 == $sha' \"$scratch/prepublish.json\"",
    "'true' \"$scratch/prepublish.json\"",
).replace(
    "if tag_ok and seen_assets == expected_assets:",
    "if tag_ok:",
)
assert mut != src
pathlib.Path(sys.argv[2]).write_text(mut, encoding='utf-8')
PY
chmod +x "$mut_stage"
if ! (cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 "$mut_stage" "$scratch/pub-mutated") > "$scratch/mut.out" 2>&1; then
    cat "$scratch/mut.out" >&2
    rm -f "$mut_stage"
    echo 'error: mutation pass did not bypass replacement-set check as expected' >&2
    exit 1
fi
rm -f "$mut_stage"

echo '[ok] release-stage-published controls, replacement-set rejection, and mutation pass passed'

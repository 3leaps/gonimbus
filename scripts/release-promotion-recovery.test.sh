#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Remote byte agreement and partial/completed draft-upload retry controls
# across release-upload-provenance.sh and release-publish.sh, without live API writes.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
# shellcheck source=scripts/testdata/sha-helpers.sh
source "$root/scripts/testdata/sha-helpers.sh"
scratch="$(cd "$(mktemp -d)" && pwd -P)"
cleanup() {
    gpgconf --homedir "$scratch/gpg" --kill all > /dev/null 2>&1 || true
    rm -rf "$scratch"
}
trap cleanup EXIT

repo="$scratch/repo"
mkdir -p "$repo/scripts" "$repo/keys" "$repo/docs/security" "$repo/docs/releases" "$repo/config/release" "$scratch/bin" "$scratch/gpg" "$scratch/local" "$scratch/remote"
chmod 700 "$scratch/gpg"
cp "$root/scripts/"{release-publish.sh,release-upload-provenance.sh,release-decernor.sh,release-gh.sh,release-assets.py} "$repo/scripts/"
cp "$root/config/release/release-assets.json" "$repo/config/release/"

cat > "$scratch/bin/decernor" << 'EOF'
#!/usr/bin/env bash
case "${1:-} ${2:-}" in
  'version ' | 'version') echo 'decernor 0.1.9' ;;
  'version -e')
    printf 'Version:         0.1.9\nCommit:          fake\nBuild Date:      fake\nGo Version:      fake\nGofulmen:        fake\nCrucible:        fake\n'
    ;;
  'fingerprint verify') exit 0 ;;
  *) exit 0 ;;
esac
EOF
chmod +x "$scratch/bin/decernor"
export GONIMBUS_DECERNOR_BIN="$scratch/bin/decernor"

cat > "$repo/scripts/release-verify-published-tag.sh" << 'SH'
#!/usr/bin/env bash
set -euo pipefail
[[ "${MOVED:-0}" == 0 && "$GONIMBUS_EXPECTED_COMMIT" == "$(git rev-parse refs/tags/v1.2.3^{})" ]]
SH
chmod +x "$repo/scripts/release-verify-published-tag.sh"

home="$scratch/gpg"
gpg --homedir "$home" --batch --quiet --pinentry-mode loopback --passphrase '' \
    --quick-generate-key 'Synthetic signing <signing@example.invalid>' ed25519 cert,sign 1d > /dev/null 2>&1
primary="$(gpg --homedir "$home" --batch --with-colons --fingerprint --list-keys | awk -F: '$1=="fpr" {print $10;exit}')"
gpg --homedir "$home" --batch --quiet --pinentry-mode loopback --passphrase '' --quick-add-key "$primary" ed25519 sign 1d > /dev/null 2>&1
subkey="$(gpg --homedir "$home" --batch --with-colons --with-subkey-fingerprint --list-keys | awk -F: '$1=="sub" {s=1;next} s && $1=="fpr" {print $10;exit}')"
gpg --homedir "$home" --batch --armor --export "$primary" > "$repo/docs/security/release-signing-keys.asc"
minisign -G -W -p "$scratch/minisign.pub" -s "$scratch/minisign.key" > /dev/null
cp "$scratch/minisign.pub" "$repo/docs/security/gonimbus-minisign.pub"
pin_minisign="$(sed -n 2p "$scratch/minisign.pub" | base64 -d | sha_sum 256 | awk '{print $1}')"
printf 'gpg %s\nminisign %s\n' "$primary" "$pin_minisign" > "$repo/keys/expected-fingerprints.txt"
printf '{"kind":"gpg"}\n{"kind":"minisign"}\n' > "$repo/keys/expected-fingerprints.ndjson"
printf '# notes\n' > "$repo/docs/releases/v1.2.3.md"

git -C "$repo" init -q -b main
git -C "$repo" config commit.gpgsign false
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid add -A
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture
git -C "$repo" tag v1.2.3
commit="$(git -C "$repo" rev-parse HEAD)"

for f in linux-amd64 linux-arm64 windows-amd64.exe windows-arm64.exe darwin-arm64; do
    printf 'pkg %s\n' "$f" > "$scratch/local/gonimbus-$f"
done
(cd "$scratch/local" && sha_sum 256 gonimbus-linux-* gonimbus-darwin-* gonimbus-windows-* > SHA256SUMS && sha_sum 512 gonimbus-linux-* gonimbus-darwin-* gonimbus-windows-* > SHA512SUMS)
for m in SHA256SUMS SHA512SUMS; do
    minisign -S -s "$scratch/minisign.key" -m "$scratch/local/$m" -x "$scratch/local/$m.minisig" > /dev/null
    gpg --homedir "$home" --batch --pinentry-mode loopback --passphrase '' \
        --local-user "$subkey!" --armor --detach-sign --output "$scratch/local/$m.asc" "$scratch/local/$m" 2> /dev/null
done
cp "$scratch/minisign.pub" "$scratch/local/gonimbus-minisign.pub"
cp "$repo/docs/security/release-signing-keys.asc" "$scratch/local/gonimbus-release-signing-key.asc"
cp "$repo/keys/expected-fingerprints.txt" "$scratch/local/expected-fingerprints.txt"
cp "$repo/keys/expected-fingerprints.ndjson" "$scratch/local/expected-fingerprints.ndjson"
cp "$repo/docs/releases/v1.2.3.md" "$scratch/local/release-notes-v1.2.3.md"
printf 'tag=v1.2.3\nobject=%040d\ncommit=%s\n' 1 "$commit" > "$scratch/local.anchor"
cp "$scratch/local"/* "$scratch/remote/"

cat > "$scratch/bin/gh" << 'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$FIXTURE_CALLS"
case "$1 $2" in
"release view")
    if [[ "$*" == *"--jq .isDraft"* ]]; then
        if [[ "${PUBLIC:-0}" == "1" ]]; then echo false; else echo true; fi
    else
        python3 - "$FIXTURE_REMOTE" << 'PY'
import json, os, pathlib, sys
print(json.dumps({
    "isDraft": os.environ.get("PUBLIC", "0") != "1",
    "assets": [{"name": p.name} for p in sorted(pathlib.Path(sys.argv[1]).iterdir())],
}))
PY
    fi
    ;;
"release download")
    dir=""
    pattern=""
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --dir) dir="$2"; shift 2 ;;
            --pattern) pattern="$2"; shift 2 ;;
            *) shift ;;
        esac
    done
    if [[ -n "$pattern" ]]; then
        cp "$FIXTURE_REMOTE/$pattern" "$dir/$pattern"
    else
        cp "$FIXTURE_REMOTE"/* "$dir/"
    fi
    ;;
"release upload")
    for file in "$@"; do
        [[ ! -f "$file" ]] || cp "$file" "$FIXTURE_REMOTE/"
    done
    ;;
"release verify")
    python3 - "$FIXTURE_REMOTE" "$(printf '%040d' 1)" << 'PY'
import hashlib, json, pathlib, sys
remote = pathlib.Path(sys.argv[1])
obj = sys.argv[2]
subjects = [{"uri": "pkg:github/3leaps/gonimbus@v1.2.3", "digest": {"sha1": obj}}]
for p in sorted(remote.iterdir()):
    if p.is_file():
        subjects.append({"name": p.name, "digest": {"sha256": hashlib.sha256(p.read_bytes()).hexdigest()}})
print(json.dumps([{
    "verificationResult": {
        "statement": {
            "predicateType": "https://in-toto.io/attestation/release/v0.2",
            "predicate": {
                "repository": "3leaps/gonimbus",
                "tag": "v1.2.3",
                "databaseId": 42,
                "purl": "pkg:github/3leaps/gonimbus@v1.2.3",
            },
            "subject": subjects,
        }
    }
}]))
PY
    ;;
"release edit")
    echo edited
    ;;
"api -X"*)
    echo patched
    ;;
"api repos/"*)
    endpoint="$2"
    case "$endpoint" in
        *releases\?per_page=100)
            python3 - "$FIXTURE_REMOTE" "$FIXTURE_COMMIT" << 'PY'
import hashlib, json, os, pathlib, sys
assets = []
for idx, p in enumerate(sorted(pathlib.Path(sys.argv[1]).iterdir()), start=1001):
    if p.is_file():
        data = p.read_bytes()
        assets.append({"id": idx, "name": p.name, "size": len(data), "digest": "sha256:" + hashlib.sha256(data).hexdigest()})
print(json.dumps([{
    "id": 42,
    "tag_name": "v1.2.3",
    "target_commitish": sys.argv[2],
    "draft": os.environ.get("PUBLIC", "0") != "1",
    "prerelease": False,
    "body": "# notes\n",
    "assets": assets,
}]))
PY
            ;;
        *releases/42)
            patched=0
            if grep -q -- '^api -X PATCH' "$FIXTURE_CALLS"; then
                patched=1
            fi
            python3 - "$FIXTURE_REMOTE" "$FIXTURE_COMMIT" "$patched" "${FIXTURE_IMMUTABLE:-true}" << 'PY'
import hashlib, json, os, pathlib, sys
patched = sys.argv[3] == "1"
immutable = sys.argv[4] == "true"
is_draft = False if patched else (os.environ.get("PUBLIC", "0") != "1")
assets = []
for idx, p in enumerate(sorted(pathlib.Path(sys.argv[1]).iterdir()), start=1001):
    if p.is_file():
        data = p.read_bytes()
        assets.append({"id": idx, "name": p.name, "size": len(data), "digest": "sha256:" + hashlib.sha256(data).hexdigest()})
print(json.dumps({
    "id": 42,
    "tag_name": "v1.2.3",
    "target_commitish": sys.argv[2],
    "draft": is_draft,
    "immutable": immutable,
    "prerelease": False,
    "body": "# notes\n",
    "assets": assets,
}))
PY
            ;;
        *releases/latest)
            jq -n '{tag_name: "v1.2.3"}'
            ;;
        *)
            python3 - "$FIXTURE_REMOTE" "$FIXTURE_COMMIT" "${FIXTURE_IMMUTABLE:-true}" << 'PY'
import hashlib, json, pathlib, sys
immutable = sys.argv[3] == "true"
assets = []
for idx, p in enumerate(sorted(pathlib.Path(sys.argv[1]).iterdir()), start=1001):
    if p.is_file():
        data = p.read_bytes()
        assets.append({"id": idx, "name": p.name, "size": len(data), "digest": "sha256:" + hashlib.sha256(data).hexdigest()})
print(json.dumps({
    "id": 42,
    "tag_name": "v1.2.3",
    "target_commitish": sys.argv[2],
    "draft": False,
    "immutable": immutable,
    "prerelease": False,
    "body": "# notes\n",
    "assets": assets,
}))
PY
            ;;
    esac
    ;;
*)
    exit 1
    ;;
esac
SH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" FIXTURE_REMOTE="$scratch/remote" FIXTURE_CALLS="$scratch/calls" FIXTURE_COMMIT="$commit"
cd "$repo"

fail() {
    : > "$scratch/calls"
    rm -f "$scratch/local.prepublish.json" "$scratch/local.prepublish.lock"
    if "$@" > "$scratch/output" 2>&1; then
        echo 'error: expected promotion/recovery rejection' >&2
        exit 1
    fi
    if grep -q -- 'api -X PATCH' "$scratch/calls"; then
        echo 'error: held bytes were promoted' >&2
        exit 1
    fi
}

rm -f "$scratch/local.prepublish.json" "$scratch/local.prepublish.lock"
: > "$scratch/calls"
./scripts/release-publish.sh v1.2.3 "$scratch/local" > /dev/null

# Negative control: both ordinary and --recovery uploads refuse when a pre-publication record already exists.
if ./scripts/release-upload-provenance.sh v1.2.3 "$scratch/local" > /dev/null 2>&1; then
    echo 'error: ordinary upload succeeded while pre-publication record existed' >&2
    exit 1
fi
if ./scripts/release-upload-provenance.sh --recovery v1.2.3 "$scratch/local" > /dev/null 2>&1; then
    echo 'error: --recovery upload succeeded while pre-publication record existed' >&2
    exit 1
fi
rm -f "$scratch/local.prepublish.json" "$scratch/local.prepublish.lock"

# Negative control: custom --record path writes a lock marker beside $DIR.anchor,
# blocking upload even when GONIMBUS_PREPUBLISH_RECORD is unset.
: > "$scratch/calls"
rc=0
./scripts/release-publish.sh --stage-only --record "$scratch/custom-rec.json" v1.2.3 "$scratch/local" > /dev/null 2>&1 || rc=$?
[[ "$rc" == 3 && -f "$scratch/custom-rec.json" && -f "$scratch/local.prepublish.lock" ]]
if env -u GONIMBUS_PREPUBLISH_RECORD ./scripts/release-upload-provenance.sh v1.2.3 "$scratch/local" > /dev/null 2>&1; then
    echo 'error: ordinary upload succeeded despite custom-record prepublish lock' >&2
    exit 1
fi
if env -u GONIMBUS_PREPUBLISH_RECORD ./scripts/release-upload-provenance.sh --recovery v1.2.3 "$scratch/local" > /dev/null 2>&1; then
    echo 'error: --recovery upload succeeded despite custom-record prepublish lock' >&2
    exit 1
fi
rm -f "$scratch/custom-rec.json" "$scratch/local.prepublish.lock"

# Fault injection: if lock creation fails (e.g., symlink at $DIR.prepublish.lock),
# a custom --record file must NOT be created.
: > "$scratch/calls"
ln -s "$scratch/nonexistent-lock-target" "$scratch/local.prepublish.lock"
if ./scripts/release-publish.sh --stage-only --record "$scratch/custom-lockfail.json" v1.2.3 "$scratch/local" > /dev/null 2>&1; then
    echo 'error: stage-only succeeded despite symlink at prepublish lock' >&2
    exit 1
fi
[[ ! -e "$scratch/custom-lockfail.json" ]]
rm -f "$scratch/local.prepublish.lock"

for name in gonimbus-linux-amd64 SHA256SUMS SHA256SUMS.minisig; do
    printf poison > "$scratch/remote/$name"
    fail ./scripts/release-publish.sh v1.2.3 "$scratch/local"
    cp "$scratch/local/$name" "$scratch/remote/$name"
done

# Partial draft provenance subsets can be uploaded without --recovery (no-clobber);
# overwriting a poisoned draft asset requires explicit --recovery.
rm "$scratch/remote/SHA256SUMS.minisig" "$scratch/remote/SHA512SUMS.minisig"
./scripts/release-upload-provenance.sh v1.2.3 "$scratch/local" > /dev/null
rm "$scratch/remote/SHA512SUMS.minisig"
printf poison > "$scratch/remote/SHA256SUMS.minisig"
./scripts/release-upload-provenance.sh --recovery v1.2.3 "$scratch/local" > /dev/null
./scripts/release-upload-provenance.sh v1.2.3 "$scratch/local" > /dev/null
rm -f "$scratch/local.prepublish.json" "$scratch/local.prepublish.lock"
: > "$scratch/calls"
./scripts/release-publish.sh v1.2.3 "$scratch/local" > /dev/null

printf extra > "$scratch/remote/extra"
fail ./scripts/release-publish.sh v1.2.3 "$scratch/local"
rm "$scratch/remote/extra"

fail env PUBLIC=1 ./scripts/release-upload-provenance.sh v1.2.3 "$scratch/local"
fail env PUBLIC=1 ./scripts/release-publish.sh v1.2.3 "$scratch/local"
fail env MOVED=1 ./scripts/release-publish.sh v1.2.3 "$scratch/local"
rm -f "$scratch/local.prepublish.json" "$scratch/local.prepublish.lock"
: > "$scratch/calls"
if FIXTURE_IMMUTABLE=false ./scripts/release-publish.sh v1.2.3 "$scratch/local" > "$scratch/output" 2>&1; then
    echo 'error: expected post-promote immutability failure' >&2
    exit 1
fi
grep -q 'STATUS=PUBLISHED_VERIFICATION_FAILED' "$scratch/output" || {
    cat "$scratch/output" >&2
    exit 1
}

echo '[ok] remote byte agreement and safe partial/completed draft-upload retries'

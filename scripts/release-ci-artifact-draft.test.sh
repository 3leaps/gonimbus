#!/usr/bin/env bash
# Stub-gh controls for release-fetch-ci-artifacts.sh and release-create-draft.sh.
# No live GitHub call is made; the stub records every invocation.
set -euo pipefail
unset GONIMBUS_RELEASE_ANCHOR_FILE
root="$(cd "$(dirname "$0")/.." && pwd -P)"
# shellcheck source=scripts/testdata/sha-helpers.sh
source "$root/scripts/testdata/sha-helpers.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
repo="$scratch/repo"
git init -q -b main "$repo"
git -C "$repo" config user.name 'Fixture'
git -C "$repo" config user.email fixture@example.invalid
printf 'x\n' > "$repo/file"
git -C "$repo" add file
mkdir -p "$repo/docs/releases" "$repo/.github/workflows" "$repo/config/release" "$repo/scripts"
printf '# fixture v1.2.3\n\nCurated notes.\n' > "$repo/docs/releases/v1.2.3.md"
cp "$root"/.github/workflows/*.yml "$repo/.github/workflows/"
cp "$root/config/release/release-workflow.sha256" "$repo/config/release/release-workflow.sha256"
cp "$root/config/release/release-assets.json" "$repo/config/release/release-assets.json"
git -C "$repo" add docs/releases/v1.2.3.md .github/workflows config/release/release-workflow.sha256 config/release/release-assets.json
git -C "$repo" commit -qm fixture
git -C "$repo" tag -am 'Fixture release' v1.2.3
commit="$(git -C "$repo" rev-parse HEAD)"
cp "$root/scripts/release-fetch-ci-artifacts.sh" "$root/scripts/release-create-draft.sh" \
    "$root/scripts/release-gh.sh" "$root/scripts/release-workflow-pin.py" "$root/scripts/release-assets.py" "$repo/scripts/"
object="$(git -C "$repo" rev-parse refs/tags/v1.2.3)"
# Stand-in for the trusted published-tag gate (its own suite uses real
# signatures). It reports the fixture anchor, records any expected anchor it is
# asked to enforce, and fails when told the remote tag was replaced.
cat > "$repo/scripts/release-verify-published-tag.sh" << SH
#!/usr/bin/env bash
printf 'reverify %s expect=%s/%s\\n' "\$GONIMBUS_RELEASE_TAG" "\${GONIMBUS_EXPECTED_TAG_OBJECT:-}" "\${GONIMBUS_EXPECTED_COMMIT:-}" >> "\$FIXTURE_LOG"
[[ "\$GONIMBUS_RELEASE_TAG" == v1.2.3 ]] || { echo 'error: tag absent' >&2; exit 1; }
[[ "\${FIXTURE_TAG_REPLACED:-0}" == 0 ]] || { echo 'error: tag replaced' >&2; exit 1; }
if [[ -n "\${GONIMBUS_ANCHOR_OUT:-}" ]]; then
    printf 'tag=v1.2.3\\nobject=%s\\ncommit=%s\\n' "$object" "$commit" > "\$GONIMBUS_ANCHOR_OUT"
fi
SH
chmod +x "$repo/scripts/release-verify-published-tag.sh"

# Stub gh. FIXTURE_ATTEMPT is the run-attempt JSON the API returns and
# FIXTURE_LATEST is the latest attempt number of that run;
# FIXTURE_RELEASE_EXISTS controls `gh release view`. Every call is logged.
mkdir -p "$scratch/bin"
cat > "$scratch/bin/gh" << 'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FIXTURE_LOG"
case "$1 $2" in
"api "*)
    path="$2"
    jq_filter=""
    while [[ $# -gt 0 ]]; do
        [[ "$1" == --jq ]] && jq_filter="$2"
        shift
    done
    case "$path" in
    */attempts/*) body="${FIXTURE_ATTEMPT:-}" ;;
    */runs/*/artifacts\?per_page=100)
        # Listing calls are counted so a test can change the answer between the
        # before- and after-download snapshots (a re-run landing mid-download).
        n="$(($(cat "$FIXTURE_DIR/listings" 2> /dev/null || echo 0) + 1))"
        printf '%s\n' "$n" > "$FIXTURE_DIR/listings"
        id="${FIXTURE_ARTIFACT_ID:-501}"
        [[ "$n" -ge 2 && -n "${FIXTURE_ARTIFACT_ID_AFTER:-}" ]] && id="$FIXTURE_ARTIFACT_ID_AFTER"
        digest="${FIXTURE_DIGEST:-sha256:$(shasum -a 256 "$FIXTURE_DIR/artifact.zip" 2> /dev/null | awk '{print $1}')}"
        body="$(jq -n --argjson id "$id" --arg d "$digest" --arg c "${FIXTURE_ARTIFACT_SHA:-$FIXTURE_COMMIT}" \
            --argjson total "$([[ "$n" -ge 2 && -n "${FIXTURE_TOTAL_COUNT_AFTER:-}" ]] && echo "$FIXTURE_TOTAL_COUNT_AFTER" || echo "${FIXTURE_TOTAL_COUNT:-1}")" \
            '{total_count: $total, artifacts: [{id: $id, name: "release-artifacts-v1.2.3", expired: false, digest: $d,
              workflow_run: {id: 11, head_sha: $c}}]}')"
        ;;
    */artifacts/*/zip)
        [[ "$path" == */artifacts/"${FIXTURE_ARTIFACT_ID:-501}"/zip ]] || exit 1
        cat "$FIXTURE_DIR/artifact.zip"
        exit 0
        ;;
    *)
        m="$(($(cat "$FIXTURE_DIR/runs" 2> /dev/null || echo 0) + 1))"
        printf '%s\n' "$m" > "$FIXTURE_DIR/runs"
        latest="${FIXTURE_LATEST:-1}"
        [[ "$m" -ge 2 && -n "${FIXTURE_LATEST_AFTER:-}" ]] && latest="$FIXTURE_LATEST_AFTER"
        body="{\"run_attempt\":$latest}"
        ;;
    esac
    [[ -n "$body" ]] || exit 1
    if [[ -n "$jq_filter" ]]; then jq -c "$jq_filter" <<< "$body"; else printf '%s\n' "$body"; fi
    ;;
"run list")
    jq_filter=""
    while [[ $# -gt 0 ]]; do
        [[ "$1" == --jq ]] && { jq_filter="$2"; shift 2; continue; }
        shift
    done
    body="$(jq -n --arg c "$FIXTURE_COMMIT" '[{databaseId: 11, headSha: $c, conclusion: "success", event: "push"}]')"
    if [[ -n "$jq_filter" ]]; then jq -c "$jq_filter" <<< "$body"; else printf '%s\n' "$body"; fi
    ;;
"run download")
    dir=""
    name=""
    while [[ $# -gt 0 ]]; do
        [[ "$1" == --dir ]] && dir="$2"
        [[ "$1" == --name ]] && name="$2"
        shift
    done
    [[ "$name" == "release-artifacts-v1.2.3" ]] || exit 1
    printf 'pkg\n' > "$dir/gonimbus-linux-amd64"
    ;;
"release view") [[ "${FIXTURE_RELEASE_EXISTS:-0}" == 1 ]] ;;
"release create") exit 0 ;;
*) exit 1 ;;
esac
SH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" FIXTURE_LOG="$scratch/gh.log" FIXTURE_DIR="$scratch/fx" FIXTURE_COMMIT="$commit"
mkdir -p "$FIXTURE_DIR"
# The CI artifact: a zip holding one release binary.
python3 -I -c 'import sys,zipfile; z=zipfile.ZipFile(sys.argv[1],"w"); z.writestr("gonimbus-linux-amd64","pkg\n"); z.close()' "$FIXTURE_DIR/artifact.zip"
reset_listings() { rm -f "$FIXTURE_DIR/listings" "$FIXTURE_DIR/runs"; }

fail() {
    local reason="$1"
    shift
    if (cd "$repo" && "$@") > "$scratch/out" 2>&1; then
        echo "error: expected rejection: $reason" >&2
        exit 1
    fi
    grep -q "$reason" "$scratch/out" || {
        echo "error: missing named rejection: $reason" >&2
        cat "$scratch/out" >&2
        exit 1
    }
}
attempt_json() { # conclusion event head_sha attempt [path] [branch]
    printf '{"path":"%s","event":"%s","head_branch":"%s","head_sha":"%s","status":"completed","conclusion":"%s","run_attempt":%s}' \
        "${5:-.github/workflows/release.yml}" "$2" "${6:-v1.2.3}" "$3" "$1" "$4"
}
good="$(attempt_json success push "$commit" 2)"
export RELEASE_RUN_ID=11 RELEASE_RUN_ATTEMPT=2 FIXTURE_LATEST=2

# Fetch: refuses a non-canonical tag, a missing local tag, a missing run id or
# attempt, and any named attempt that is not a successful push-triggered
# release run for this tag on the tagged commit or is not the latest attempt.
fail 'usage' ./scripts/release-fetch-ci-artifacts.sh 1.2.3 "$scratch/d0"
fail 'published tag v9.9.9 failed verification' ./scripts/release-fetch-ci-artifacts.sh v9.9.9 "$scratch/d0"
RELEASE_RUN_ID='' FIXTURE_ATTEMPT="$good" fail 'RELEASE_RUN_ID required' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/d1"
RELEASE_RUN_ATTEMPT='' FIXTURE_ATTEMPT="$good" fail 'RELEASE_RUN_ATTEMPT required' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/d1"
for bad in \
    "$(attempt_json failure push "$commit" 2)" \
    "$(attempt_json success workflow_dispatch "$commit" 2)" \
    "$(attempt_json success push "$(printf '%040d' 0)" 2)" \
    "$(attempt_json success push "$commit" 1)" \
    "$(attempt_json success push "$commit" 2 .github/workflows/ci.yml)" \
    "$(attempt_json success push "$commit" 2 .github/workflows/release.yml v1.2.4)" \
    "$(attempt_json success push "$commit" 2 | sed 's/"completed"/"in_progress"/')"; do
    FIXTURE_ATTEMPT="$bad" fail 'is not a successful release run' \
        ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/d1"
done
FIXTURE_ATTEMPT="$good" FIXTURE_LATEST=3 fail 'has a later attempt' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/d1"
# Refuses a non-empty destination.
mkdir -p "$scratch/full"
printf 'stale\n' > "$scratch/full/stale"
FIXTURE_ATTEMPT="$good" fail 'is not empty' ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/full"
# Downloads exactly the one artifact recorded from the named, verified attempt,
# checks its bytes against the recorded digest, and records both in the anchor.
digest="sha256:$(shasum -a 256 "$FIXTURE_DIR/artifact.zip" | awk '{print $1}')"
: > "$FIXTURE_LOG"
reset_listings
(cd "$repo" && FIXTURE_ATTEMPT="$good" ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/d2") > /dev/null
grep -q '^api repos/3leaps/gonimbus/actions/artifacts/501/zip' "$FIXTURE_LOG"
if grep -q '^run download' "$FIXTURE_LOG"; then echo 'error: used gh run download' >&2; exit 1; fi
[[ "$(cat "$scratch/d2.anchor")" == "$(printf 'tag=v1.2.3\nobject=%s\ncommit=%s\nrun=11\nattempt=2\nartifact=501\ndigest=%s' "$object" "$commit" "$digest")" ]]
[[ -f "$scratch/d2/gonimbus-linux-amd64" ]]
# A re-run landing during the download changes the artifact: refuse, and leave
# no anchor behind.
reset_listings
FIXTURE_ATTEMPT="$good" FIXTURE_ARTIFACT_ID_AFTER=777 fail 'changed during download' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/race"
[[ ! -e "$scratch/race.anchor" ]]
# A later attempt appearing during the download is caught by the after-snapshot.
reset_listings
FIXTURE_ATTEMPT="$good" FIXTURE_LATEST_AFTER=3 fail 'has a later attempt' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/rerun"
[[ ! -e "$scratch/rerun.anchor" ]]
# Downloaded bytes that do not match the recorded digest refuse.
reset_listings
FIXTURE_ATTEMPT="$good" FIXTURE_DIGEST="sha256:$(printf '%064d' 0)" fail 'do not match its recorded digest' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/badbytes"
[[ ! -e "$scratch/badbytes.anchor" ]]
# An artifact built from another commit refuses.
reset_listings
FIXTURE_ATTEMPT="$good" FIXTURE_ARTIFACT_SHA="$(printf '%040d' 0)" fail 'does not hold exactly one unexpired' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/othersha"
[[ ! -e "$scratch/othersha.anchor" ]]
# A listing whose total_count exceeds the returned page refuses: "exactly
# one" is only judged over a complete listing.
reset_listings
FIXTURE_ATTEMPT="$good" FIXTURE_TOTAL_COUNT=31 fail 'artifact listing for run 11 is incomplete' \
    ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/paged"
[[ ! -e "$scratch/paged.anchor" ]]
# A snapshot failure surfaces its own error, not a later id/digest check.
for when in first after; do
    reset_listings
    if [[ "$when" == first ]]; then
        FIXTURE_ATTEMPT="$good" FIXTURE_TOTAL_COUNT=2 fail 'is incomplete' \
            ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/snap-$when"
    else
        FIXTURE_ATTEMPT="$good" FIXTURE_TOTAL_COUNT_AFTER=2 fail 'is incomplete' \
            ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/snap-$when"
    fi
    if grep -q -e 'artifact id is malformed' -e 'changed during download' "$scratch/out"; then
        echo "error: $when snapshot failure was swallowed" >&2
        exit 1
    fi
    [[ ! -e "$scratch/snap-$when.anchor" ]]
done
# Zip layout controls: each refuses, leaves dest empty, and writes no anchor.
good_zip="$scratch/good.zip"
cp "$FIXTURE_DIR/artifact.zip" "$good_zip"
zip_case() { # reason python-zip-builder
    local reason="$1" builder="$2" out="$scratch/z$RANDOM"
    python3 -I -c "import stat,sys,zipfile
z=zipfile.ZipFile(sys.argv[1],'w')
$builder
z.close()" "$FIXTURE_DIR/artifact.zip"
    reset_listings
    FIXTURE_ATTEMPT="$good" fail "$reason" ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$out"
    [[ -z "$(find "$out" -mindepth 1 2> /dev/null)" ]] || {
        echo "error: partial files left in dest after: $reason" >&2
        ls -la "$out" >&2
        exit 1
    }
    [[ ! -e "$out.anchor" ]]
}
zip_case 'artifact is empty' 'pass'
zip_case 'duplicate entry in artifact' 'z.writestr("gonimbus-linux-amd64","a\n"); z.writestr("gonimbus-linux-amd64","b\n")'
# Case-fold collisions refuse in the validator on every filesystem, not via
# a case-insensitive volume: the message names both spellings.
zip_case "collides with another entry: 'sha256sums' vs 'SHA256SUMS'" 'z.writestr("SHA256SUMS","a\n"); z.writestr("sha256sums","b\n")'
zip_case "collides with another entry: 'Gonimbus-Linux-Amd64' vs 'gonimbus-linux-amd64'" 'z.writestr("gonimbus-linux-amd64","a\n"); z.writestr("Gonimbus-Linux-Amd64","b\n")'
zip_case 'unexpected entry in artifact' 'z.writestr("gonimbus-linux-amd64","a\n"); z.writestr("../evil","b\n")'
zip_case 'unexpected entry in artifact' 'z.writestr("gonimbus-linux-amd64","a\n"); z.writestr(".hidden","b\n")'
zip_case 'unexpected entry in artifact' 'z.writestr("gonimbus-linux-amd64","a\n"); z.writestr("sub/file","b\n")'
zip_case 'not a regular file' 'i=zipfile.ZipInfo("gonimbus-linux-amd64"); i.external_attr=(stat.S_IFLNK|0o777)<<16; z.writestr(i,"/etc/passwd")'
# A move that fails after earlier entries moved leaves dest empty. Two stub
# shapes for the second entry: fail before writing, and write a partial copy
# then fail (a cross-filesystem mv copies before it unlinks, so running out of
# space mid-copy leaves a partial destination file).
python3 -I -c 'import sys,zipfile; z=zipfile.ZipFile(sys.argv[1],"w"); z.writestr("a-first","1\n"); z.writestr("b-second","2\n"); z.close()' "$FIXTURE_DIR/artifact.zip"
for shape in before-write after-partial-write; do
    if [[ "$shape" == before-write ]]; then
        cat > "$scratch/bin/mv" << 'SH'
#!/usr/bin/env bash
case "$1" in */b-second) exit 1 ;; esac
exec /bin/mv "$@"
SH
    else
        cat > "$scratch/bin/mv" << 'SH'
#!/usr/bin/env bash
case "$1" in */b-second)
    head -c 1 "$1" > "${@: -1}/${1##*/}"
    exit 1
    ;;
esac
exec /bin/mv "$@"
SH
    fi
    chmod +x "$scratch/bin/mv"
    reset_listings
    FIXTURE_ATTEMPT="$good" fail 'could not move b-second' ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/mvfail-$shape"
    [[ -z "$(find "$scratch/mvfail-$shape" -mindepth 1 2> /dev/null)" ]] || {
        echo "error: partial files left in dest after a failed move ($shape)" >&2
        ls -la "$scratch/mvfail-$shape" >&2
        exit 1
    }
    [[ ! -e "$scratch/mvfail-$shape.anchor" ]]
done
rm "$scratch/bin/mv"
cp "$good_zip" "$FIXTURE_DIR/artifact.zip"

# Draft. Packages are staged against the anchor that fetch recorded.
stage() {
    local dir="$1" name
    rm -rf "$dir"
    mkdir -p "$dir"
    for name in gonimbus-linux-amd64 gonimbus-linux-arm64 \
        gonimbus-windows-amd64.exe gonimbus-windows-arm64.exe gonimbus-darwin-arm64; do
        printf '%s\n' "$name" > "$dir/$name"
    done
    (cd "$dir" && sha_sum 256 gonimbus-* > SHA256SUMS &&
        sha_sum 512 gonimbus-* > SHA512SUMS)
    printf 'tag=v1.2.3\nobject=%s\ncommit=%s\nrun=11\nattempt=2\n' "$object" "$commit" > "$dir.anchor"
}
no_create() {
    if grep -q '^release create' "$FIXTURE_LOG"; then
        echo "error: draft created despite: $1" >&2
        exit 1
    fi
}
d="$scratch/draft"
draft_fail() {
    local reason="$1"
    : > "$FIXTURE_LOG"
    fail "$reason" ./scripts/release-create-draft.sh v1.2.3 "$d"
    no_create "$reason"
}

stage "$d"
FIXTURE_RELEASE_EXISTS=1 draft_fail 'already exists'
# Unlisted binary for a platform outside the release matrix, alongside a valid set.
stage "$d"
printf 'old\n' > "$d/gonimbus-darwin-amd64"
draft_fail 'unexpected file'
# Extra, unexpected file of any kind (tooling residue).
stage "$d"
printf 'tool\n' > "$d/goneat"
draft_fail 'unexpected file'
# Hidden extra files, including names starting with "..", refuse.
for hidden in .stale '..stale' '...x'; do
    stage "$d"
    printf 'x\n' > "$d/$hidden"
    draft_fail 'unexpected file'
done
# A subdirectory is not a regular file and refuses.
stage "$d"
mkdir "$d/extra-dir"
draft_fail 'unexpected file'

# Missing expected archive.
stage "$d"
rm "$d/gonimbus-darwin-arm64"
draft_fail 'missing release file'
# Manifest that omits an archive, and one listing an extra name.
stage "$d"
grep -v darwin "$d/SHA256SUMS" > "$d/x" && mv "$d/x" "$d/SHA256SUMS"
draft_fail 'does not list exactly'
stage "$d"
printf '%0128d  gonimbus-darwin-amd64\n' 0 >> "$d/SHA512SUMS"
draft_fail 'malformed or duplicate\|does not list exactly'
# Archive whose bytes no longer match the manifest.
stage "$d"
printf 'tampered\n' > "$d/gonimbus-linux-amd64"
draft_fail 'digest mismatch'
# Tag replaced between the earlier checks and the API call.
stage "$d"
FIXTURE_TAG_REPLACED=1 draft_fail 'no longer matches the verified anchor'
# Direct invocation with an empty directory fails closed.
rm -rf "$d"
mkdir -p "$d"
draft_fail 'missing release file'

# Missing, mismatched-tag or malformed anchor refuses.
stage "$d"
rm "$d.anchor"
draft_fail 'missing'
stage "$d"
sed -i.bak 's/^tag=v1.2.3$/tag=v1.2.4/' "$d.anchor"
draft_fail 'different tag'
stage "$d"
printf 'tag=v1.2.3\nobject=zz\ncommit=zz\n' > "$d.anchor"
draft_fail 'malformed'

# The draft body must come from the committed per-version notes.
stage "$d"
mv "$repo/docs/releases/v1.2.3.md" "$scratch/notes.hold"
draft_fail 'missing release notes'
mv "$scratch/notes.hold" "$repo/docs/releases/v1.2.3.md"
stage "$d"
printf 'edited after tagging\n' >> "$repo/docs/releases/v1.2.3.md"
draft_fail 'differs from the tagged commit'
git -C "$repo" checkout -q -- docs/releases/v1.2.3.md

# Valid creation: exactly the five archives plus both manifests, re-verified
# immediately before the create call and pinned to the anchored commit.
stage "$d"
: > "$FIXTURE_LOG"
(cd "$repo" && ./scripts/release-create-draft.sh v1.2.3 "$d") > /dev/null
create="$(grep '^release create' "$FIXTURE_LOG")"
[[ "$create" == *" --verify-tag --target $commit --draft "* ]]
[[ "$create" == *"--notes-file $repo/docs/releases/v1.2.3.md"* || "$create" == *'--notes-file '*'/docs/releases/v1.2.3.md'* ]]
[[ "$create" != *'--generate-notes'* ]]
[[ "$(grep -o 'gonimbus-\(linux\|darwin\|windows\)-\(amd64\|arm64\)\(\.exe\)\?' <<< "$create" | sort -u | wc -l | tr -d ' ')" == 5 ]]
[[ "$create" == *'SHA256SUMS'* && "$create" == *'SHA512SUMS'* ]]
[[ "$(grep -n '' "$FIXTURE_LOG" | grep -E 'reverify|release create' | cut -d: -f2 | head -1)" == reverify* ]]
# The pre-API re-verification is bound to exactly the staged anchor.
grep -q "^reverify v1.2.3 expect=$object/$commit\$" "$FIXTURE_LOG"

# GONIMBUS_RELEASE_RUN_ID / GONIMBUS_RELEASE_RUN_ATTEMPT take precedence over ambient RELEASE_RUN_*.
reset_listings
(cd "$repo" && FIXTURE_ATTEMPT="$good" FIXTURE_LATEST=2 RELEASE_RUN_ID='' RELEASE_RUN_ATTEMPT='' GONIMBUS_RELEASE_RUN_ID=11 GONIMBUS_RELEASE_RUN_ATTEMPT=2 ./scripts/release-fetch-ci-artifacts.sh v1.2.3 "$scratch/gonimbus-run-env") > /dev/null
[[ -f "$scratch/gonimbus-run-env/gonimbus-linux-amd64" ]]
echo '[ok] CI-artifact fetch and local draft controls passed'

#!/usr/bin/env bash
# Print GONIMBUS_RELEASE_RUN_ID, GONIMBUS_RELEASE_RUN_ATTEMPT, and commit SHA
# for the latest successful release.yml workflow run on GONIMBUS_RELEASE_TAG.
# Read-only helper for the post-tag download/stage ceremony.
set -euo pipefail
for _git_var in $(compgen -e); do
    case "$_git_var" in
        GIT_COMMITTER_NAME | GIT_COMMITTER_EMAIL | GIT_AUTHOR_NAME | GIT_AUTHOR_EMAIL) ;;
        GIT_*) unset "$_git_var" ;;
    esac
done
unset _git_var
export GIT_NO_REPLACE_OBJECTS=1

die() {
    echo "error: $*" >&2
    exit 1
}

root="$(cd "$(dirname "$0")/.." && pwd -P)"
# shellcheck source=scripts/release-gh.sh
source "$root/scripts/release-gh.sh"

tag="${GONIMBUS_RELEASE_TAG:-}"
[[ "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] ||
    die 'canonical GONIMBUS_RELEASE_TAG required'

for tool in gh jq git; do
    command -v "$tool" > /dev/null 2>&1 || die "$tool not found in PATH"
done

repo="3leaps/gonimbus"
expected_commit=""
if git -C "$root" rev-parse --verify --quiet "refs/tags/${tag}^{commit}" > /dev/null 2>&1; then
    expected_commit="$(git -C "$root" rev-parse "refs/tags/${tag}^{commit}")"
fi

runs_json="$(release_gh api "repos/${repo}/actions/workflows/release.yml/runs?branch=${tag}&event=push&per_page=20")" ||
    die "could not query release.yml workflow runs for $tag"

match="$(jq -c --arg tag "$tag" --arg commit "$expected_commit" '
    [
        .workflow_runs[]
        | select(
            .path == ".github/workflows/release.yml"
            and .event == "push"
            and .head_branch == $tag
            and .status == "completed"
            and .conclusion == "success"
            and ($commit == "" or .head_sha == $commit)
        )
    ]
    | sort_by(.created_at)
    | last // empty
' <<< "$runs_json")"

if [[ -z "$match" ]]; then
    latest="$(jq -r --arg tag "$tag" '
        [
            .workflow_runs[]
            | select(.path == ".github/workflows/release.yml" and .event == "push" and .head_branch == $tag)
        ]
        | sort_by(.created_at)
        | last
        | if . == null then "none"
          else "id=\(.id) attempt=\(.run_attempt) status=\(.status) conclusion=\(.conclusion // "pending") commit=\(.head_sha)"
          end
    ' <<< "$runs_json")"
    die "no successful release.yml run found for $tag (latest: $latest)"
fi

run_id="$(jq -r '.id' <<< "$match")"
run_attempt="$(jq -r '.run_attempt' <<< "$match")"
head_sha="$(jq -r '.head_sha' <<< "$match")"

printf 'export GONIMBUS_RELEASE_RUN_ID=%s\n' "$run_id"
printf 'export GONIMBUS_RELEASE_RUN_ATTEMPT=%s\n' "$run_attempt"
printf '# commit: %s\n' "$head_sha"
printf '# next:   make release-download GONIMBUS_RELEASE_RUN_ID=%s GONIMBUS_RELEASE_RUN_ATTEMPT=%s\n' "$run_id" "$run_attempt"

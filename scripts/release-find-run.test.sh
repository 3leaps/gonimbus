#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Controls for scripts/release-find-run.sh with stubbed gh.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

repo="$scratch/repo"
mkdir -p "$repo/scripts" "$scratch/bin"
cp "$root/scripts/release-find-run.sh" "$root/scripts/release-gh.sh" "$repo/scripts/"
chmod +x "$repo/scripts/release-find-run.sh"
git -C "$repo" init -q -b main
git -C "$repo" config commit.gpgsign false
printf 'x\n' > "$repo/f"
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid add f
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture
commit="$(git -C "$repo" rev-parse HEAD)"
git -C "$repo" tag -a -m 'Release 1.2.3' v1.2.3

cat > "$scratch/bin/gh" << 'SH'
#!/usr/bin/env bash
cat << JSON
{
  "workflow_runs": [
    {
      "id": 1001,
      "run_attempt": 1,
      "path": ".github/workflows/release.yml",
      "event": "push",
      "head_branch": "v1.2.3",
      "status": "completed",
      "conclusion": "failure",
      "head_sha": "${FIXTURE_COMMIT}",
      "created_at": "2026-12-07T10:00:00Z"
    },
    {
      "id": 1002,
      "run_attempt": 2,
      "path": ".github/workflows/release.yml",
      "event": "push",
      "head_branch": "v1.2.3",
      "status": "completed",
      "conclusion": "${FIXTURE_CONCLUSION:-success}",
      "head_sha": "${FIXTURE_COMMIT}",
      "created_at": "2026-12-07T10:05:00Z"
    }
  ]
}
JSON
SH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" FIXTURE_COMMIT="$commit"

out="$(cd "$repo" && GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-find-run.sh)"
grep -q '^export GONIMBUS_RELEASE_RUN_ID=1002$' <<< "$out"
grep -q '^export GONIMBUS_RELEASE_RUN_ATTEMPT=2$' <<< "$out"
grep -q "^# commit: $commit$" <<< "$out"

# Rejects when no successful run matches.
if (cd "$repo" && FIXTURE_CONCLUSION=failure GONIMBUS_RELEASE_TAG=v1.2.3 ./scripts/release-find-run.sh) > /dev/null 2>&1; then
    echo 'error: accepted failed workflow run' >&2
    exit 1
fi

# Rejects missing or non-canonical tag.
if (cd "$repo" && env -u GONIMBUS_RELEASE_TAG ./scripts/release-find-run.sh) > /dev/null 2>&1; then
    echo 'error: accepted missing tag' >&2
    exit 1
fi

# Rejects canonical tag absent from local refs/tags.
if (cd "$repo" && GONIMBUS_RELEASE_TAG=v9.9.9 ./scripts/release-find-run.sh) > /dev/null 2>&1; then
    echo 'error: accepted absent local tag' >&2
    exit 1
fi

echo '[ok] release-find-run controls passed'

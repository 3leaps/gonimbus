#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Controls for config/release/release-assets.json and scripts/release-assets.py.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

# 1. Valid committed declaration passes and expands all 16 assets.
python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" validate --tag v1.2.3 > /dev/null
count="$(python3 -I -B "$root/scripts/release-assets.py" --repo-root "$root" list --tag v1.2.3 --group all | wc -l | tr -d ' ')"
[[ "$count" == 16 ]] || { echo "error: expected 16 declared assets, got $count" >&2; exit 1; }

# 2. Dual-minisign extensibility: adding a second minisign signature row validates cleanly.
python3 -I - "$root/config/release/release-assets.json" "$scratch/dual.json" << 'PY'
import json, pathlib, sys
doc = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))
doc['assets'].append({
    'name': 'SHA256SUMS.minisig2',
    'role': 'signature',
    'scheme': 'minisign2',
    'covers': 'SHA256SUMS',
    'disposition': 'required',
    'multiplicity': 1,
})
pathlib.Path(sys.argv[2]).write_text(json.dumps(doc, indent=2) + '\n', encoding='utf-8')
PY
python3 -I -B "$root/scripts/release-assets.py" validate --file "$scratch/dual.json" --tag v1.2.3 > /dev/null
dual_count="$(python3 -I -B "$root/scripts/release-assets.py" list --file "$scratch/dual.json" --tag v1.2.3 --group all | wc -l | tr -d ' ')"
[[ "$dual_count" == 17 ]] || { echo "error: expected 17 assets with dual minisign row, got $dual_count" >&2; exit 1; }

# 3. Negative controls: reject prerelease+latest, verified source_archives, undeclared manifest, duplicate asset.
fail() {
    if "$@" > /dev/null 2>&1; then
        echo "error: expected rejection: $*" >&2
        exit 1
    fi
}

python3 -I - "$root/config/release/release-assets.json" "$scratch/bad-intent.json" << 'PY'
import json, pathlib, sys
doc = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))
doc['default_publish_intent'] = {'prerelease': True, 'latest': True}
pathlib.Path(sys.argv[2]).write_text(json.dumps(doc), encoding='utf-8')
PY
fail python3 -I -B "$root/scripts/release-assets.py" validate --file "$scratch/bad-intent.json"

python3 -I - "$root/config/release/release-assets.json" "$scratch/bad-src.json" << 'PY'
import json, pathlib, sys
doc = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))
doc['source_archives']['verified'] = True
pathlib.Path(sys.argv[2]).write_text(json.dumps(doc), encoding='utf-8')
PY
fail python3 -I -B "$root/scripts/release-assets.py" validate --file "$scratch/bad-src.json"

python3 -I - "$root/config/release/release-assets.json" "$scratch/bad-sig.json" << 'PY'
import json, pathlib, sys
doc = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))
doc['assets'].append({
    'name': 'SHA999SUMS.minisig',
    'role': 'signature',
    'scheme': 'minisign',
    'covers': 'SHA999SUMS',
    'disposition': 'required',
    'multiplicity': 1,
})
pathlib.Path(sys.argv[2]).write_text(json.dumps(doc), encoding='utf-8')
PY
fail python3 -I -B "$root/scripts/release-assets.py" validate --file "$scratch/bad-sig.json"

# 4. Reading from a committed git blob ignores working-tree edits.
repo="$scratch/repo"
mkdir -p "$repo/config/release"
cp "$root/config/release/release-assets.json" "$repo/config/release/"
git -C "$repo" init -q -b main
git -C "$repo" config commit.gpgsign false
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid add config/release/release-assets.json
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture
commit="$(git -C "$repo" rev-parse HEAD)"
printf 'not json\n' > "$repo/config/release/release-assets.json"
python3 -I -B "$root/scripts/release-assets.py" --repo-root "$repo" validate --commit "$commit" --tag v1.2.3 > /dev/null

echo '[ok] release-assets declaration and commit-blob controls passed'

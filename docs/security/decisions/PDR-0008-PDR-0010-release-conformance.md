# Release Tooling Conformance to PDR-0008 and PDR-0010

| Field                 | Value                                                                                         |
| --------------------- | --------------------------------------------------------------------------------------------- |
| Status                | Accepted                                                                                      |
| Standards             | PDR-0008 (Release Public Identity In-Tree), PDR-0010 (Verified Immutable Release Publication) |
| First Covered Release | `v0.6.0`                                                                                      |
| Repository            | `3leaps/gonimbus`                                                                             |

## Effective Publication Profile

Gonimbus conforms to PDR-0008 and PDR-0010 for all releases starting at `v0.6.0`:

- **Release asset declaration:** [`config/release/release-assets.json`](../../../config/release/release-assets.json) declares the canonical tag pattern, companion tags (none), default publication intent (`prerelease: false`, `latest: true`), forge source-archive disclaimer (forge-generated archives are outside the verified set), distribution registries, and all 16 required release assets (5 raw platform binaries, 2 checksum manifests, 4 manifest signatures, 2 public keys, 2 fingerprint anchors, and per-tag release notes). The schema represents each signature as an independent row so a future second minisign signature can be added without schema changes. Ceremony scripts read this file exclusively from the verified tagged commit blob (`git cat-file blob <commit>:config/release/release-assets.json`), never from the working tree.
- **Designated fingerprint checker:** `decernor` `>= 0.1.9`, bound by explicit absolute non-symlink path via `GONIMBUS_DECERNOR_BIN` with no `PATH` or unprefixed `DECERNOR_BIN` fallback.
- **Ceremony variables (all `GONIMBUS_`-prefixed):**
  - `GONIMBUS_RELEASE_TAG` (explicit canonical `vX.Y.Z`; no default from `VERSION`, generic `RELEASE_TAG` forbidden)
  - `GONIMBUS_DECERNOR_BIN` (absolute non-symlink path to `decernor >= 0.1.9`)
  - `GONIMBUS_EXPECTED_TAG_OBJECT`, `GONIMBUS_EXPECTED_COMMIT` (explicit tag/commit anchor; no `git rev-parse` defaults)
  - `GONIMBUS_PREPUBLISH_RECORD` (optional operator-controlled external path for the retained pre-publication verification record; defaults to `<source_dir>.prepublish.json` beside `<source_dir>.anchor`, created exclusively with `O_CREAT|O_EXCL|O_NOFOLLOW`, mode `0600`)
  - `GONIMBUS_TAG_MESSAGE_DIR`, `GONIMBUS_TAGGER_NAME`, `GONIMBUS_TAGGER_EMAIL`, `GONIMBUS_GPG_HOMEDIR`, `GONIMBUS_PGP_KEY_ID`, `GONIMBUS_GPG_SIGNING_FINGERPRINT`, `GONIMBUS_MINISIGN_KEY`
  - `GONIMBUS_RELEASE_PRERELEASE`, `GONIMBUS_RELEASE_LATEST` (optional explicit overrides; `prerelease=true` and `latest=true` together are rejected)
- **Publisher authority:** Maintainer-only local signing and publication. The GitHub Actions release workflow (`.github/workflows/release.yml`) holds read-only permissions, builds raw platform binaries as workflow artifacts, and never signs, creates, or publishes releases.
- **Immutability and forge attestations:** GitHub immutable releases and tag publish protection are required before tagging (`make release-github-preflight`). Promotion (`scripts/release-publish.sh`) writes a noclobber pre-publication verification record, re-verifies the published tag immediately before promotion, PATCHes the bound numeric draft release ID with explicit `prerelease` and `make_latest` intent, asserts `.draft == false`, `.immutable == true`, `.prerelease`, and `/releases/latest` (when `latest=true`), and reports distinct status lines and exit codes (`0` `COMPLETE`, `1` `NO_ACTION`, `3` `STAGED_UNPUBLISHED`, `4` `PUBLICATION_FAILED`, `5` `PUBLISHED_VERIFICATION_FAILED`, `6` `PUBLICATION_STATE_UNKNOWN`).
- **Clean-room verification (`scripts/release-stage-published.sh`):** Downloads published assets into a clean scratch directory, verifies every asset's size and SHA-256 against **both** GitHub release metadata and the retained pre-publication verification record (rejecting any post-verification replacement set), verifies GitHub release attestations via `gh release verify` and per-asset `gh release verify-asset`, and verifies committed blobs, `decernor` anchors, checksums, and manifest signatures.

## Verification Commands

```bash
# 1. Pre-tag gate
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-preflight

# 2. Tag, push, and locate CI build run
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-tag
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-push-tag
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-find-run

# 3. Stage, create draft, sign, verify, upload provenance, publish
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-download
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-create-draft
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-sign
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-export-keys
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-notes
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-verify-signatures
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-upload-provenance
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-publish

# 4. Clean-room post-publish verification and registry parity
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-stage-published
GONIMBUS_RELEASE_TAG=vX.Y.Z make release-verify-registries
```

## Distribution Surfaces and Order

Downstream distribution surfaces are updated only after `make release-stage-published` exits `0` (`STATUS=COMPLETE`), in order:

1. Go module proxy and checksum database (`github.com/3leaps/gonimbus`)
2. Homebrew tap (`3leaps/homebrew-tap`)
3. Scoop bucket (`3leaps/scoop-bucket`)

## Deliberate Deviations

1. **GPG primary check in `scripts/validate-release-anchors.sh` (PDR-0008 §2.2):** `scripts/validate-release-anchors.sh` retains an isolated `gpg --import` check verifying that `docs/security/release-signing-keys.asc` holds a single primary matching `keys/expected-fingerprints.txt`, in addition to `decernor fingerprint verify` in `scripts/release-verify-committed-anchors.sh`. Retained because OpenPGP signing-subkey selection and verification rely on GPG keyring inspection; `decernor` remains the sole authoritative anchor verifier.
2. **Default pre-publication record path (PDR-0010 §2):** When `GONIMBUS_PREPUBLISH_RECORD` is not set to an external path, `scripts/release-publish.sh` writes `<source_dir>.prepublish.json` beside `<source_dir>.anchor` (typically `dist/release.prepublish.json`, gitignored and never committed). Maintainers may override with an operator-controlled path outside the checkout via `GONIMBUS_PREPUBLISH_RECORD` or `--record`. Both paths enforce `O_CREAT|O_EXCL|O_NOFOLLOW` and mode `0600`.

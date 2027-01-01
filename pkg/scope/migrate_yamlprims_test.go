package scope_test

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/manifest"
	"github.com/3leaps/gonimbus/pkg/scope"
)

// TestPlanMatchPrefixMigration_YAMLPrimsDeterministicEmissionAndPriorProposalCompatibility
// verifies deterministic YAML 1.2.2 Core emission for scope migration proposals:
//  1. Both proposal paths (prefix_list and DiscoveredScopeProposal) emit
//     deterministic 2-space canonical YAML 1.2.2 Core text with a matching
//     ProposedManifestDigest over the exact delivered bytes and round-trip to
//     the identical typed IndexManifest and frozen ProposedScopeHash.
//  2. Prior 4-space yaml.v3 proposal texts remain accepted as already_migrated
//     with the exact same ProposedScopeHash.
func TestPlanMatchPrefixMigration_YAMLPrimsDeterministicEmissionAndPriorProposalCompatibility(t *testing.T) {
	t.Run("prefix_list_proposal_emission_and_prior_proposal_reparse", func(t *testing.T) {
		raw := testManifestYAML(includeLines("cohort-a/**"), "")
		plan, err := scope.PlanMatchPrefixMigration(raw, scope.PlanOptions{})
		require.NoError(t, err)
		require.Equal(t, scope.ClassificationConvertible, plan.Classification)
		require.NotEmpty(t, plan.ProposedManifestYAML)
		require.True(t, strings.HasSuffix(plan.ProposedManifestYAML, "\n"))

		sum := sha256.Sum256([]byte(plan.ProposedManifestYAML))
		require.Equal(t, hex.EncodeToString(sum[:]), plan.ProposedManifestDigest)

		// Deterministic across repeated runs.
		planAgain, err := scope.PlanMatchPrefixMigration(raw, scope.PlanOptions{})
		require.NoError(t, err)
		require.Equal(t, plan.ProposedManifestYAML, planAgain.ProposedManifestYAML)
		require.Equal(t, plan.ProposedManifestDigest, planAgain.ProposedManifestDigest)

		// Prior 4-space yaml.v3 proposal output continues to reparse to identical typed scope and frozen scope hash.
		const priorEmitted = "version: \"1.0\"\nconnection:\n    provider: s3\n    bucket: example-bucket\n    base_uri: s3://example-bucket/data/\n    region: us-east-1\nidentity:\n    storage_provider: aws_s3\n    cloud_provider: aws\n    region_kind: aws\n    region: us-east-1\nbuild:\n    source: crawl\n    scope:\n        type: prefix_list\n        prefixes:\n            - cohort-a/\n    match:\n        includes:\n            - '**'\n    crawl:\n        concurrency: 4\n        progress_every: 1000\n"
		mNew, err := manifest.LoadIndexManifestFromBytes([]byte(plan.ProposedManifestYAML), "new.yaml")
		require.NoError(t, err)
		mPrior, err := manifest.LoadIndexManifestFromBytes([]byte(priorEmitted), "prior.yaml")
		require.NoError(t, err)
		require.Equal(t, mPrior, mNew)

		recheckPrior, err := scope.PlanMatchPrefixMigration([]byte(priorEmitted), scope.PlanOptions{})
		require.NoError(t, err)
		require.Equal(t, scope.ClassificationAlreadyMigrated, recheckPrior.Classification)
		require.Equal(t, plan.ProposedScopeHash, recheckPrior.ProposedScopeHash)
	})

	t.Run("discovered_date_partitions_proposal_emission_and_prior_proposal_reparse", func(t *testing.T) {
		dateRaw := testManifestYAML(includeLines("region=*/year=2026/month=09/**"), "")
		plan, err := scope.PlanMatchPrefixMigration(dateRaw, scope.PlanOptions{})
		require.NoError(t, err)
		require.NotNil(t, plan.DiscoveredScopeProposal)
		prop := plan.DiscoveredScopeProposal
		require.NotEmpty(t, prop.ProposedManifestYAML)

		sum := sha256.Sum256([]byte(prop.ProposedManifestYAML))
		require.Equal(t, hex.EncodeToString(sum[:]), prop.ProposedManifestDigest)

		const priorDiscovered = "version: \"1.0\"\nconnection:\n    provider: s3\n    bucket: example-bucket\n    base_uri: s3://example-bucket/data/\n    region: us-east-1\nidentity:\n    storage_provider: aws_s3\n    cloud_provider: aws\n    region_kind: aws\n    region: us-east-1\nbuild:\n    source: crawl\n    scope:\n        type: date_partitions\n        discover:\n            segments:\n                - index: 0\n                  glob_allow:\n                    - region=*\n        date:\n            segment_index: 1\n            format: year=2006/month=01\n            range:\n                after: \"2026-09-01\"\n                before: \"2026-10-01\"\n    match:\n        includes:\n            - '**'\n    crawl:\n        concurrency: 4\n        progress_every: 1000\n"
		mNew, err := manifest.LoadIndexManifestFromBytes([]byte(prop.ProposedManifestYAML), "new.yaml")
		require.NoError(t, err)
		mPrior, err := manifest.LoadIndexManifestFromBytes([]byte(priorDiscovered), "prior.yaml")
		require.NoError(t, err)
		require.Equal(t, mPrior, mNew)

		hashPrior, err := scope.HashConfig(mPrior.Build.Scope)
		require.NoError(t, err)
		require.Equal(t, hashPrior, prop.ProposedScopeHash)
	})
}

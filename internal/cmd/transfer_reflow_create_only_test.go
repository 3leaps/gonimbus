package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
	providerfile "github.com/3leaps/gonimbus/pkg/provider/file"
	"github.com/3leaps/gonimbus/pkg/provider/s3"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/reflowstate"
)

func decodeJSONLines[T any](t *testing.T, stdout, recordType string) []T {
	t.Helper()
	var out []T
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var env testRecordEnvelope
		require.NoError(t, json.Unmarshal([]byte(line), &env))
		if env.Type != recordType {
			continue
		}
		var item T
		require.NoError(t, json.Unmarshal(env.Data, &item))
		out = append(out, item)
	}
	return out
}

func decodeOperationErrorRecord(t *testing.T, stdout string) *opcheckpoint.ErrorRecord {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var env struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			continue
		}
		if env.Type != opcheckpoint.ErrorRecordType {
			continue
		}
		var rec opcheckpoint.ErrorRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		return &rec
	}
	return nil
}

func TestTransferReflow_RequireCreateOnlyContradictoryOptionsRefused(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{
			name: "with --overwrite",
			args: []string{"--stdin", "--dest", "s3://dest-bucket/data/", "--require-create-only", "--overwrite"},
		},
		{
			name: "with --on-collision=overwrite",
			args: []string{"--stdin", "--dest", "s3://dest-bucket/data/", "--require-create-only", "--on-collision", "overwrite", "--overwrite"},
		},
		{
			name: "with --on-collision=overwrite-if-source-newer",
			args: []string{"--stdin", "--dest", "s3://dest-bucket/data/", "--require-create-only", "--on-collision", "overwrite-if-source-newer"},
		},
		{
			name: "with --on-collision=quarantine",
			args: []string{"--stdin", "--dest", "s3://dest-bucket/data/", "--require-create-only", "--on-collision", "quarantine", "--collision-quarantine-prefix", "_conflict"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withTransferReflowTestState(t)
			_, err := runTransferReflowRawStdin(t, "", tc.args...)
			require.Error(t, err)
			require.Contains(t, err.Error(), "--require-create-only")
		})
	}
}

func TestTransferReflowDualPath_RequireCreateOnlyHonoredAndSidecars(t *testing.T) {
	engine, pool := runReflowCollisionDualPath(t, nil,
		"--require-create-only",
		"--provenance", "sidecar",
		"--provenance-sidecar-root", "s3://dest-bucket/prov/",
	)
	require.NoError(t, engine.err)
	require.NoError(t, pool.err)

	for _, arm := range []struct {
		name string
		res  collisionDualPathArm
	}{
		{name: "engine", res: engine},
		{name: "cli-pool", res: pool},
	} {
		t.Run(arm.name, func(t *testing.T) {
			require.Empty(t, arm.res.dst.putCalls, "%s must issue zero unconditional PUTs", arm.name)
			require.Equal(t, []byte("payload"), arm.res.dst.mustObject("data/source/file.xml"))
			require.NotEmpty(t, arm.res.dst.mustObject("prov/source/file.xml.gnb.json"))

			var sawDestProbe, sawSidecarProbe bool
			for _, k := range arm.res.dst.conditionalPutCalls {
				if strings.HasPrefix(k, "data/.gonimbus-preflight/") {
					sawDestProbe = true
				}
				if strings.HasPrefix(k, "prov/.gonimbus-preflight/") {
					sawSidecarProbe = true
				}
			}
			require.True(t, sawDestProbe, "%s must probe destination prefix", arm.name)
			require.True(t, sawSidecarProbe, "%s must probe distinct sidecar prefix", arm.name)

			runs := decodeJSONLines[reflowpkg.RunRecord](t, arm.res.stdout, reflowpkg.RunRecordType)
			require.Len(t, runs, 1)
			require.True(t, runs[0].CreateOnlyRequested)
			require.NotNil(t, runs[0].CreateOnlyVerified)
			require.True(t, *runs[0].CreateOnlyVerified)

			summaries := decodeJSONLines[reflowpkg.SummaryRecord](t, arm.res.stdout, reflowpkg.SummaryRecordType)
			require.Len(t, summaries, 1)
			require.True(t, summaries[0].CreateOnlyRequested)
			require.NotNil(t, summaries[0].CreateOnlyVerified)
			require.True(t, *summaries[0].CreateOnlyVerified)
			require.False(t, summaries[0].FallbackActive)
		})
	}
}

func TestTransferReflowDualPath_RequireCreateOnlyRefusals(t *testing.T) {
	t.Run("not honored refuses before any write and keeps cleanup warning visible", func(t *testing.T) {
		seed := func(dst *reflowMemoryProvider) {
			dst.ignoreIfAbsent = true
			dst.deleteErr = &provider.ProviderError{Op: "DeleteObject", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied}
		}
		engine, pool := runReflowCollisionDualPath(t, seed, "--require-create-only")
		require.Error(t, engine.err)
		require.Error(t, pool.err)

		for _, arm := range []struct {
			name string
			res  collisionDualPathArm
		}{
			{name: "engine", res: engine},
			{name: "cli-pool", res: pool},
		} {
			require.Empty(t, arm.res.dst.putCalls, "%s must issue zero unconditional PUTs", arm.name)
			_, wroteUser := arm.res.dst.objects["data/source/file.xml"]
			require.False(t, wroteUser, "%s must not write any user key on refusal", arm.name)

			opErr := decodeOperationErrorRecord(t, arm.res.stdout)
			require.NotNil(t, opErr, "%s must emit gonimbus.operation.error.v1 on refusal", arm.name)
			require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
			require.Equal(t, "create_only_not_honored", opErr.Data.Cause.Reason)

			warnings := decodeJSONLines[reflowpkg.Warning](t, arm.res.stdout, reflowpkg.WarningRecordType)
			require.Len(t, warnings, 1, "%s must still emit cleanup warning before refusal", arm.name)
			require.Equal(t, reflowpkg.IfAbsentProbeCleanupFailedWarningCode, warnings[0].Code)
		}
	})

	t.Run("probe credential error preserves CREDENTIALS_EXPIRED in operation.error.v1", func(t *testing.T) {
		seed := func(dst *reflowMemoryProvider) {
			dst.probePutErr = provider.ErrCredentialsExpired
		}
		engine, pool := runReflowCollisionDualPath(t, seed, "--require-create-only")
		require.Error(t, engine.err)
		require.Error(t, pool.err)

		for _, arm := range []struct {
			name string
			res  collisionDualPathArm
		}{
			{name: "engine", res: engine},
			{name: "cli-pool", res: pool},
		} {
			_, wroteUser := arm.res.dst.objects["data/source/file.xml"]
			require.False(t, wroteUser, "%s must not write any user key on credential failure", arm.name)
			opErr := decodeOperationErrorRecord(t, arm.res.stdout)
			require.NotNil(t, opErr, "%s must emit operation.error.v1", arm.name)
			require.Equal(t, output.ErrCodeCredentialsExpired, opErr.Data.Cause.Code)
			require.Equal(t, "credentials_expired", opErr.Data.Cause.Reason)
			require.Equal(t, opcheckpoint.ErrorClassCredentialsRefreshFailed, opErr.Data.ErrorClass)
		}
	})

	t.Run("probe access denied preserves ACCESS_DENIED and omits bucket/key from error records", func(t *testing.T) {
		seed := func(dst *reflowMemoryProvider) {
			dst.probePutErr = &provider.ProviderError{
				Op:       "PutObjectConditional",
				Provider: provider.ProviderS3,
				Bucket:   "synthetic-secret-bucket",
				Key:      "data/.gonimbus-preflight/ifabsent-secret",
				Err:      provider.ErrAccessDenied,
			}
		}
		engine, pool := runReflowCollisionDualPath(t, seed, "--require-create-only")
		require.Error(t, engine.err)
		require.Error(t, pool.err)

		for _, arm := range []struct {
			name string
			res  collisionDualPathArm
		}{
			{name: "engine", res: engine},
			{name: "cli-pool", res: pool},
		} {
			require.NotContains(t, arm.res.stdout, "synthetic-secret-bucket", "%s must not leak bucket name", arm.name)
			require.NotContains(t, arm.res.stdout, "ifabsent-secret", "%s must not leak probe key", arm.name)
			opErr := decodeOperationErrorRecord(t, arm.res.stdout)
			require.NotNil(t, opErr)
			require.Equal(t, output.ErrCodeAccessDenied, opErr.Data.Cause.Code)
			require.Equal(t, "access_denied", opErr.Data.Cause.Reason)
		}
	})

	t.Run("separate sidecar root not honored refuses before any user write", func(t *testing.T) {
		seed := func(dst *reflowMemoryProvider) {
			dst.ignoreIfAbsentPrefix = "prov/.gonimbus-preflight/"
		}
		engine, pool := runReflowCollisionDualPath(t, seed,
			"--require-create-only",
			"--provenance", "sidecar",
			"--provenance-sidecar-root", "s3://dest-bucket/prov/",
		)
		require.Error(t, engine.err)
		require.Error(t, pool.err)

		for _, arm := range []struct {
			name string
			res  collisionDualPathArm
		}{
			{name: "engine", res: engine},
			{name: "cli-pool", res: pool},
		} {
			_, wroteUser := arm.res.dst.objects["data/source/file.xml"]
			require.False(t, wroteUser, "%s must refuse before writing any user key", arm.name)
			opErr := decodeOperationErrorRecord(t, arm.res.stdout)
			require.NotNil(t, opErr)
			require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
			require.Equal(t, "create_only_not_honored", opErr.Data.Cause.Reason)
		}
	})
}

func TestTransferReflowDualPath_RequireCreateOnlySidecarCompareRules(t *testing.T) {
	for _, policy := range []string{"warn", "fail"} {
		t.Run("different existing sidecar fails closed under "+policy, func(t *testing.T) {
			priorSidecar := []byte(`{"schema":"gonimbus.provenance.v1","prior":true}` + "\n")
			seed := func(dst *reflowMemoryProvider) {
				dst.putFixture("data/source/file.xml.gnb.json", string(priorSidecar), "sidecar-etag", time.Time{})
			}
			engine, pool := runReflowCollisionDualPath(t, seed,
				"--require-create-only",
				"--provenance", "sidecar",
				"--provenance-on-write-error", policy,
			)
			require.Error(t, engine.err)
			require.Error(t, pool.err)

			for _, arm := range []struct {
				name string
				res  collisionDualPathArm
			}{
				{name: "engine", res: engine},
				{name: "cli-pool", res: pool},
			} {
				require.Equal(t, []byte("payload"), arm.res.dst.mustObject("data/source/file.xml"), "%s must keep landed object intact", arm.name)
				require.Equal(t, priorSidecar, arm.res.dst.mustObject("data/source/file.xml.gnb.json"), "%s must never replace existing sidecar", arm.name)
				rec := soleTerminalReflowRecord(t, arm.res.stdout)
				require.Equal(t, "failed", rec.Status)
				require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, rec.Reason)
			}
		})

		t.Run("unreadable existing sidecar fails closed under "+policy, func(t *testing.T) {
			seed := func(dst *reflowMemoryProvider) {
				dst.putFixture("data/source/file.xml.gnb.json", `{"prior":true}`+"\n", "sidecar-etag", time.Time{})
				dst.getErrByKey = map[string]error{"data/source/file.xml.gnb.json": provider.ErrAccessDenied}
			}
			engine, pool := runReflowCollisionDualPath(t, seed,
				"--require-create-only",
				"--provenance", "sidecar",
				"--provenance-on-write-error", policy,
			)
			require.Error(t, engine.err)
			require.Error(t, pool.err)

			for _, arm := range []struct {
				name string
				res  collisionDualPathArm
			}{
				{name: "engine", res: engine},
				{name: "cli-pool", res: pool},
			} {
				rec := soleTerminalReflowRecord(t, arm.res.stdout)
				require.Equal(t, "failed", rec.Status)
				require.Equal(t, reflowpkg.ProvenanceSidecarCompareFailedReason, rec.Reason)
			}
		})
	}

	t.Run("lost reply with identical frozen sidecar completes on both paths", func(t *testing.T) {
		seed := func(dst *reflowMemoryProvider) {
			dst.lostReplyOnKey = map[string]bool{"data/source/file.xml.gnb.json": true}
		}
		engine, pool := runReflowCollisionDualPath(t, seed,
			"--require-create-only",
			"--run-id", "run-fixed-ident",
			"--provenance", "sidecar",
			"--provenance-on-write-error", "fail",
		)
		require.NoError(t, engine.err)
		require.NoError(t, pool.err)

		for _, arm := range []struct {
			name string
			res  collisionDualPathArm
		}{
			{name: "engine", res: engine},
			{name: "cli-pool", res: pool},
		} {
			require.Empty(t, arm.res.dst.putCalls)
			require.NotEmpty(t, arm.res.dst.mustObject("data/source/file.xml.gnb.json"))
			rec := soleTerminalReflowRecord(t, arm.res.stdout)
			require.Equal(t, "complete", rec.Status)
		}
	})
}

func TestTransferReflow_RequireCreateOnlyDryRunAndFileDestination(t *testing.T) {
	t.Run("dry-run reports requested=true verified=false", func(t *testing.T) {
		env := newFlagProbeEnv(t)
		stdout, err := env.run(t, "--require-create-only", "--dry-run")
		require.NoError(t, err)

		runs := decodeJSONLines[reflowpkg.RunRecord](t, stdout, reflowpkg.RunRecordType)
		require.Len(t, runs, 1)
		require.True(t, runs[0].CreateOnlyRequested)
		require.NotNil(t, runs[0].CreateOnlyVerified)
		require.False(t, *runs[0].CreateOnlyVerified)

		summaries := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
		require.Len(t, summaries, 1)
		require.True(t, summaries[0].CreateOnlyRequested)
		require.NotNil(t, summaries[0].CreateOnlyVerified)
		require.False(t, *summaries[0].CreateOnlyVerified)
		require.Equal(t, string(preflight.IfAbsentProbeInconclusive), summaries[0].DestIfAbsentProbeStatus)
	})

	t.Run("file destination is refused under --require-create-only before any write", func(t *testing.T) {
		withTransferReflowTestState(t)
		srcDir := t.TempDir()
		destDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(srcDir, "item.txt"), []byte("local-data"), 0o600))

		stdout, err := runTransferReflowRawStdin(t, "",
			fileURI(srcDir)+"/",
			"--dest", fileURI(destDir)+"/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--require-create-only",
		)
		require.Error(t, err)
		_, statErr := os.Stat(filepath.Join(destDir, "item.txt"))
		require.True(t, os.IsNotExist(statErr), "refused file destination must not write any user file")
		opErr := decodeOperationErrorRecord(t, stdout)
		require.NotNil(t, opErr)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
		require.Equal(t, "create_only_unsupported", opErr.Data.Cause.Reason)
	})
}

func TestTransferReflow_RequireCreateOnlyCheckpointAndResume(t *testing.T) {
	t.Run("legacy checkpoint fingerprint unchanged when require_create_only is false", func(t *testing.T) {
		cfg := transferReflowCheckpointConfig{
			SourceURI:               "s3://src/data/",
			Dest:                    "s3://dst/out/",
			RewriteFrom:             "{key}",
			RewriteTo:               "{key}",
			Parallel:                4,
			CheckpointPath:          "/tmp/cp.db",
			OnCollision:             reflowCollisionSkip,
			Provenance:              provenanceModeNone,
			MetadataPolicy:          metadataPolicyClear,
			MetadataOnMissingSource: metadataMissingSkip,
			MetadataSidecarSuffix:   providerfile.DefaultMetadataSidecarSuffix,
			Symlinks:                reflowSymlinkSkip,
			Hidden:                  reflowHiddenSkip,
			OnSourceFailure:         reflowSourceFailSkip,
		}
		raw, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.NotContains(t, string(raw), "require_create_only", "false require_create_only must be omitted for legacy fingerprint compatibility")

		cfgTrue := cfg
		cfgTrue.RequireCreateOnly = true
		fpFalse, err := checkpointFingerprint(cfg)
		require.NoError(t, err)
		fpTrue, err := checkpointFingerprint(cfgTrue)
		require.NoError(t, err)
		require.NotEqual(t, fpFalse, fpTrue, "enabling require_create_only must change the checkpoint fingerprint")
	})

	t.Run("explicit --resume rejects downgrade without --require-create-only and re-probes on valid resume", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "reflow.db")
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()

		// Initial create-only run records fingerprint in checkpoint.
		_, _, err := runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--require-create-only",
		)
		require.NoError(t, err)

		// Downgrade attempt: --resume without --require-create-only must fail with identity mismatch.
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
		)
		require.Error(t, err)
		require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)

		// Capability loss on valid resume: destination stops honoring If-Absent -> re-probe refuses!
		dstLost := newReflowMemoryProvider()
		dstLost.ignoreIfAbsent = true
		src2 := newReflowMemoryProvider()
		src2.putFixture("source/file2.xml", "payload-v2", "etag-2", time.Time{})
		_, _, err = runTransferReflowWithProviderFactory(t, src2, dstLost, reflowInputLine("source/file2.xml", "etag-2", int64(len("payload-v2")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
			"--require-create-only",
		)
		require.Error(t, err)
		_, wrote := dstLost.objects["data/source/file2.xml"]
		require.False(t, wrote, "capability loss on resume must refuse before any write")
	})

	t.Run("upgrading legacy item-only checkpoint on --resume --require-create-only persists identity and blocks later downgrade", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "legacy-upgrade.db")
		// Seed a legacy item-only checkpoint with no operation fingerprint recorded.
		legacyState, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		require.NoError(t, legacyState.Close())

		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()

		// Resume the legacy checkpoint with --require-create-only -> succeeds and records identity.
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
			"--require-create-only",
		)
		require.NoError(t, err)

		// Subsequent --resume without --require-create-only must now be rejected as a downgrade.
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
		)
		require.Error(t, err)
		require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
	})

	t.Run("legacy opt-out checkpoint with persisted fingerprint still allows --resume --dry-run and --parallel changes", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "legacy-optout.db")
		legacyState, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		// Simulate a prior non-create-only run that persisted an opcheckpoint fingerprint.
		require.NoError(t, legacyState.SetOperationCheckpointIdentity(context.Background(), operationTransferReflow, "prior-non-create-only-fp"))
		require.NoError(t, legacyState.Close())

		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()

		// Preview with --resume --dry-run must succeed (opt-out behavior preserved).
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
			"--dry-run",
		)
		require.NoError(t, err)

		// Resuming with a different --parallel must also succeed on a non-create-only checkpoint.
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "2",
			"--checkpoint", cpPath,
			"--resume",
		)
		require.NoError(t, err)
	})

	t.Run("automatic --resume-run restores --require-create-only", func(t *testing.T) {
		withTransferReflowTestState(t)
		cpPath := filepath.Join(t.TempDir(), "resume-run.db")
		cfg := transferReflowCheckpointConfig{
			SourceURI:               "s3://src/data/",
			Dest:                    "s3://dst/out/",
			RewriteFrom:             "{key}",
			RewriteTo:               "{key}",
			Parallel:                1,
			RequireCreateOnly:       true,
			CheckpointPath:          cpPath,
			OnCollision:             reflowCollisionSkip,
			Provenance:              provenanceModeNone,
			MetadataPolicy:          metadataPolicyClear,
			MetadataOnMissingSource: metadataMissingSkip,
			MetadataSidecarSuffix:   providerfile.DefaultMetadataSidecarSuffix,
			Symlinks:                reflowSymlinkSkip,
			Hidden:                  reflowHiddenSkip,
			OnSourceFailure:         reflowSourceFailSkip,
		}
		state, err := newReflowStateStore(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		fp, err := checkpointFingerprint(cfg)
		require.NoError(t, err)
		require.NoError(t, state.SetOperationCheckpointIdentity(context.Background(), operationTransferReflow, fp))
		require.NoError(t, state.Close())

		cmd := newTransferReflowTestCommand()
		require.NoError(t, applyTransferReflowCheckpointConfig(cmd, cfg))
		require.True(t, reflowRequireCreateOnly, "applyTransferReflowCheckpointConfig must restore --require-create-only")

		// Verify --resume-run identity validation rejects flipping RequireCreateOnly.
		state2, err := newReflowStateStore(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		defer func() { _ = state2.Close() }()
		flipped := cfg
		flipped.RequireCreateOnly = false
		_, err = validateTransferReflowCheckpointIdentity(context.Background(), nil, state2, &opcheckpoint.Envelope{
			RunID:             "run-1",
			Operation:         operationTransferReflow,
			ConfigFingerprint: fp,
		}, flipped)
		require.Error(t, err)
		require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
	})
}

func TestTransferReflow_RequireCreateOnlyLateWriterRaceNeverReplacesWinner(t *testing.T) {
	// Attempt A (delayed) publishes first into an empty key; attempt B then runs
	// with different content and must never replace A's published bytes.
	dst := newReflowMemoryProvider()
	srcA := newReflowMemoryProvider()
	srcA.putFixture("source/item.dat", "attempt-A-bytes", "etag-A", time.Time{})
	srcB := newReflowMemoryProvider()
	srcB.putFixture("source/item.dat", "attempt-B-bytes", "etag-B", time.Time{})

	// Attempt A wins the empty key.
	_, _, err := runTransferReflowWithProviderFactory(t, srcA, dst, reflowInputLine("source/item.dat", "etag-A", int64(len("attempt-A-bytes")), "", ""),
		"--stdin",
		"--dest", "s3://dest-bucket/data/",
		"--rewrite-from", "{key}",
		"--rewrite-to", "{key}",
		"--parallel", "1",
		"--require-create-only",
	)
	require.NoError(t, err)
	require.Equal(t, []byte("attempt-A-bytes"), dst.mustObject("data/source/item.dat"))

	// Attempt B arrives with conflicting content and must fail without replacing A.
	stdoutB, _, errB := runTransferReflowWithProviderFactory(t, srcB, dst, reflowInputLine("source/item.dat", "etag-B", int64(len("attempt-B-bytes")), "", ""),
		"--stdin",
		"--dest", "s3://dest-bucket/data/",
		"--rewrite-from", "{key}",
		"--rewrite-to", "{key}",
		"--parallel", "1",
		"--require-create-only",
	)
	require.Error(t, errB)
	require.Equal(t, []byte("attempt-A-bytes"), dst.mustObject("data/source/item.dat"), "attempt B must never replace attempt A's published object")
	recB := soleTerminalReflowRecord(t, stdoutB)
	require.Equal(t, "failed", recB.Status)
	require.Equal(t, "collision.exists.conflict", recB.Reason)
	require.Empty(t, dst.putCalls, "zero unconditional PUTs across both attempts")
}

func TestTransferReflow_RequireCreateOnlyDoubleSlashPrefixNegativeControl(t *testing.T) {
	// Non-canonical double-slash prefixes on either mirrored sidecar root or
	// destination must be refused before any probe or write under
	// --require-create-only, while legacy opt-out key builders stay unchanged.
	t.Run("non-canonical mirrored sidecar prefix refuses before probe or write", func(t *testing.T) {
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		dst.ignoreIfAbsentFn = func(key string) bool {
			if strings.HasPrefix(key, "data/") || strings.HasPrefix(key, "prov//") {
				return false
			}
			return true
		}
		dst.putFixture("prov/source/file.xml.gnb.json", `{"existing":"protected"}`, "etag-sc", time.Time{})

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--provenance-sidecar-root", "s3://dest-bucket/prov//",
			"--require-create-only",
		)
		require.Error(t, err)
		_, wroteUser := dst.objects["data/source/file.xml"]
		require.False(t, wroteUser, "refused run must not write any user object")
		require.Equal(t, []byte(`{"existing":"protected"}`), dst.mustObject("prov/source/file.xml.gnb.json"))
		require.Empty(t, dst.conditionalPutCalls, "non-canonical sidecar prefix must refuse before probing")
		opErr := decodeOperationErrorRecord(t, stdout)
		require.NotNil(t, opErr)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
		require.Equal(t, "create_only_noncanonical_prefix", opErr.Data.Cause.Reason)
	})

	t.Run("non-canonical destination prefix refuses before probe or write", func(t *testing.T) {
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		dst.putFixture("data/source/file.xml", "existing-dest", "etag-d", time.Time{})

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", ""),
			"--stdin",
			"--dest", "s3://dest-bucket/data//",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--require-create-only",
		)
		require.Error(t, err)
		require.Empty(t, dst.conditionalPutCalls, "non-canonical dest prefix must refuse before probing")
		require.Equal(t, []byte("existing-dest"), dst.mustObject("data/source/file.xml"))
		opErr := decodeOperationErrorRecord(t, stdout)
		require.NotNil(t, opErr)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
		require.Equal(t, "create_only_noncanonical_prefix", opErr.Data.Cause.Reason)
	})

	t.Run("opt-out CLI key builders preserve legacy triple-slash mapping", func(t *testing.T) {
		dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Bucket: "dest-bucket", Prefix: "data///"}
		require.Equal(t, "data//item.txt", buildReflowDestKey(dest, "item.txt"))
		prov := provenanceConfig{
			Mode:          provenanceModeSidecar,
			Suffix:        ".gnb.json",
			PlacementMode: provenancePlaceMirror,
			SidecarRoot:   &reflowDestSpec{Provider: string(provider.ProviderS3), Bucket: "dest-bucket", Prefix: "prov///"},
		}
		require.Equal(t, "prov//item.txt.gnb.json", buildProvenanceSidecarKey(prov, dest, "item.txt", "data/item.txt"))
	})
}

func TestTransferReflow_RequireCreateOnlyPoolCoverageAndCheckpointBinding(t *testing.T) {
	// gonimbus.index.object.v1 lines on --stdin route through the command pool (firstRecordFallback).
	bareStdin := reflowIndexObjectInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "2026-01-15T20:53:44Z") + "\n"

	t.Run("refused --resume --require-create-only does NOT rebind checkpoint (engine and pool)", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			stdin string
		}{
			{"engine", reflowInputLine("source/file.xml", "etag-1", int64(len("payload-v1")), "", "")},
			{"cli-pool", bareStdin},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cpPath := filepath.Join(t.TempDir(), "refused-rebind.db")
				legacyState, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
				require.NoError(t, err)
				require.NoError(t, legacyState.Close())

				src := newReflowMemoryProvider()
				src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
				dstRefuse := newReflowMemoryProvider()
				dstRefuse.ignoreIfAbsent = true

				// Attempt --resume --require-create-only on a non-honoring destination -> refused.
				_, _, err = runTransferReflowWithProviderFactory(t, src, dstRefuse, tc.stdin,
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpPath,
					"--resume",
					"--require-create-only",
				)
				require.Error(t, err)

				// Original --resume without --require-create-only must still succeed!
				dstOK := newReflowMemoryProvider()
				_, _, err = runTransferReflowWithProviderFactory(t, src, dstOK, tc.stdin,
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpPath,
					"--resume",
				)
				require.NoError(t, err, "refused --require-create-only attempt must not rebind legacy checkpoint")
			})
		}
	})

	t.Run("command-pool sidecar on skipped.duplicate uses conditional PUT and fails closed on mismatch", func(t *testing.T) {
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		// Pre-populate identical destination object so the item resolves as skipped.duplicate.
		dst.putFixture("data/source/file.xml", "payload-v1", "etag-1", time.Time{})

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--require-create-only",
		)
		require.NoError(t, err)
		require.Empty(t, dst.putCalls, "command-pool skipped.duplicate sidecar must never issue unconditional PutObject")
		require.Contains(t, dst.conditionalPutCalls, "data/source/file.xml.gnb.json")
		rec := soleTerminalReflowRecord(t, stdout)
		require.Equal(t, "skipped", rec.Status)

		// Second plain re-run into the same sidecar root hits the existing sidecar
		// (different run.ts -> bytes differ) and must fail closed under warn!
		priorSidecar := append([]byte(nil), dst.mustObject("data/source/file.xml.gnb.json")...)
		time.Sleep(5 * time.Millisecond)
		stdout2, _, err2 := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--provenance-on-write-error", "warn",
			"--require-create-only",
		)
		require.Error(t, err2)
		rec2 := soleTerminalReflowRecord(t, stdout2)
		require.Equal(t, "failed", rec2.Status)
		require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, rec2.Reason)
		require.Equal(t, priorSidecar, dst.mustObject("data/source/file.xml.gnb.json"), "existing sidecar must remain untouched")
	})

	t.Run("command-pool dry-run emits create_only_requested=true and create_only_verified=false", func(t *testing.T) {
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--dry-run",
			"--require-create-only",
		)
		require.NoError(t, err)
		runs := decodeJSONLines[reflowpkg.RunRecord](t, stdout, reflowpkg.RunRecordType)
		require.Len(t, runs, 1)
		require.True(t, runs[0].CreateOnlyRequested)
		require.NotNil(t, runs[0].CreateOnlyVerified)
		require.False(t, *runs[0].CreateOnlyVerified)

		summaries := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
		require.Len(t, summaries, 1)
		require.True(t, summaries[0].CreateOnlyRequested)
		require.NotNil(t, summaries[0].CreateOnlyVerified)
		require.False(t, *summaries[0].CreateOnlyVerified)
		_, wroteUser := dst.objects["data/source/file.xml"]
		require.False(t, wroteUser, "dry-run must never write user objects")
		for _, k := range dst.conditionalPutCalls {
			require.True(t, strings.HasPrefix(k, "data/.gonimbus-preflight/preflight-"), "unexpected conditional PUT during dry-run: %s", k)
		}
		require.Empty(t, dst.putCalls)
	})

	t.Run("command-pool non-canonical dest and sidecar prefixes refuse before probing", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			args []string
		}{
			{
				name: "dest double slash",
				args: []string{"--stdin", "--dest", "s3://dest-bucket/data//", "--rewrite-from", "{key}", "--rewrite-to", "{key}", "--parallel", "1", "--require-create-only"},
			},
			{
				name: "sidecar double slash",
				args: []string{"--stdin", "--dest", "s3://dest-bucket/data/", "--rewrite-from", "{key}", "--rewrite-to", "{key}", "--parallel", "1", "--provenance", "sidecar", "--provenance-sidecar-root", "s3://dest-bucket/prov//", "--require-create-only"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				src := newReflowMemoryProvider()
				src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
				dst := newReflowMemoryProvider()

				stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin, tc.args...)
				require.Error(t, err)
				require.Empty(t, dst.conditionalPutCalls)
				opErr := decodeOperationErrorRecord(t, stdout)
				require.NotNil(t, opErr)
				require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
				require.Equal(t, "create_only_noncanonical_prefix", opErr.Data.Cause.Reason)
			})
		}
	})

	t.Run("command-pool sidecar root cleanup failure emits warning with root=sidecar before refusal", func(t *testing.T) {
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		dst.ignoreIfAbsentPrefix = "prov/.gonimbus-preflight/"
		dst.failDelete = true
		dst.deleteErr = &provider.ProviderError{Op: "DeleteObject", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied}

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--provenance-sidecar-root", "s3://dest-bucket/prov/",
			"--require-create-only",
		)
		require.Error(t, err)
		warnings := decodeJSONLines[reflowpkg.Warning](t, stdout, reflowpkg.WarningRecordType)
		var sawSidecarCleanup bool
		for _, w := range warnings {
			if w.Code == reflowpkg.IfAbsentProbeCleanupFailedWarningCode && w.Details["root"] == "sidecar" {
				sawSidecarCleanup = true
			}
		}
		require.True(t, sawSidecarCleanup, "expected sidecar cleanup warning carrying root=sidecar")
	})

	t.Run("CLI refuses file mirrored sidecar root under --require-create-only", func(t *testing.T) {
		srcDir := t.TempDir()
		destDir := t.TempDir()
		mirrorDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(srcDir, "item.txt"), []byte("local-data"), 0o600))

		stdout, err := runTransferReflowRawStdin(t, "",
			fileURI(srcDir)+"/",
			"--dest", fileURI(destDir)+"/",
			"--provenance", "sidecar",
			"--provenance-sidecar-root", fileURI(mirrorDir)+"/",
			"--rewrite-from", "{key}",
			"--rewrite-to", "{key}",
			"--require-create-only",
		)
		require.Error(t, err)
		opErr := decodeOperationErrorRecord(t, stdout)
		require.NotNil(t, opErr)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
		require.Equal(t, "create_only_unsupported", opErr.Data.Cause.Reason)
	})

	t.Run("legacy SQLite checkpoint without require_create_only column migrates cleanly", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "legacy-schema.db")
		// Open, drop/recreate reflow_meta without require_create_only to simulate a
		// pre-v0.6.3 database, then reopen via reflowstate.Open.
		s1, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		require.NoError(t, s1.Close())

		db, err := sql.Open("sqlite", cpPath)
		require.NoError(t, err)
		_, err = db.Exec(`
			CREATE TABLE reflow_meta_old (
				id INTEGER PRIMARY KEY CHECK (id = 1),
				schema_version INTEGER NOT NULL,
				created_at TEXT NOT NULL,
				source_provider TEXT,
				source_bucket TEXT,
				source_root TEXT,
				source_uri TEXT,
				opcheckpoint_operation TEXT,
				opcheckpoint_config_fingerprint TEXT
			);
			INSERT INTO reflow_meta_old (id, schema_version, created_at) SELECT id, schema_version, created_at FROM reflow_meta;
			DROP TABLE reflow_meta;
			ALTER TABLE reflow_meta_old RENAME TO reflow_meta;
		`)
		require.NoError(t, err)
		require.NoError(t, db.Close())

		s2, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		defer func() { _ = s2.Close() }()
		got, err := s2.RequireCreateOnly(context.Background())
		require.NoError(t, err)
		require.False(t, got, "migrated legacy checkpoint must default require_create_only to false")
		require.NoError(t, s2.SetRequireCreateOnly(context.Background(), true))
		got, err = s2.RequireCreateOnly(context.Background())
		require.NoError(t, err)
		require.True(t, got)
	})

	t.Run("command-pool verified create-only run binds checkpoint and refuses subsequent downgrade resume", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "pool-bind.db")
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()

		_, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--require-create-only",
		)
		require.NoError(t, err)

		// Resuming that checkpoint without --require-create-only must be refused.
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--resume",
		)
		require.Error(t, err)
		require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
	})

	t.Run("command-pool capability gate refuses unsupported destination and distinct sidecar roots", func(t *testing.T) {
		// Destination root lacks ConditionalPutter/IfAbsent -> refused on root=destination.
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		noCondDst := &poolNoConditionalProvider{inner: newReflowMemoryProvider()}

		stdoutDst, _, errDst := runTransferReflowWithCustomDestProvider(t, src, noCondDst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--require-create-only",
		)
		require.Error(t, errDst)
		opErrDst := decodeOperationErrorRecord(t, stdoutDst)
		require.NotNil(t, opErrDst)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErrDst.Data.Cause.Code)
		require.Equal(t, "create_only_unsupported", opErrDst.Data.Cause.Reason)
		require.Empty(t, noCondDst.inner.conditionalPutCalls)

		// Sibling sidecar (no --provenance-sidecar-root) on destination lacking
		// ObjectGetter -> refused on root=destination before any probe or write.
		noGetSiblingDst := &poolNoObjectGetterProvider{inner: newReflowMemoryProvider()}
		stdoutSib, _, errSib := runTransferReflowWithCustomDestProvider(t, src, noGetSiblingDst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--require-create-only",
		)
		require.Error(t, errSib)
		opErrSib := decodeOperationErrorRecord(t, stdoutSib)
		require.NotNil(t, opErrSib)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErrSib.Data.Cause.Code)
		require.Equal(t, "create_only_unsupported", opErrSib.Data.Cause.Reason)
		require.Contains(t, stdoutSib, `"root":"destination"`)
		require.Empty(t, noGetSiblingDst.inner.conditionalPutCalls, "sibling sidecar ObjectGetter gate must fail before live probe")

		// Distinct mirrored sidecar root lacks ObjectGetter -> destination check
		// passes, sidecar root capability check refuses with root=sidecar.
		noGetDst := &poolNoObjectGetterProvider{inner: newReflowMemoryProvider()}
		stdoutSC, _, errSC := runTransferReflowWithCustomDestProvider(t, src, noGetDst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--provenance", "sidecar",
			"--provenance-sidecar-root", "s3://dest-bucket/prov/",
			"--require-create-only",
		)
		require.Error(t, errSC)
		opErrSC := decodeOperationErrorRecord(t, stdoutSC)
		require.NotNil(t, opErrSC)
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErrSC.Data.Cause.Code)
		require.Equal(t, "create_only_unsupported", opErrSC.Data.Cause.Reason)
		// Verify sidecar root refusal emitted error.v1 with details.root == "sidecar".
		require.Contains(t, stdoutSC, `"root":"sidecar"`)
		_, wroteUser := noGetDst.inner.objects["data/source/file.xml"]
		require.False(t, wroteUser, "sidecar capability refusal must prevent user writes")
	})

	t.Run("opt-in on resume refused when unbound checkpoint has complete or skipped items across pool and engine", func(t *testing.T) {
		envelopeStdin := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/source/file.xml","source_key":"source/file.xml","dest_rel_key":"source/file.xml","source_size_bytes":10}}`

		for _, tc := range []struct {
			name  string
			stdin string
		}{
			{name: "command_pool", stdin: bareStdin},
			{name: "library_engine", stdin: envelopeStdin},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cpPath := filepath.Join(t.TempDir(), tc.name+"-upgrade.db")
				src := newReflowMemoryProvider()
				src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
				dst := newReflowMemoryProvider()

				baseArgs := []string{
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpPath,
				}

				// Step 1: initial run without --require-create-only -> records status=complete.
				_, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, baseArgs...)
				require.NoError(t, err)

				// Step 1b: resume WITH --require-create-only while row is status=complete -> must be refused.
				stdout1b, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, append(append([]string(nil), baseArgs...), "--resume", "--require-create-only")...)
				require.Error(t, err)
				require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
				require.Contains(t, stdout1b, `"checkpoint_identity_mismatch"`)

				// Step 2: ordinary resume without --require-create-only -> rewrites done item to status=skipped.
				_, _, err = runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, append(append([]string(nil), baseArgs...), "--resume")...)
				require.NoError(t, err)

				// Step 3: resume WITH --require-create-only -> must still be refused when rows are now skipped.
				stdout3, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, append(append([]string(nil), baseArgs...), "--resume", "--require-create-only")...)
				require.Error(t, err)
				require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
				require.Contains(t, stdout3, `"checkpoint_identity_mismatch"`)
			})
		}

		// Unbound checkpoint with ZERO completed/skipped items (only a failed row)
		// may still opt into --require-create-only on resume and bind the checkpoint.
		cpZeroDone := filepath.Join(t.TempDir(), "zero-done-optin.db")
		s, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpZeroDone})
		require.NoError(t, err)
		require.NoError(t, s.UpsertItem(context.Background(), reflowstate.UpsertItemParams{
			SourceURI:    "s3://source-bucket/source/file.xml",
			DestURI:      "s3://dest-bucket/data/source/file.xml",
			SourceKey:    "source/file.xml",
			DestKey:      "data/source/file.xml",
			Status:       "failed",
			ErrorCode:    output.ErrCodeTransient,
			ErrorMessage: "prior transient failure",
		}))
		hasDone, err := s.HasDoneItems(context.Background())
		require.NoError(t, err)
		require.False(t, hasDone)
		require.NoError(t, s.Close())

		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpZeroDone,
			"--resume",
			"--require-create-only",
		)
		require.NoError(t, err, "unbound checkpoint with zero done items must allow opting into --require-create-only")

		sAfter, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpZeroDone})
		require.NoError(t, err)
		defer func() { _ = sAfter.Close() }()
		bound, err := sAfter.RequireCreateOnly(context.Background())
		require.NoError(t, err)
		require.True(t, bound)
		hasDoneAfter, err := sAfter.HasDoneItems(context.Background())
		require.NoError(t, err)
		require.True(t, hasDoneAfter)
	})

	t.Run("real require-create-only run writes require_create_only into checkpoint config fingerprint", func(t *testing.T) {
		withTransferReflowTestState(t)

		cpPath := filepath.Join(t.TempDir(), "resumable-co.db")
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Now().UTC())
		dst := newReflowMemoryProvider()
		ctx, cancel := context.WithCancel(context.Background())
		useTransferReflowProviderFactories(t, providerdispatch.Factories{
			S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
				if cfg.Bucket == "source-bucket" {
					return cancelingGetProvider{Provider: src, cancel: cancel}, nil
				}
				return dst, nil
			},
		})

		var stdout bytes.Buffer
		cmd := newTransferReflowTestCommand()
		cmd.SetContext(ctx)
		cmd.SetOut(&stdout)
		cmd.SetArgs([]string{
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--on-source-failure", "fail",
			"--checkpoint", cpPath,
			"--require-create-only",
			"s3://source-bucket/source/file.xml",
		})
		err := cmd.Execute()
		require.Error(t, err)
		opErr := decodeOperationErrorRecord(t, stdout.String())
		require.NotNil(t, opErr)
		require.NotEmpty(t, opErr.Data.RunID)

		opStore, err := openDefaultOperationCheckpointStore(context.Background())
		require.NoError(t, err)
		env, err := opStore.ReadCheckpoint(context.Background(), operationTransferReflow, opErr.Data.RunID)
		require.NoError(t, err)
		var payload transferReflowCheckpointPayload
		require.NoError(t, json.Unmarshal(env.Payload, &payload))
		require.True(t, payload.Config.RequireCreateOnly, "live --require-create-only run must persist require_create_only=true into checkpoint config")
	})

	t.Run("command-pool sidecar 409 exhaustion persists CONDITIONAL_REQUEST_CONFLICT in checkpoint", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "pool-409-ckpt.db")
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := &poolSidecar409Provider{reflowMemoryProvider: newReflowMemoryProvider()}

		stdout, _, err := runTransferReflowWithCustomDestProvider(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--provenance", "sidecar",
			"--provenance-on-write-error", "warn",
			"--require-create-only",
		)
		require.Error(t, err)
		rec := soleTerminalReflowRecord(t, stdout)
		require.Equal(t, "failed", rec.Status)
		require.Equal(t, reflowpkg.ProvenanceSidecarConditionalConflictReason, rec.Reason)

		// Inspect the SQLite checkpoint row error_code directly.
		db, err := sql.Open("sqlite", cpPath)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		var errCode, reason string
		require.NoError(t, db.QueryRow(`SELECT error_code, reason FROM reflow_items WHERE dest_key = 'data/source/file.xml'`).Scan(&errCode, &reason))
		require.Equal(t, reflowpkg.ProvenanceSidecarConditionalConflictReason, reason)
		require.Equal(t, output.ErrCodeConditionalRequestConflict, errCode)

		// Also cover the CLI pool skip-if-duplicate path (pre-existing identical
		// destination object triggers skipped.duplicate sidecar write that hits 409).
		cpDupPath := filepath.Join(t.TempDir(), "pool-dup-409-ckpt.db")
		dstDup := &poolSidecar409Provider{reflowMemoryProvider: newReflowMemoryProvider()}
		dstDup.putFixture("data/source/file.xml", "payload-v1", "etag-1", time.Time{})
		stdoutDup, _, errDup := runTransferReflowWithCustomDestProvider(t, src, dstDup, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpDupPath,
			"--on-collision", "skip-if-duplicate",
			"--provenance", "sidecar",
			"--provenance-on-write-error", "warn",
			"--require-create-only",
		)
		require.Error(t, errDup)
		recDup := soleTerminalReflowRecord(t, stdoutDup)
		require.Equal(t, "failed", recDup.Status)
		require.Equal(t, reflowpkg.ProvenanceSidecarConditionalConflictReason, recDup.Reason)

		dbDup, err := sql.Open("sqlite", cpDupPath)
		require.NoError(t, err)
		defer func() { _ = dbDup.Close() }()
		var dupErrCode, dupReason string
		require.NoError(t, dbDup.QueryRow(`SELECT error_code, reason FROM reflow_items WHERE dest_key = 'data/source/file.xml'`).Scan(&dupErrCode, &dupReason))
		require.Equal(t, reflowpkg.ProvenanceSidecarConditionalConflictReason, dupReason)
		require.Equal(t, output.ErrCodeConditionalRequestConflict, dupErrCode)
	})

	t.Run("non-resume create-only walk-around and symmetric downgrade both refused on both routes", func(t *testing.T) {
		bareItemA := "s3://source-bucket/source/a.xml"
		bareItemC := "s3://source-bucket/source/c.xml"
		engineItemA := `{"type":"gonimbus.reflow.input.v1","schema_version":"1.0.0","data":{"source_uri":"s3://source-bucket/source/a.xml","source_key":"source/a.xml","size":10,"etag":"etag-a"}}`
		engineItemC := `{"type":"gonimbus.reflow.input.v1","schema_version":"1.0.0","data":{"source_uri":"s3://source-bucket/source/c.xml","source_key":"source/c.xml","size":10,"etag":"etag-c"}}`

		cases := []struct {
			name  string
			itemA string
			itemC string
		}{
			{name: "command_pool", itemA: bareItemA, itemC: bareItemC},
			{name: "library_engine", itemA: engineItemA, itemC: engineItemC},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cpPath := filepath.Join(t.TempDir(), "walkaround.db")
				src := newReflowMemoryProvider()
				src.putFixture("source/a.xml", "payload-a!", "etag-a", time.Time{})
				src.putFixture("source/c.xml", "payload-c!", "etag-c", time.Time{})
				dst := newReflowMemoryProvider()

				baseArgs := []string{
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpPath,
				}

				// Step 1: unconditional run writes item A -> status=complete, checkpoint unbound.
				_, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.itemA, baseArgs...)
				require.NoError(t, err)

				// Step 2: non-resume --require-create-only run on the SAME checkpoint with item C
				// must be refused before binding, leaving require_create_only=false.
				stdout2, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.itemC, append(append([]string(nil), baseArgs...), "--require-create-only")...)
				require.Error(t, err)
				require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
				require.Contains(t, stdout2, `"checkpoint_identity_mismatch"`)

				st, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
				require.NoError(t, err)
				bound, err := st.RequireCreateOnly(context.Background())
				require.NoError(t, err)
				require.False(t, bound, "refused non-resume create-only attempt must not bind checkpoint")
				require.NoError(t, st.Close())

				// Step 3: --resume --require-create-only with item A must still be refused.
				stdout3, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.itemA, append(append([]string(nil), baseArgs...), "--resume", "--require-create-only")...)
				require.Error(t, err)
				require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
				require.Contains(t, stdout3, `"checkpoint_identity_mismatch"`)

				// Symmetric check: bound create-only checkpoint must also refuse non-resume
				// unconditional runs so unconditional rows cannot poison a bound checkpoint.
				cpBound := filepath.Join(t.TempDir(), "bound-no-poison.db")
				boundArgs := []string{
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpBound,
				}
				dstBound := newReflowMemoryProvider()
				_, _, err = runTransferReflowWithProviderFactory(t, src, dstBound, tc.itemA, append(append([]string(nil), boundArgs...), "--require-create-only")...)
				require.NoError(t, err)

				stdoutPoison, _, err := runTransferReflowWithProviderFactory(t, src, dstBound, tc.itemC, boundArgs...)
				require.Error(t, err)
				require.ErrorIs(t, err, opcheckpoint.ErrIdentityMismatch)
				require.Contains(t, stdoutPoison, `"checkpoint_identity_mismatch"`)
			})
		}
	})

	t.Run("bound create-only checkpoint with done rows resumes successfully on both routes", func(t *testing.T) {
		engineStdin := `{"type":"gonimbus.reflow.input.v1","schema_version":"1.0.0","data":{"source_uri":"s3://source-bucket/source/file.xml","source_key":"source/file.xml","size":10,"etag":"etag-1"}}`
		cases := []struct {
			name  string
			stdin string
		}{
			{name: "command_pool", stdin: bareStdin},
			{name: "library_engine", stdin: engineStdin},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cpPath := filepath.Join(t.TempDir(), "bound-resume.db")
				src := newReflowMemoryProvider()
				src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
				dst := newReflowMemoryProvider()

				args := []string{
					"--stdin",
					"--dest", "s3://dest-bucket/data/",
					"--rewrite-from", "source/{file}",
					"--rewrite-to", "source/{file}",
					"--parallel", "1",
					"--checkpoint", cpPath,
					"--require-create-only",
				}

				_, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, args...)
				require.NoError(t, err)

				stdoutResume, _, err := runTransferReflowWithProviderFactory(t, src, dst, tc.stdin, append(append([]string(nil), args...), "--resume")...)
				require.NoError(t, err, "resuming a bound create-only checkpoint with done rows must succeed")
				rec := soleTerminalReflowRecord(t, stdoutResume)
				require.Equal(t, "skipped", rec.Status)
				require.Equal(t, "resume.complete", rec.Reason)
				require.Contains(t, stdoutResume, `"create_only_requested":true`)
				require.Contains(t, stdoutResume, `"create_only_verified":true`)
			})
		}
	})

	t.Run("HasDoneItems error propagates from store and fails command closed", func(t *testing.T) {
		cpPath := filepath.Join(t.TempDir(), "closed-hasdone.db")
		st, err := reflowstate.Open(context.Background(), reflowstate.Config{Path: cpPath})
		require.NoError(t, err)
		require.NoError(t, st.Close())
		_, err = st.HasDoneItems(context.Background())
		require.Error(t, err, "HasDoneItems must surface DB errors instead of swallowing them")

		origNewStore := newReflowStateStore
		t.Cleanup(func() { newReflowStateStore = origNewStore })
		injectedErr := errors.New("simulated HasDoneItems failure")
		newReflowStateStore = func(ctx context.Context, cfg reflowstate.Config) (reflowStateStore, error) {
			realStore, openErr := origNewStore(ctx, cfg)
			if openErr != nil {
				return nil, openErr
			}
			return &failingHasDoneItemsStore{reflowStateStore: realStore, err: injectedErr}, nil
		}

		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		_, _, err = runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", filepath.Join(t.TempDir(), "err-hasdone.db"),
			"--require-create-only",
		)
		require.Error(t, err)
		require.ErrorIs(t, err, injectedErr)
	})

	t.Run("command-pool sidecar conflict persists ALREADY_EXISTS in checkpoint", func(t *testing.T) {
		// Post-copy sidecar conflict (differing existing sidecar).
		cpPath := filepath.Join(t.TempDir(), "pool-conflict-ckpt.db")
		src := newReflowMemoryProvider()
		src.putFixture("source/file.xml", "payload-v1", "etag-1", time.Time{})
		dst := newReflowMemoryProvider()
		dst.putFixture("data/source/file.xml.gnb.json", `{"schema":"other"}`, "etag-other", time.Time{})

		stdout, _, err := runTransferReflowWithProviderFactory(t, src, dst, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpPath,
			"--provenance", "sidecar",
			"--provenance-on-write-error", "warn",
			"--require-create-only",
		)
		require.Error(t, err)
		rec := soleTerminalReflowRecord(t, stdout)
		require.Equal(t, "failed", rec.Status)
		require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, rec.Reason)

		db, err := sql.Open("sqlite", cpPath)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		var errCode, reason string
		require.NoError(t, db.QueryRow(`SELECT error_code, reason FROM reflow_items WHERE dest_key = 'data/source/file.xml'`).Scan(&errCode, &reason))
		require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, reason)
		require.Equal(t, output.ErrCodeAlreadyExists, errCode)

		// Skip-if-duplicate sidecar conflict (pre-existing identical dest object + differing sidecar).
		cpDupPath := filepath.Join(t.TempDir(), "pool-dup-conflict-ckpt.db")
		dstDup := newReflowMemoryProvider()
		dstDup.putFixture("data/source/file.xml", "payload-v1", "etag-1", time.Time{})
		dstDup.putFixture("data/source/file.xml.gnb.json", `{"schema":"other"}`, "etag-other", time.Time{})
		stdoutDup, _, errDup := runTransferReflowWithProviderFactory(t, src, dstDup, bareStdin,
			"--stdin",
			"--dest", "s3://dest-bucket/data/",
			"--rewrite-from", "source/{file}",
			"--rewrite-to", "source/{file}",
			"--parallel", "1",
			"--checkpoint", cpDupPath,
			"--on-collision", "skip-if-duplicate",
			"--provenance", "sidecar",
			"--provenance-on-write-error", "warn",
			"--require-create-only",
		)
		require.Error(t, errDup)
		recDup := soleTerminalReflowRecord(t, stdoutDup)
		require.Equal(t, "failed", recDup.Status)
		require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, recDup.Reason)

		dbDup, err := sql.Open("sqlite", cpDupPath)
		require.NoError(t, err)
		defer func() { _ = dbDup.Close() }()
		var dupErrCode, dupReason string
		require.NoError(t, dbDup.QueryRow(`SELECT error_code, reason FROM reflow_items WHERE dest_key = 'data/source/file.xml'`).Scan(&dupErrCode, &dupReason))
		require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, dupReason)
		require.Equal(t, output.ErrCodeAlreadyExists, dupErrCode)
	})
}

type failingHasDoneItemsStore struct {
	reflowStateStore
	err error
}

func (s *failingHasDoneItemsStore) HasDoneItems(context.Context) (bool, error) {
	return false, s.err
}

type poolSidecar409Provider struct {
	*reflowMemoryProvider
}

func (p *poolSidecar409Provider) PutObjectConditional(ctx context.Context, key string, r io.Reader, size int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	if strings.HasSuffix(key, ".gnb.json") {
		return provider.PutResult{}, &provider.ProviderError{
			Op:       "PutObjectConditional",
			Provider: provider.ProviderS3,
			Key:      key,
			Err:      provider.ErrConditionalRequestConflict,
		}
	}
	return p.reflowMemoryProvider.PutObjectConditional(ctx, key, r, size, precond)
}

func runTransferReflowWithCustomDestProvider(t *testing.T, src *reflowMemoryProvider, dst provider.Provider, input string, args ...string) (string, string, error) {
	t.Helper()
	withTransferReflowTestState(t)

	useTransferReflowProviderFactories(t, providerdispatch.Factories{
		S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
			if cfg.Bucket == "source-bucket" {
				return src, nil
			}
			return dst, nil
		},
		File: func(providerfile.Config) (provider.Provider, error) {
			return dst, nil
		},
	})

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd := newTransferReflowTestCommand()
	cmd.SetIn(strings.NewReader(input + "\n"))
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return stdout.String(), stderr.String(), err
}

type poolNoConditionalProvider struct {
	inner *reflowMemoryProvider
}

func (p *poolNoConditionalProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return p.inner.List(ctx, opts)
}
func (p *poolNoConditionalProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	return p.inner.Head(ctx, key)
}
func (p *poolNoConditionalProvider) Close() error { return p.inner.Close() }
func (p *poolNoConditionalProvider) PutObject(ctx context.Context, key string, r io.Reader, size int64) error {
	return p.inner.PutObject(ctx, key, r, size)
}

type poolNoObjectGetterProvider struct {
	inner *reflowMemoryProvider
}

func (p *poolNoObjectGetterProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return p.inner.List(ctx, opts)
}
func (p *poolNoObjectGetterProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	return p.inner.Head(ctx, key)
}
func (p *poolNoObjectGetterProvider) Close() error { return p.inner.Close() }
func (p *poolNoObjectGetterProvider) PutObject(ctx context.Context, key string, r io.Reader, size int64) error {
	return p.inner.PutObject(ctx, key, r, size)
}
func (p *poolNoObjectGetterProvider) PutObjectConditional(ctx context.Context, key string, r io.Reader, size int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	return p.inner.PutObjectConditional(ctx, key, r, size, precond)
}
func (p *poolNoObjectGetterProvider) DeleteObject(ctx context.Context, key string) error {
	return p.inner.DeleteObject(ctx, key)
}
func (p *poolNoObjectGetterProvider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return p.inner.ConditionalWriteCapabilities()
}

// Keep errors import used if needed.
var _ = errors.New

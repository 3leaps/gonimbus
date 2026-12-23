//go:build cloudintegration

package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/test/cloudtest"
)

// TestTransferReflowRequireCreateOnly_RealS3 is an opt-in real-bucket test run
// via `make test-cloud-real`. It skips cleanly when GONIMBUS_S3_TEST_BUCKET is
// unset, writes only under a unique minted prefix, registers explicit teardown
// BEFORE the first write, verifies either create-only landing + sidecar compare
// rules (stores honoring If-Absent) or clean pre-write CREATE_ONLY_UNVERIFIED
// refusal (stores not honoring If-Absent), and asserts the minted prefix lists
// empty afterwards without logging bucket, endpoint, profile, or account names.
func TestTransferReflowRequireCreateOnly_RealS3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cfg, prefix := cloudtest.CreateS3ObjectPrefix(t, ctx)
	if cfg.Endpoint != "" && !cfg.ForcePathStyle {
		t.Fatalf("unsupported test configuration: reflow CLI uses path-style addressing when --dest-endpoint is set; unset %s=false", cloudtest.RealS3ForcePathStyleEnv)
	}

	// Register explicit teardown BEFORE the first write so every object under
	// the minted prefix (including .gonimbus-preflight/) is removed on pass or
	// failure, and assert the minted prefix lists empty afterwards.
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()

		cp := cloudtest.RealS3Provider(t, cleanupCtx, cfg)
		defer func() { _ = cp.Close() }()

		token := ""
		for {
			res, err := cp.List(cleanupCtx, provider.ListOptions{Prefix: prefix, ContinuationToken: token})
			if err != nil {
				t.Errorf("cleanup failed to list minted prefix: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
				return
			}
			for _, obj := range res.Objects {
				if !strings.HasPrefix(obj.Key, prefix) {
					t.Errorf("cleanup refused to delete object outside minted prefix")
					continue
				}
				if err := cp.DeleteObject(cleanupCtx, obj.Key); err != nil && !provider.IsNotFound(err) {
					t.Errorf("cleanup failed to delete relative key %q: %s", strings.TrimPrefix(obj.Key, prefix), cloudtest.SanitizeRealS3Error(err, cfg, prefix))
				}
			}
			if !res.IsTruncated || res.ContinuationToken == "" {
				break
			}
			token = res.ContinuationToken
		}

		verifyRes, err := cp.List(cleanupCtx, provider.ListOptions{Prefix: prefix, MaxKeys: 10})
		if err != nil {
			t.Errorf("cleanup verification failed to list minted prefix: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
			return
		}
		if len(verifyRes.Objects) > 0 {
			remaining := make([]string, 0, len(verifyRes.Objects))
			for _, obj := range verifyRes.Objects {
				remaining = append(remaining, strings.TrimPrefix(obj.Key, prefix))
			}
			t.Errorf("minted prefix not empty after teardown; remaining relative keys: %v", remaining)
		}
	})

	prov := cloudtest.RealS3Provider(t, ctx, cfg)
	defer func() { _ = prov.Close() }()

	// Seed one synthetic source object under the minted prefix.
	srcKey := prefix + "src/item.txt"
	srcBody := []byte("synthetic-create-only-payload")
	if err := prov.PutObject(ctx, srcKey, bytes.NewReader(srcBody), int64(len(srcBody))); err != nil {
		t.Fatalf("failed to seed source object: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
	}

	// Probe store If-Absent support directly so we know whether this store
	// class is expected to land or cleanly refuse with CREATE_ONLY_UNVERIFIED.
	probeRes := preflight.ProbeIfAbsentSemantics(ctx, prov, preflight.Spec{
		Mode:        preflight.ModeWriteProbe,
		ProbePrefix: prefix + "dest/.gonimbus-preflight/",
	})
	t.Logf("store If-Absent probe status: %s", probeRes.Status)

	binPath := filepath.Join(t.TempDir(), "gonimbus")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "../../cmd/gonimbus")
	buildOut, buildErr := buildCmd.CombinedOutput()
	if buildErr != nil {
		t.Fatalf("failed to build gonimbus binary: %v (%s)", buildErr, cloudtest.SanitizeRealS3Log(string(buildOut), cfg, prefix))
	}

	runCLI := func(stdin string, extra ...string) (string, error) {
		args := []string{"transfer", "reflow", "--stdin", "--dest", cfg.ObjectURI(prefix + "dest/"), "--require-create-only", "--parallel", "1"}
		if cfg.Region != "" {
			args = append(args, "--src-region", cfg.Region, "--dest-region", cfg.Region)
		}
		if cfg.Endpoint != "" {
			args = append(args, "--src-endpoint", cfg.Endpoint, "--dest-endpoint", cfg.Endpoint)
		}
		if cfg.Profile != "" {
			args = append(args, "--src-profile", cfg.Profile, "--dest-profile", cfg.Profile)
		}
		args = append(args, extra...)
		cmd := exec.CommandContext(ctx, binPath, args...)
		cmd.Stdin = strings.NewReader(stdin)
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		err := cmd.Run()
		if err != nil {
			t.Logf("cli stderr (sanitized): %s", cloudtest.SanitizeRealS3Log(errBuf.String(), cfg, prefix))
		}
		return outBuf.String(), err
	}

	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":` + mustJSONQuote(t, cfg.ObjectURI(srcKey)) + `,"source_key":` + mustJSONQuote(t, srcKey) + `,"dest_rel_key":"item.txt","source_size_bytes":` + mustJSONInt(len(srcBody)) + `}}` + "\n"

	// Case 1: landing object + conditional sidecar (or clean refusal on non-honoring store).
	stdout1, err1 := runCLI(inputLine, "--provenance", "sidecar")
	if probeRes.Status != preflight.IfAbsentProbeHonored {
		require.Error(t, err1, "non-honoring store must refuse --require-create-only")
		opErr := decodeOperationErrorRecord(t, stdout1)
		if opErr == nil {
			t.Fatalf("refusal did not emit gonimbus.operation.error.v1 (sanitized stdout: %s)", cloudtest.SanitizeRealS3Log(stdout1, cfg, prefix))
		}
		require.Equal(t, output.ErrCodeCreateOnlyUnverified, opErr.Data.Cause.Code)
		if _, headErr := prov.Head(ctx, prefix+"dest/item.txt"); !provider.IsNotFound(headErr) {
			t.Fatalf("refusal must write zero user keys (head err: %s)", cloudtest.SanitizeRealS3Error(headErr, cfg, prefix))
		}
		t.Logf("verified expected CREATE_ONLY_UNVERIFIED refusal on non-honoring store (cause=%s/%s)", opErr.Data.Cause.Code, opErr.Data.Cause.Reason)
		return
	}

	if err1 != nil {
		t.Fatalf("honoring store must succeed (sanitized stdout: %s)", cloudtest.SanitizeRealS3Log(stdout1, cfg, prefix))
	}
	summaries := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout1, reflowpkg.SummaryRecordType)
	if len(summaries) != 1 {
		t.Fatalf("expected 1 summary record, got %d", len(summaries))
	}
	require.True(t, summaries[0].CreateOnlyRequested)
	require.NotNil(t, summaries[0].CreateOnlyVerified)
	require.True(t, *summaries[0].CreateOnlyVerified)
	require.False(t, summaries[0].FallbackActive)

	// Case 3: pre-existing different sidecar fails closed under warn, leaving both object and sidecar untouched.
	dest2Key := prefix + "dest/item-conflict.txt"
	sidecar2Key := dest2Key + ".gnb.json"
	priorSidecar := []byte(`{"schema":"gonimbus.provenance.v1","prior":true}` + "\n")
	if err := prov.PutObject(ctx, sidecar2Key, bytes.NewReader(priorSidecar), int64(len(priorSidecar))); err != nil {
		t.Fatalf("failed to seed conflicting sidecar: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
	}

	inputLine2 := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":` + mustJSONQuote(t, cfg.ObjectURI(srcKey)) + `,"source_key":` + mustJSONQuote(t, srcKey) + `,"dest_rel_key":"item-conflict.txt","source_size_bytes":` + mustJSONInt(len(srcBody)) + `}}` + "\n"
	stdout2, err2 := runCLI(inputLine2, "--provenance", "sidecar", "--provenance-on-write-error", "warn")
	require.Error(t, err2, "conflicting existing sidecar must fail closed under warn")
	rec2 := soleTerminalReflowRecord(t, stdout2)
	require.Equal(t, "failed", rec2.Status)
	require.Equal(t, reflowpkg.ProvenanceSidecarConflictReason, rec2.Reason)

	// Confirm existing sidecar bytes were NOT replaced.
	rc, _, getErr := prov.GetObject(ctx, sidecar2Key)
	if getErr != nil {
		t.Fatalf("failed to read back existing sidecar: %s", cloudtest.SanitizeRealS3Error(getErr, cfg, prefix))
	}
	var gotSidecar bytes.Buffer
	_, readErr := gotSidecar.ReadFrom(rc)
	_ = rc.Close()
	if readErr != nil {
		t.Fatalf("failed to drain existing sidecar body: %s", cloudtest.SanitizeRealS3Error(readErr, cfg, prefix))
	}
	require.Equal(t, priorSidecar, gotSidecar.Bytes(), "existing sidecar bytes must remain unchanged")

	// Confirm the landed user object is still present with the expected bytes.
	objRC, _, objGetErr := prov.GetObject(ctx, dest2Key)
	if objGetErr != nil {
		t.Fatalf("failed to read back landed object after sidecar conflict: %s", cloudtest.SanitizeRealS3Error(objGetErr, cfg, prefix))
	}
	var gotObj bytes.Buffer
	_, objReadErr := gotObj.ReadFrom(objRC)
	_ = objRC.Close()
	if objReadErr != nil {
		t.Fatalf("failed to drain landed object body: %s", cloudtest.SanitizeRealS3Error(objReadErr, cfg, prefix))
	}
	require.Equal(t, srcBody, gotObj.Bytes(), "landed user object must remain intact after sidecar conflict")
	t.Logf("verified create-only landing and sidecar conflict fail-closed on honoring store")

	// Case 4: forced multipart-completion collision on the honoring store.
	// The single-PUT probe only exercises PutObject; prove CompleteMultipartUpload
	// enforces If-None-Match: * on an already-occupied key and leaves the winner intact.
	var (
		mpUploader  provider.MultipartUploader             = prov
		mpCompleter provider.ConditionalMultipartCompleter = prov
	)

	mpDestKey := prefix + "dest/multipart-collision.bin"
	priorMPBody := []byte("prior-winner-bytes-must-not-be-replaced")
	if err := prov.PutObject(ctx, mpDestKey, bytes.NewReader(priorMPBody), int64(len(priorMPBody))); err != nil {
		t.Fatalf("failed to seed multipart collision winner: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
	}

	uploadID, err := mpUploader.CreateMultipartUpload(ctx, mpDestKey)
	if err != nil {
		t.Fatalf("failed to initiate multipart upload: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
	}
	aborted := false
	defer func() {
		if !aborted {
			_ = mpUploader.AbortMultipartUpload(context.Background(), mpDestKey, uploadID)
		}
	}()

	// Single 1 KiB final part is valid for a 1-part S3 multipart upload.
	partBody := bytes.Repeat([]byte("M"), 1024)
	part, err := mpUploader.UploadPart(ctx, mpDestKey, uploadID, 1, bytes.NewReader(partBody), int64(len(partBody)))
	if err != nil {
		t.Fatalf("failed to upload multipart part 1: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
	}
	_, compErr := mpCompleter.CompleteMultipartUploadConditional(ctx, mpDestKey, uploadID, []provider.PartETag{part}, provider.PutPrecondition{IfAbsent: true})
	require.Error(t, compErr, "conditional CompleteMultipartUpload on occupied key must fail")
	require.True(t, provider.IsAlreadyExists(compErr) || provider.IsPreconditionFailed(compErr),
		"expected AlreadyExists or PreconditionFailed on multipart collision, got: %s", cloudtest.SanitizeRealS3Error(compErr, cfg, prefix))
	if abortErr := mpUploader.AbortMultipartUpload(ctx, mpDestKey, uploadID); abortErr != nil && !provider.IsNotFound(abortErr) {
		t.Fatalf("failed to abort conflicted multipart upload: %s", cloudtest.SanitizeRealS3Error(abortErr, cfg, prefix))
	}
	aborted = true

	// Confirm the prior winner bytes were NOT replaced.
	mpRC, _, mpGetErr := prov.GetObject(ctx, mpDestKey)
	if mpGetErr != nil {
		t.Fatalf("failed to read back prior multipart winner: %s", cloudtest.SanitizeRealS3Error(mpGetErr, cfg, prefix))
	}
	var gotWinner bytes.Buffer
	_, mpReadErr := gotWinner.ReadFrom(mpRC)
	_ = mpRC.Close()
	if mpReadErr != nil {
		t.Fatalf("failed to drain prior multipart winner: %s", cloudtest.SanitizeRealS3Error(mpReadErr, cfg, prefix))
	}
	require.Equal(t, priorMPBody, gotWinner.Bytes(), "prior winner object must remain intact after conditional multipart completion collision")
	t.Logf("verified forced conditional CompleteMultipartUpload collision on honoring store")
}

func mustJSONQuote(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	return string(b)
}

func mustJSONInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

var _ = opcheckpoint.ErrorRecordType

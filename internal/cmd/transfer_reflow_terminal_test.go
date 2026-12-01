package cmd

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/fulmenhq/gofulmen/schema"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
)

func TestReflowRunErrorsPrecedenceIsOrderIndependent(t *testing.T) {
	runtimeErr := errors.New("unexpected failure")
	deniedErr := &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Key: "k", Err: provider.ErrAccessDenied}
	refreshErr := errors.Join(provider.ErrCredentialsRefreshFailed, errors.New("refresh failed"))

	orders := [][]error{
		{runtimeErr, refreshErr, deniedErr},
		{deniedErr, runtimeErr, refreshErr},
		{refreshErr, deniedErr, runtimeErr},
	}
	for _, order := range orders {
		r := &reflowRunErrors{}
		for _, err := range order {
			r.observe(err, classifyTransferReflowRunErrorWithConfig(err, transferReflowCheckpointConfig{}))
		}
		class, cause, at, ok := r.terminal()
		require.True(t, ok)
		require.Equal(t, opcheckpoint.ErrorClassAuthDenied, class)
		require.Equal(t, output.ErrCodeAccessDenied, cause.Code)
		require.False(t, cause.Resumable)
		require.Equal(t, "completed_with_errors", cause.Disposition)
		require.False(t, at.IsZero())
	}
}

func TestReflowRunErrorsKeepsFirstOfEqualClass(t *testing.T) {
	r := &reflowRunErrors{}
	first := errors.New("first failure")
	r.observe(first, opcheckpoint.Classification{Class: opcheckpoint.ErrorClassRuntimeFailure})
	_, _, firstAt, ok := r.terminal()
	require.True(t, ok)
	time.Sleep(2 * time.Millisecond)
	r.observe(errors.New("second failure"), opcheckpoint.Classification{Class: opcheckpoint.ErrorClassRuntimeFailure})
	_, cause, at, _ := r.terminal()
	require.Equal(t, firstAt, at)
	require.Equal(t, "first failure", cause.Message)
}

func TestReflowRunErrorsInvalidOnlyAndEmpty(t *testing.T) {
	r := &reflowRunErrors{}
	_, _, _, ok := r.terminal()
	require.False(t, ok, "nothing failed: no terminal record")

	r.observeInvalid()
	class, cause, at, ok := r.terminal()
	require.True(t, ok)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, class)
	require.Equal(t, output.ErrCodeInvalidInput, cause.Code)
	require.Equal(t, "completed_with_errors", cause.Disposition)
	require.False(t, at.IsZero())

	// A per-object error outranks invalid inputs; an input-stream failure
	// outranks both.
	r.observe(errors.New("object failed"), opcheckpoint.Classification{Class: opcheckpoint.ErrorClassRuntimeFailure})
	_, cause, _, _ = r.terminal()
	require.Equal(t, output.ErrCodeInternal, cause.Code)
	r.observeInputErr(errors.New("read failed"))
	_, cause, _, _ = r.terminal()
	require.Equal(t, "aborted_no_checkpoint", cause.Disposition)
}

func TestTransferReflowSuccessEmitsNoOperationErrorRecord(t *testing.T) {
	src := newReflowMemoryProvider()
	dst := newReflowMemoryProvider()
	src.putFixture("source/file.xml", "payload", "src-etag", time.Time{})

	stdout, err := runTransferReflowWithProviders(t, src, dst, reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", ""))
	require.NoError(t, err)
	require.NotContains(t, stdout, opcheckpoint.ErrorRecordType)
}

func TestTransferReflowInvalidInputOnlyEmitsTerminalRecord(t *testing.T) {
	src := newReflowMemoryProvider()
	dst := newReflowMemoryProvider()

	src.putFixture("source/file.xml", "payload", "src-etag", time.Time{})
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n{not json}\n"

	stdout, err := runTransferReflowWithProviders(t, src, dst, input)
	require.Error(t, err)
	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeInvalidInput, terminal.Data.Cause.Code)
	require.Equal(t, "completed_with_errors", terminal.Data.Cause.Disposition)
	require.Equal(t, int64(1), terminal.Data.Progress["invalid_inputs"])
}

func TestTransferReflowDryRunEmitsNoOperationErrorRecord(t *testing.T) {
	src := newReflowMemoryProvider()
	dst := newReflowMemoryProvider()

	src.putFixture("source/file.xml", "payload", "src-etag", time.Time{})
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n{not json}\n"

	stdout, err := runTransferReflowWithProviders(t, src, dst, input, "--dry-run")
	require.Error(t, err)
	require.False(t, strings.Contains(stdout, opcheckpoint.ErrorRecordType))
}

func operationErrorSchemaValidator(t *testing.T) *schema.Validator {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	validator, err := schema.NewCatalog(filepath.Join(root, "schemas")).ValidatorByID("gonimbus/v1.0.0/operation-error.v1")
	require.NoError(t, err)
	return validator
}

// requireValidOperationErrorRecord validates one emitted record against the
// published operation-error.v1 schema.
func requireValidOperationErrorRecord(t *testing.T, line []byte) {
	t.Helper()
	diags, err := operationErrorSchemaValidator(t).ValidateJSON(line)
	require.NoError(t, err)
	require.Empty(t, diags, "record must validate against operation-error.v1: %s", line)
}

func TestOperationErrorSchemaContract(t *testing.T) {
	validator := operationErrorSchemaValidator(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	resumable, err := opcheckpoint.NewErrorRecordWithCause("transfer-reflow", "run_1", opcheckpoint.ErrorClassCredentialsRefreshFailed,
		&opcheckpoint.ErrorCause{Code: "INTERNAL", Reason: "internal", Message: "m", Resumable: true, Disposition: "aborted_resumable_checkpoint"},
		map[string]int64{"errors": 1}, at)
	require.NoError(t, err)
	noResume, err := opcheckpoint.NewErrorRecordWithoutResume("transfer-reflow", "run_1", opcheckpoint.ErrorClassAuthDenied,
		&opcheckpoint.ErrorCause{Code: "ACCESS_DENIED", Reason: "access_denied", Message: "m", Resumable: false, Disposition: "completed_with_errors"},
		nil, at)
	require.NoError(t, err)
	causeless, err := opcheckpoint.NewErrorRecord("index-build", "run_1", opcheckpoint.ErrorClassInterrupted, nil, at)
	require.NoError(t, err)

	for _, rec := range []opcheckpoint.ErrorRecord{resumable, noResume, causeless} {
		data, err := json.Marshal(rec)
		require.NoError(t, err)
		diags, err := validator.ValidateJSON(data)
		require.NoError(t, err)
		require.Empty(t, diags, string(data))
	}

	invalid := []string{
		// resumable without resume_command
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"runtime_failure","cause":{"code":"INTERNAL","reason":"internal","message":"m","resumable":true,"disposition":"aborted_resumable_checkpoint"}}}`,
		// non-resumable with resume_command
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"runtime_failure","resume_command":"x","cause":{"code":"INTERNAL","reason":"internal","message":"m","resumable":false,"disposition":"aborted_no_checkpoint"}}}`,
		// unknown class
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"token_expired"}}`,
		// unknown disposition
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"runtime_failure","cause":{"code":"INTERNAL","reason":"internal","message":"m","resumable":false,"disposition":"gave_up"}}}`,
		// unknown field
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"runtime_failure","extra":1}}`,
	}
	for _, doc := range invalid {
		diags, err := validator.ValidateJSON([]byte(doc))
		require.NoError(t, err)
		require.NotEmpty(t, diags, "expected rejection: %s", doc)
	}
}

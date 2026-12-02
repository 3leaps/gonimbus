package cmd

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/fulmenhq/gofulmen/schema"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
)

func TestReflowRunErrorsPrecedenceIsOrderIndependent(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	codes := []string{output.ErrCodeNotFound, output.ErrCodeCredentialsRefreshFailed, output.ErrCodeAccessDenied}
	orders := [][]int{{0, 1, 2}, {2, 0, 1}, {1, 2, 0}}
	for _, order := range orders {
		r := &reflowRunErrors{}
		for i, idx := range order {
			r.observeCode(codes[idx], base.Add(time.Duration(i)*time.Second))
		}
		class, cause, _, ok := r.terminal()
		require.True(t, ok)
		require.Equal(t, opcheckpoint.ErrorClassAuthDenied, class)
		require.Equal(t, output.ErrCodeAccessDenied, cause.Code)
		require.False(t, cause.Resumable)
		require.Equal(t, "completed_with_errors", cause.Disposition)
	}
}

func TestReflowRunErrorsClassifiesOnCodeNotMessageText(t *testing.T) {
	// A key that looks like a deny phrase must not change the class: the
	// aggregate is keyed on the typed code only.
	collision := fmt.Errorf("destination key exists with identical content: %s", "forbidden-zone/access denied/file.xml")
	r := &reflowRunErrors{}
	r.observeCode(reflowErrCode(collision), time.Now().UTC())
	class, cause, _, ok := r.terminal()
	require.True(t, ok)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, class)
	require.NotContains(t, cause.Message, "forbidden-zone")
}

func TestReflowRunErrorsEarliestOfEqualClassWins(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	r := &reflowRunErrors{}
	r.observeCode(output.ErrCodeNotFound, base.Add(time.Second))
	r.observeCode(output.ErrCodeThrottled, base)
	_, cause, at, _ := r.terminal()
	require.Equal(t, base, at)
	require.Equal(t, output.ErrCodeThrottled, cause.Code)
}

func TestReflowRunErrorsInvalidOnlyAndInputFailure(t *testing.T) {
	r := &reflowRunErrors{}
	_, _, _, ok := r.terminal()
	require.False(t, ok, "nothing failed: no terminal record")

	invalidAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	r.observeInvalid(invalidAt)
	class, cause, at, ok := r.terminal()
	require.True(t, ok)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, class)
	require.Equal(t, output.ErrCodeInvalidInput, cause.Code)
	require.Equal(t, "completed_with_errors", cause.Disposition)
	require.Equal(t, invalidAt, at)

	// An object failure outranks invalid inputs.
	r.observeCode(output.ErrCodeNotFound, invalidAt.Add(time.Second))
	_, cause, _, _ = r.terminal()
	require.Equal(t, output.ErrCodeNotFound, cause.Code)

	// An input-stream failure keeps class precedence but marks the run as
	// aborted without a checkpoint.
	r.observeInputFailure(output.ErrCodeInternal, invalidAt.Add(2*time.Second))
	_, cause, _, _ = r.terminal()
	require.Equal(t, output.ErrCodeNotFound, cause.Code)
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
		// empty optional envelope fields
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","job_id":"","provider":"","data":{"operation":"content-probe","run_id":"r","error_class":"runtime_failure"}}`,
		// unknown field
		`{"type":"gonimbus.operation.error.v1","ts":"2026-01-02T03:04:05Z","data":{"operation":"transfer-reflow","run_id":"r","error_class":"runtime_failure","extra":1}}`,
	}
	for _, doc := range invalid {
		diags, err := validator.ValidateJSON([]byte(doc))
		require.NoError(t, err)
		require.NotEmpty(t, diags, "expected rejection: %s", doc)
	}
}

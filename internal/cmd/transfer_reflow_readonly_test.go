package cmd

import (
	"fmt"
	"testing"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/stretchr/testify/require"

	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

// requireReflowReadOnlyRefusal asserts a readonly refusal happened before the
// run started: exit 40, nothing on stdout (no run header, so no terminal
// record), and no destination mutation of any kind.
func requireReflowReadOnlyRefusal(t *testing.T, env *flagProbeEnv, stdout string, err error) {
	t.Helper()
	require.Error(t, err)
	require.Contains(t, err.Error(), "readonly mode enabled: refusing to execute transfer reflow")
	require.Contains(t, err.Error(), fmt.Sprintf("(exit code %d)", foundry.ExitInvalidArgument))
	require.Empty(t, stdout)
	require.Empty(t, env.dst.putCallsSnapshot())
	require.Empty(t, env.dst.conditionalPutCallsSnapshot())
	require.Empty(t, env.dst.deleteCallsSnapshot())
	require.False(t, env.dst.hasObject("data/source/file.xml"))
}

func TestTransferReflowReadOnlyRefusesCopyOnBothPaths(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		run  func(*flagProbeEnv, *testing.T, ...string) (string, error)
	}{
		{name: "engine", path: reflowpkg.ExecutionPathEngine, run: (*flagProbeEnv).run},
		{name: "cli-pool", path: reflowpkg.ExecutionPathCLIPool, run: (*flagProbeEnv).runPool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Control: the same invocation copies when readonly is off.
			t.Setenv("GONIMBUS_READONLY", "0")
			control := newFlagProbeEnv(t)
			stdout, err := tc.run(control, t)
			requireProbeComplete(t, stdout, err, tc.path)
			require.True(t, control.dst.hasObject("data/source/file.xml"))

			t.Setenv("GONIMBUS_READONLY", "1")
			env := newFlagProbeEnv(t)
			stdout, err = tc.run(env, t)
			requireReflowReadOnlyRefusal(t, env, stdout, err)
		})
	}
}

func TestTransferReflowReadOnlyAllowsDryRun(t *testing.T) {
	t.Setenv("GONIMBUS_READONLY", "1")
	for _, tc := range []struct {
		name string
		run  func(*flagProbeEnv, *testing.T, ...string) (string, error)
	}{
		{name: "engine", run: (*flagProbeEnv).run},
		{name: "cli-pool", run: (*flagProbeEnv).runPool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newFlagProbeEnv(t)
			_, err := tc.run(env, t, "--dry-run")
			require.NoError(t, err)
			require.Empty(t, env.dst.putCallsSnapshot())
			require.Empty(t, env.dst.conditionalPutCallsSnapshot())
			require.False(t, env.dst.hasObject("data/source/file.xml"))
		})
	}
}

func TestTransferReflowReadOnlyRefusesResumeEvenWithDryRun(t *testing.T) {
	t.Setenv("GONIMBUS_READONLY", "1")
	// A resume restores dry-run off from its checkpoint, so --dry-run must not
	// let it through. The refusal happens before the checkpoint is opened.
	env := newFlagProbeEnv(t)
	stdout, err := env.run(t, "--resume-run", "run-does-not-exist", "--dry-run")
	requireReflowReadOnlyRefusal(t, env, stdout, err)
}

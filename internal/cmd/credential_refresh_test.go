package cmd

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
)

func newCredentialRefreshTestCommand() *cobra.Command {
	c := &cobra.Command{Use: "probe"}
	c.Flags().Bool(noCredentialRefreshFlag, false, "")
	return c
}

func TestResolveNoCredentialRefreshEnvFailsClosed(t *testing.T) {
	for value, want := range map[string]bool{"1": true, "true": true, "TRUE": true, " true ": true, "0": false, "false": false, "": false} {
		t.Run(fmt.Sprintf("%q", value), func(t *testing.T) {
			t.Setenv(noCredentialRefreshEnv, value)
			got, err := resolveNoCredentialRefresh(newCredentialRefreshTestCommand())
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
	for _, value := range []string{"yes", "on", "2", "enabled", "tru3"} {
		t.Run("invalid "+value, func(t *testing.T) {
			t.Setenv(noCredentialRefreshEnv, value)
			_, err := resolveNoCredentialRefresh(newCredentialRefreshTestCommand())
			require.Error(t, err)
			require.NotContains(t, err.Error(), value, "the rejected value is not echoed")
		})
	}
}

func TestResolveNoCredentialRefreshUnsetIsOff(t *testing.T) {
	t.Setenv(noCredentialRefreshEnv, "") // registers restore of the original value
	require.NoError(t, os.Unsetenv(noCredentialRefreshEnv))
	got, err := resolveNoCredentialRefresh(newCredentialRefreshTestCommand())
	require.NoError(t, err)
	require.False(t, got)
}

func TestResolveNoCredentialRefreshFlagOverridesEnv(t *testing.T) {
	t.Setenv(noCredentialRefreshEnv, "1")
	c := newCredentialRefreshTestCommand()
	require.NoError(t, c.Flags().Set(noCredentialRefreshFlag, "false"))
	got, err := resolveNoCredentialRefresh(c)
	require.NoError(t, err)
	require.False(t, got)

	t.Setenv(noCredentialRefreshEnv, "bogus")
	c = newCredentialRefreshTestCommand()
	require.NoError(t, c.Flags().Set(noCredentialRefreshFlag, "true"))
	got, err = resolveNoCredentialRefresh(c)
	require.NoError(t, err, "an explicit flag does not consult the environment")
	require.True(t, got)
}

// resetNoCredentialRefresh restores the root flag and the process policy.
func resetNoCredentialRefresh(t *testing.T) {
	t.Helper()
	t.Cleanup(snapshotSilenceUsage(rootCmd))
	t.Cleanup(func() {
		flag := rootCmd.PersistentFlags().Lookup(noCredentialRefreshFlag)
		_ = flag.Value.Set("false")
		flag.Changed = false
		rootCmd.SetArgs(nil)
		providerdispatch.SetS3NoCredentialRefresh(false)
	})
}

func TestRootNoCredentialRefreshFlagSetsProviderPolicy(t *testing.T) {
	resetNoCredentialRefresh(t)
	t.Setenv(noCredentialRefreshEnv, "")
	rootCmd.SetArgs([]string{"--no-credential-refresh", "version"})
	rootCmd.SetContext(context.Background())
	require.NoError(t, rootCmd.Execute())
	require.True(t, providerdispatch.S3NoCredentialRefresh())
}

func TestRootNoCredentialRefreshInvalidEnvIsRejected(t *testing.T) {
	resetNoCredentialRefresh(t)
	t.Setenv(noCredentialRefreshEnv, "maybe")
	rootCmd.SetArgs([]string{"version"})
	rootCmd.SetContext(context.Background())
	err := rootCmd.Execute()
	require.Error(t, err)
	require.Contains(t, err.Error(), fmt.Sprintf("(exit code %d)", foundry.ExitInvalidArgument))
	require.False(t, providerdispatch.S3NoCredentialRefresh())
}

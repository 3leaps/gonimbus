package cmd

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

const (
	noCredentialRefreshFlag = "no-credential-refresh"          // #nosec G101 -- CLI flag name; holds no secret value
	noCredentialRefreshEnv  = "GONIMBUS_NO_CREDENTIAL_REFRESH" // #nosec G101 -- environment variable name; holds no secret value
)

// resolveNoCredentialRefresh returns the credential refresh policy for the
// invocation. An explicitly set flag wins over the environment. The
// environment value fails closed: 1/true enable, 0/false or unset/empty
// disable, and anything else is an error rather than a silent default.
func resolveNoCredentialRefresh(cmd *cobra.Command) (bool, error) {
	if flag := cmd.Flags().Lookup(noCredentialRefreshFlag); flag != nil && flag.Changed {
		return cmd.Flags().GetBool(noCredentialRefreshFlag)
	}
	value, ok := os.LookupEnv(noCredentialRefreshEnv)
	if !ok {
		return false, nil
	}
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true":
		return true, nil
	case "", "0", "false":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be 1, true, 0 or false", noCredentialRefreshEnv)
	}
}

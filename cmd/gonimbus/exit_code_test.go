package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The CLI process exits with the code a command attaches to its error, not a
// generic failure. This builds and runs the actual binary.
func TestCommandErrorsExitWithTheirCode(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "gonimbus")
	build := exec.Command("go", "build", "-o", binary, ".") // #nosec G204 -- fixed Go build command and test-owned destination.
	build.Dir = "."
	buildOutput, err := build.CombinedOutput()
	require.NoError(t, err, string(buildOutput))

	for _, tc := range []struct {
		name   string
		env    []string
		args   []string
		code   int
		stderr string
	}{
		{name: "invalid credential refresh setting", env: []string{"GONIMBUS_NO_CREDENTIAL_REFRESH=maybe"}, args: []string{"version"}, code: 40, stderr: "Exit Code: 40"},
		{name: "readonly reflow refusal", env: []string{"GONIMBUS_READONLY=1"}, args: []string{"transfer", "reflow", "s3://source-bucket/data/", "--dest", "s3://dest-bucket/data/"}, code: 40, stderr: "refusing to execute transfer reflow"},
		{name: "missing transfer manifest", args: []string{"transfer", "--job", filepath.Join(dir, "missing.yaml")}, code: 51, stderr: "Exit Code: 51"},
		{name: "flag error without a code", args: []string{"--no-such-flag", "version"}, code: 1, stderr: "Exit Code: 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(binary, tc.args...) // #nosec G204 -- test-built local binary and fixed CLI arguments.
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+dir, "GONIMBUS_READONLY=", "GONIMBUS_NO_CREDENTIAL_REFRESH=", "AWS_EC2_METADATA_DISABLED=true")
			cmd.Env = append(cmd.Env, tc.env...)
			var stderr strings.Builder
			cmd.Stderr = &stderr
			err := cmd.Run()
			var exited *exec.ExitError
			require.ErrorAs(t, err, &exited)
			require.Equal(t, tc.code, exited.ExitCode(), stderr.String())
			require.Contains(t, stderr.String(), tc.stderr)
		})
	}
}

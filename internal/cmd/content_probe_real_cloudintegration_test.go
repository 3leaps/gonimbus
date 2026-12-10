//go:build cloudintegration

package cmd

import (
	"bytes"
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/test/cloudtest"
)

// TestContentProbePatternKeyShapes_RealS3 is an opt-in real-bucket test run via
// `make test-cloud-real`. It skips cleanly when GONIMBUS_S3_TEST_BUCKET is unset,
// writes only under a unique minted prefix, registers explicit teardown before
// the first write, and fails if the minted prefix is not empty afterwards.
func TestContentProbePatternKeyShapes_RealS3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cfg, prefix := cloudtest.CreateS3ObjectPrefix(t, ctx)
	if cfg.Endpoint != "" && !cfg.ForcePathStyle {
		t.Fatalf("unsupported test configuration: content probe CLI uses path-style addressing when --endpoint is set; unset %s=false", cloudtest.RealS3ForcePathStyleEnv)
	}
	for _, seg := range strings.Split(strings.Trim(cfg.Prefix, "/"), "/") {
		if strings.HasPrefix(seg, ".") {
			t.Fatalf("unsupported test configuration: %s must not contain dot-prefixed segments", cloudtest.RealS3PrefixEnv)
		}
	}
	if strings.ContainsAny(cfg.Prefix, "*?[]{}") {
		t.Fatalf("unsupported test configuration: %s must not contain glob metacharacters", cloudtest.RealS3PrefixEnv)
	}
	fixture := patternKeyShapeFixture()

	// Register explicit teardown BEFORE the first write so every fixture key
	// (including zero-byte keys ending in '/') is deleted on pass or failure,
	// and assert the minted prefix lists empty afterwards.
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()

		cp := cloudtest.RealS3Provider(t, cleanupCtx, cfg)
		defer func() { _ = cp.Close() }()

		for _, entry := range fixture {
			fullKey := prefix + entry.relKey
			if err := cp.DeleteObject(cleanupCtx, fullKey); err != nil && !provider.IsNotFound(err) {
				t.Errorf("cleanup failed to delete relative key %q: %s", entry.relKey, cloudtest.SanitizeRealS3Error(err, cfg, prefix))
			}
		}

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
					t.Errorf("cleanup failed to delete remaining relative key %q: %s", strings.TrimPrefix(obj.Key, prefix), cloudtest.SanitizeRealS3Error(err, cfg, prefix))
				}
			}
			if !res.IsTruncated || res.ContinuationToken == "" {
				break
			}
			token = res.ContinuationToken
		}

		verifyRes, err := cp.List(cleanupCtx, provider.ListOptions{Prefix: prefix, MaxKeys: 20})
		if err != nil {
			t.Errorf("cleanup verification list failed: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
			return
		}
		if len(verifyRes.Objects) > 0 {
			remaining := make([]string, 0, len(verifyRes.Objects))
			for _, obj := range verifyRes.Objects {
				if !strings.HasPrefix(obj.Key, prefix) {
					remaining = append(remaining, "<outside-prefix>")
					continue
				}
				remaining = append(remaining, strings.TrimPrefix(obj.Key, prefix))
			}
			t.Errorf("minted prefix not empty after cleanup: remaining relative keys=%v", remaining)
		}
	})

	// Build the CLI binary to drive the real command path end-to-end.
	binPath := filepath.Join(t.TempDir(), "gonimbus")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "../../cmd/gonimbus")
	var buildOut bytes.Buffer
	buildCmd.Stdout = &buildOut
	buildCmd.Stderr = &buildOut
	if err := buildCmd.Run(); err != nil {
		t.Fatalf("failed to build gonimbus CLI: %v\n%s", err, buildOut.String())
	}

	cfgPath := writeOptionalTagProbeConfig(t)

	// Seed all ten synthetic fixture keys under the minted prefix.
	p := cloudtest.RealS3Provider(t, ctx, cfg)
	defer func() { _ = p.Close() }()

	for _, entry := range fixture {
		if strings.HasPrefix(entry.relKey, "/") || strings.Contains(entry.relKey, "..") {
			t.Fatalf("invalid fixture relative key %q", entry.relKey)
		}
		fullKey := prefix + entry.relKey
		err := p.PutObjectWithOptions(ctx, fullKey, bytes.NewReader(entry.body), int64(len(entry.body)), provider.PutOptions{
			ContentType: "application/octet-stream",
		})
		if err != nil {
			t.Fatalf("provider finding: failed to seed relative key %q: %s", entry.relKey, cloudtest.SanitizeRealS3Error(err, cfg, prefix))
		}
	}

	cases := patternKeyShapeCases()
	var t1Keys, t3Keys []string

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{
				"content", "probe",
				"--stdin",
				"--config", cfgPath,
				"--emit", "reflow-input",
			}
			if cfg.Region != "" {
				args = append(args, "--region", cfg.Region)
			}
			if cfg.Profile != "" {
				args = append(args, "--profile", cfg.Profile)
			}
			if cfg.Endpoint != "" {
				args = append(args, "--endpoint", cfg.Endpoint)
			}
			if tc.includeHidden {
				args = append(args, "--include-hidden")
			}

			inputURI := cfg.ObjectURI(prefix+tc.suffix) + "\n"
			cliCmd := exec.CommandContext(ctx, binPath, args...)
			cliCmd.Stdin = strings.NewReader(inputURI)
			var stdout, stderr bytes.Buffer
			cliCmd.Stdout = &stdout
			cliCmd.Stderr = &stderr
			if err := cliCmd.Run(); err != nil {
				t.Fatalf("cli failed for %s: %v (stderr=%s, stdout=%s)",
					tc.name,
					err,
					cloudtest.SanitizeRealS3Log(stderr.String(), cfg, prefix),
					cloudtest.SanitizeRealS3Log(stdout.String(), cfg, prefix),
				)
			}

			gotKeys, summary := parseProbeSelectedRelKeysWithSanitizer(t, stdout.String(), prefix, func(s string) string {
				return cloudtest.SanitizeRealS3Log(s, cfg, prefix)
			})
			t.Logf("%s selected relative keys (%d): %v", tc.name, len(gotKeys), gotKeys)
			require.Equal(t, 0, summary.ExitCode)
			require.Zero(t, summary.Errors)
			require.ElementsMatch(t, tc.expectedRel, gotKeys, "key set mismatch for %s (provider finding if T1 omits trailing-slash keys)", tc.name)

			if tc.name == "T1_prefix" {
				t1Keys = gotKeys
			}
			if tc.name == "T3_glob_include_hidden" {
				t3Keys = gotKeys
			}
		})
	}

	// Verify computed basename-glob equivalence on live store output too.
	require.NotEmpty(t, t1Keys)
	var computedT3 []string
	for _, k := range t1Keys {
		afterLastSlash := k
		if idx := strings.LastIndex(k, "/"); idx >= 0 {
			afterLastSlash = k[idx+1:]
		}
		matched, err := doublestar.Match("*.dat", afterLastSlash)
		require.NoError(t, err)
		if matched {
			computedT3 = append(computedT3, k)
		}
	}
	require.ElementsMatch(t, computedT3, t3Keys)
}

// TestContentProbeZeroByteObjects_RealS3 verifies that default-budget content
// probe reads a separate three-key fixture (a.dat 7B, empty.dat 0B, a.dat/ 0B)
// cleanly on a real S3-compatible store without 416 InvalidRange failures.
func TestContentProbeZeroByteObjects_RealS3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cfg, prefix := cloudtest.CreateS3ObjectPrefix(t, ctx)
	if cfg.Endpoint != "" && !cfg.ForcePathStyle {
		t.Fatalf("unsupported test configuration: content probe CLI uses path-style addressing when --endpoint is set; unset %s=false", cloudtest.RealS3ForcePathStyleEnv)
	}
	fixture := zeroByteFixtureEntries()

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()

		cp := cloudtest.RealS3Provider(t, cleanupCtx, cfg)
		defer func() { _ = cp.Close() }()

		for _, entry := range fixture {
			fullKey := prefix + entry.relKey
			if err := cp.DeleteObject(cleanupCtx, fullKey); err != nil && !provider.IsNotFound(err) {
				t.Errorf("cleanup failed to delete relative key %q: %s", entry.relKey, cloudtest.SanitizeRealS3Error(err, cfg, prefix))
			}
		}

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
					t.Errorf("cleanup failed to delete remaining relative key %q: %s", strings.TrimPrefix(obj.Key, prefix), cloudtest.SanitizeRealS3Error(err, cfg, prefix))
				}
			}
			if !res.IsTruncated || res.ContinuationToken == "" {
				break
			}
			token = res.ContinuationToken
		}

		verifyRes, err := cp.List(cleanupCtx, provider.ListOptions{Prefix: prefix, MaxKeys: 20})
		if err != nil {
			t.Errorf("cleanup verification list failed: %s", cloudtest.SanitizeRealS3Error(err, cfg, prefix))
			return
		}
		if len(verifyRes.Objects) > 0 {
			remaining := make([]string, 0, len(verifyRes.Objects))
			for _, obj := range verifyRes.Objects {
				if !strings.HasPrefix(obj.Key, prefix) {
					remaining = append(remaining, "<outside-prefix>")
					continue
				}
				remaining = append(remaining, strings.TrimPrefix(obj.Key, prefix))
			}
			t.Errorf("minted prefix not empty after cleanup: remaining relative keys=%v", remaining)
		}
	})

	binPath := filepath.Join(t.TempDir(), "gonimbus")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "../../cmd/gonimbus")
	var buildOut bytes.Buffer
	buildCmd.Stdout = &buildOut
	buildCmd.Stderr = &buildOut
	if err := buildCmd.Run(); err != nil {
		t.Fatalf("failed to build gonimbus CLI: %v\n%s", err, buildOut.String())
	}

	cfgPath := writeOptionalTagProbeConfig(t)

	p := cloudtest.RealS3Provider(t, ctx, cfg)
	defer func() { _ = p.Close() }()

	for _, entry := range fixture {
		if strings.HasPrefix(entry.relKey, "/") || strings.Contains(entry.relKey, "..") {
			t.Fatalf("invalid fixture relative key %q", entry.relKey)
		}
		fullKey := prefix + entry.relKey
		err := p.PutObjectWithOptions(ctx, fullKey, bytes.NewReader(entry.body), int64(len(entry.body)), provider.PutOptions{
			ContentType: "application/octet-stream",
		})
		if err != nil {
			t.Fatalf("provider finding: failed to seed relative key %q: %s", entry.relKey, cloudtest.SanitizeRealS3Error(err, cfg, prefix))
		}
	}

	args := []string{
		"content", "probe",
		"--stdin",
		"--config", cfgPath,
		"--emit", "reflow-input",
	}
	if cfg.Region != "" {
		args = append(args, "--region", cfg.Region)
	}
	if cfg.Profile != "" {
		args = append(args, "--profile", cfg.Profile)
	}
	if cfg.Endpoint != "" {
		args = append(args, "--endpoint", cfg.Endpoint)
	}

	inputURI := cfg.ObjectURI(prefix) + "\n"
	cliCmd := exec.CommandContext(ctx, binPath, args...)
	cliCmd.Stdin = strings.NewReader(inputURI)
	var stdout, stderr bytes.Buffer
	cliCmd.Stdout = &stdout
	cliCmd.Stderr = &stderr
	if err := cliCmd.Run(); err != nil {
		t.Fatalf("cli failed for zero-byte fixture: %v (stderr=%s, stdout=%s)",
			err,
			cloudtest.SanitizeRealS3Log(stderr.String(), cfg, prefix),
			cloudtest.SanitizeRealS3Log(stdout.String(), cfg, prefix),
		)
	}

	gotKeys, summary := parseProbeSelectedRelKeysWithSanitizer(t, stdout.String(), prefix, func(s string) string {
		return cloudtest.SanitizeRealS3Log(s, cfg, prefix)
	})
	t.Logf("zero-byte fixture selected relative keys (%d): %v", len(gotKeys), gotKeys)
	require.Equal(t, 0, summary.ExitCode)
	require.Zero(t, summary.Errors)
	require.ElementsMatch(t, []string{"a.dat", "empty.dat", "a.dat/"}, gotKeys)
}

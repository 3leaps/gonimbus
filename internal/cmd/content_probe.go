package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/3leaps/gonimbus/pkg/content"
	"github.com/3leaps/gonimbus/pkg/match"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/transfer"
	"github.com/3leaps/gonimbus/pkg/uri"
)

const contentProbeMaxBytes = 10 * 1024 * 1024

type contentProbeProvider interface {
	provider.Provider
}

var newContentProbeProvider = func(ctx context.Context, src *uri.ObjectURI, admittedN int) (contentProbeProvider, error) {
	return newCommandSourceProviderWithPool(ctx, src, "content probe", contentProbeRegion, contentProbeProfile, contentProbeEndpoint, contentProbeGCPProject, admittedN)
}

var contentProbeCmd = &cobra.Command{
	Use:   "probe [uri]",
	Short: "Probe object content for derived fields (JSONL)",
	Long: `Probe object content and extract derived fields.

Inputs:
- Exact object URIs
- Prefix URIs (trailing '/') to enumerate keys
- Glob patterns to enumerate matching keys
- Bulk input via --stdin (one input per line)
- JSONL index objects (type=gonimbus.index.object.v1)

Pattern matching:
- By default, pattern inputs exclude keys with any dot-prefixed path segment
  (such as .a.dat or .tmp/a.dat), while prefix and exact inputs return them.
- Pass --include-hidden to include dot-prefixed segments across all pattern
  inputs for the run. With --include-hidden set, '*' matches a leading '.'
  (for example, *.dat matches .a.dat). The flag has no effect on prefix or
  exact object inputs.
- A plain basename glob such as **/*.dat does not match keys ending in '/'.
  Use brace syntax such as **/*.dat{,/} to include keys ending in '/'.

Output is JSONL on stdout.
Errors are emitted on stdout as gonimbus.error.v1 records.

Read strategies:
- fixed_window (default): read --bytes from the object head
- until_resolved: configure read_strategy.mode in probe config with max_bytes
  and optional chunk_bytes; streams monotonic ranges until required extractors
  resolve, max_bytes is reached, or the stream is exhausted

until_resolved supports xml_xpath, json_path, delimited, and regex extractors.
xml_xpath extractors may use xpath_priority for ordered fallback paths.
on_missing supports fail and quarantine.

Extractor structure limits and cost:
- xml_xpath: narrow selector grammar (//TagName or exact /a/b/c); predicates,
  attributes, namespaces, and nested descendant paths are not supported.
  Under until_resolved, XML is parsed incrementally in time linear in bytes read.
- json_path: dotted object keys and non-negative array indices ($.a.b[0].id or
  [0].id). Under until_resolved, JSON is parsed in a single pass in time linear
  in bytes read; all json_path extractors share one token stream. JSON null is
  treated as unresolved (missing), and the first occurrence of a path settles
  the field (including null or empty/whitespace strings, which settle as missing
  without scanning to max_bytes for duplicate keys). Under fixed_window, valid
  complete JSON is required within --bytes.
- delimited: CSV/TSV/custom-delimiter table extraction via stdlib encoding/csv
  (default delimiter ",", "tab" or "\t" for TSV, or any single valid Unicode
  rune except NUL, CR, LF, or "). Strips a single leading UTF-8 BOM; rejects UTF-16
  LE/BE BOMs as parse_error; accepts LF and CRLF (bare CR is not a row
  terminator); uses strict RFC 4180 quoting. Completely blank lines are skipped,
  while empty records such as ",," count toward data_row. Duplicate requested
  header names are unresolved (ambiguous) and governed by required/on_missing;
  duplicate unrequested headers are ignored. Multiple extractors sharing the
  same table framing (delimiter, has_header, skip_lines, header_match) share one
  single-pass linear stream under until_resolved and stop once target data_row
  is parsed.
- regex: RE2 syntax. Under until_resolved, unanchored patterns with a positive
  maximum match width up to 64 KiB and no word boundaries scan incrementally in
  linear time; other patterns defer full-buffer scans until a usable leading
  literal prefix appears (when one exists), and patterns without a usable
  leading literal prefix scan the accumulated buffer on each chunk.
- Remote round trips: under until_resolved, chunk_bytes is the logical
  resolution step; transport uses the first chunk [0, chunk_bytes) plus at most
  one bounded range read [chunk_bytes, read_limit) for the remainder (at most
  two range requests per object, excluding bounded retries on transient
  mid-stream read errors). bytes_read records the bytes the probe consumed;
  bytes transferred can exceed bytes_read on an object that resolves during
  the second read (bounded by transport buffering, retries, and server Range
  compliance), while requested ranges and probe consumption never exceed
  max_bytes.

Use --rewrite-from when derived fields reference source-key captures. The
template is applied to the parsed object key, not the full URI, and its captures
seed the variable map before content extraction and derived evaluation.

Pass --read-timeout (for example 15s) to bound per-object idle waits when no
bytes arrive across HEAD, initial GET response and first body byte, or a
mid-body stall. Slow reads that continue delivering bytes are not interrupted.
A timed-out object emits a per-object TIMEOUT error record and probing continues
for remaining inputs.
`,
	Args: validateContentProbeArgs,
	RunE: runContentProbe,
}

var (
	contentProbeBytes         int64
	contentProbeStdin         bool
	contentProbeConcurrency   int
	contentProbeConfigPath    string
	contentProbeEmit          string
	contentProbeRegion        string
	contentProbeProfile       string
	contentProbeEndpoint      string
	contentProbeGCPProject    string
	contentProbeRewriteFrom   string
	contentProbeIncludeHidden bool
	contentProbeReadTimeout   time.Duration
)

func init() {
	contentCmd.AddCommand(contentProbeCmd)
	contentProbeCmd.Flags().Int64Var(&contentProbeBytes, "bytes", 4096, fmt.Sprintf("Number of bytes to read (max %d)", contentProbeMaxBytes))
	contentProbeCmd.Flags().BoolVar(&contentProbeStdin, "stdin", false, "Read inputs from stdin (one per line)")
	contentProbeCmd.Flags().IntVar(&contentProbeConcurrency, "concurrency", 16, "Max concurrent probe operations")
	contentProbeCmd.Flags().StringVar(&contentProbeConfigPath, "config", "", "Probe config file (YAML or JSON)")
	contentProbeCmd.Flags().StringVar(&contentProbeEmit, "emit", "reflow-input", "Output record type: probe|reflow-input|both")
	contentProbeCmd.Flags().StringVarP(&contentProbeRegion, "region", "r", "", "AWS region")
	contentProbeCmd.Flags().StringVarP(&contentProbeProfile, "profile", "p", "", "AWS profile")
	contentProbeCmd.Flags().StringVar(&contentProbeEndpoint, "endpoint", "", "Custom S3 endpoint")
	contentProbeCmd.Flags().StringVar(&contentProbeGCPProject, "gcp-project", "", "GCP project hint for GCS")
	contentProbeCmd.Flags().StringVar(&contentProbeRewriteFrom, "rewrite-from", "", "Rewrite source template used to seed path captures before derived evaluation")
	contentProbeCmd.Flags().BoolVar(&contentProbeIncludeHidden, "include-hidden", false, "Include hidden keys (dot-prefixed path segments) when matching pattern inputs")
	contentProbeCmd.Flags().DurationVar(&contentProbeReadTimeout, "read-timeout", 0, "Per-object idle read timeout (e.g. 15s; 0 disables)")
	_ = contentProbeCmd.MarkFlagRequired("config")
}

func validateContentProbeArgs(cmd *cobra.Command, args []string) error {
	stdin, _ := cmd.Flags().GetBool("stdin")
	if stdin {
		return nil
	}
	if len(args) != 1 {
		return fmt.Errorf("requires exactly 1 argument: [uri] (or use --stdin)")
	}
	return nil
}

type probeTask struct {
	ProviderURI *uri.ObjectURI
	Key         string
	URI         string
	BaseInput   string
	ETag        string
	Size        int64
}

type contentProbeRecord struct {
	URI              string            `json:"uri"`
	Key              string            `json:"key"`
	BytesRequested   int64             `json:"bytes_requested"`
	BytesReturned    int64             `json:"bytes_returned"`
	Vars             map[string]string `json:"vars"`
	ETag             string            `json:"etag,omitempty"`
	Size             int64             `json:"size,omitempty"`
	RoutingClass     string            `json:"routing_class,omitempty"`
	QuarantinePrefix string            `json:"quarantine_prefix,omitempty"`
	Probe            *probe.ProbeAudit `json:"probe,omitempty"`
}

type reflowInputRecord struct {
	SourceURI        string            `json:"source_uri"`
	SourceKey        string            `json:"source_key"`
	SourceETag       string            `json:"source_etag,omitempty"`
	SourceSize       int64             `json:"source_size_bytes,omitempty"`
	SourceLastMod    *time.Time        `json:"source_last_modified,omitempty"`
	Vars             map[string]string `json:"vars,omitempty"`
	DestRelKey       string            `json:"dest_rel_key,omitempty"`
	RoutingClass     string            `json:"routing_class,omitempty"`
	QuarantinePrefix string            `json:"quarantine_prefix,omitempty"`
	Probe            *probe.ProbeAudit `json:"probe,omitempty"`
}

func runContentProbeWork(cmd *cobra.Command, args []string, ctx context.Context, w *probeTerminalWriter) error {
	if contentProbeConcurrency < 1 {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe concurrency")
	}
	if contentProbeReadTimeout < 0 {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe read timeout")
	}
	if err := validateContentProbeBytes(contentProbeBytes); err != nil {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe read budget")
	}
	switch contentProbeEmit {
	case "probe", "reflow-input", "both":
		// ok
	default:
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe emit mode")
	}

	cfgBytes, err := os.ReadFile(contentProbeConfigPath) // #nosec G304 -- operator-supplied probe config path is the CLI input being read.
	if err != nil {
		return probeSetupExit(foundry.ExitFileReadError, "Failed to read probe configuration")
	}
	probeCfg, err := loadProbeConfig(cfgBytes, contentProbeConfigPath)
	if err != nil {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe configuration encoding")
	}
	rewriteCapture, err := compileContentProbeRewriteCapture(contentProbeRewriteFrom)
	if err != nil {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe rewrite configuration")
	}
	var rewriteCaptureNames []string
	if rewriteCapture != nil {
		rewriteCaptureNames = rewriteCapture.CaptureNames()
	}
	prober, err := newContentProbeProber(probeCfg, rewriteCaptureNames)
	if err != nil {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe extraction configuration")
	}

	inputs := []string{}
	if contentProbeStdin {
		lines, err := readLines(cmd.InOrStdin())
		w.inputs.Store(int64(len(lines)))
		if err != nil {
			return probeSetupExit(foundry.ExitInvalidArgument, "Failed to read probe input")
		}
		inputs = append(inputs, lines...)
	} else {
		inputs = append(inputs, args[0])
		w.inputs.Store(1)
	}
	if len(inputs) == 0 {
		return nil
	}
	// Before workers or diagnostics start, retain the invocation ID while using
	// the provider inferred from stdin, as the prior command did.
	w.provider = commandOutputProviderForInputs(inputs, string(provider.ProviderS3))
	w.jsonl = output.NewJSONLWriter(cmd.OutOrStdout(), w.jobID, w.provider)
	w.Writer = w.jsonl

	invalidCount := &w.invalid
	var errorCount atomic.Int64

	// Pre-resolve per-client admitted N before any construction.
	admittedByClient, err := resolveContentAdmittedByClient(contentProbeConcurrency, inputs)
	if err != nil {
		return probeSetupExit(foundry.ExitInvalidArgument, "Invalid probe connection budget")
	}

	provMu := sync.Mutex{}
	providers := map[string]contentProbeProvider{}
	getProvider := func(src *uri.ObjectURI) (contentProbeProvider, error) {
		id := commandSourceProviderID(src)
		provMu.Lock()
		if p, ok := providers[id]; ok {
			provMu.Unlock()
			return p, nil
		}
		provMu.Unlock()

		pNew, err := openContentProbeProvider(ctx, src, admittedByClient)
		if err != nil {
			return nil, err
		}

		provMu.Lock()
		if p, ok := providers[id]; ok {
			provMu.Unlock()
			_ = pNew.Close()
			return p, nil
		}
		providers[id] = pNew
		provMu.Unlock()
		return pNew, nil
	}
	defer func() {
		provMu.Lock()
		toClose := make([]contentProbeProvider, 0, len(providers))
		for _, p := range providers {
			toClose = append(toClose, p)
		}
		provMu.Unlock()
		for _, p := range toClose {
			_ = p.Close()
		}
	}()

	tasks := make(chan probeTask, contentProbeConcurrency*2)
	// Output cleanup retains invocation values but cannot be suppressed by
	// caller cancellation. The serialized latch still blocks failed streams.
	outputCtx := context.WithoutCancel(ctx)
	var wg sync.WaitGroup
	for i := 0; i < contentProbeConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				if ctx.Err() != nil {
					return
				}
				prov, err := getProvider(task.ProviderURI)
				if err != nil {
					w.markFatal(foundry.ExitExternalServiceUnavailable, contentProbeErrCode(err))
					if ctx.Err() == nil {
						w.processed.Add(1)
					}
					errorCount.Add(1)
					_ = emitContentProbeErrorWithCode(outputCtx, w, contentProbeErrCode(err), task.Key, "failed to connect to provider", errors.New("provider setup failed"), map[string]any{"uri": task.URI, "base_input": task.BaseInput})
					continue
				}

				result, err := runContentProbeTask(ctx, prov, task, prober, probeCfg, rewriteCapture)
				if result != nil {
					w.bytesRead.Add(result.bytesRead)
				}
				if err != nil {
					if !provider.IsNotFound(err) {
						w.markFatal(foundry.ExitExternalServiceUnavailable, contentProbeErrCode(err))
					}
					if ctx.Err() == nil {
						w.processed.Add(1)
					}
					errorCount.Add(1)
					_ = emitContentProbeError(outputCtx, w, task.Key, "content probe read failed", err, map[string]any{"uri": task.URI, "base_input": task.BaseInput})
					continue
				}
				if result.extractErr != nil {
					w.processed.Add(1)
					errorCount.Add(1)
					_ = emitContentProbeError(outputCtx, w, task.Key, "content probe extract failed", result.extractErr, map[string]any{"uri": task.URI, "base_input": task.BaseInput, "probe": result.audit})
					continue
				}

				w.processed.Add(1)
				w.routed(result.routingClass)
				if contentProbeEmit == "probe" || contentProbeEmit == "both" {
					_ = w.WriteAny(outputCtx, "gonimbus.content.probe.v1", &contentProbeRecord{
						URI:              task.URI,
						Key:              task.Key,
						BytesRequested:   result.bytesRequested,
						BytesReturned:    result.bytesRead,
						Vars:             result.vars,
						ETag:             result.meta.ETag,
						Size:             result.meta.Size,
						RoutingClass:     omitNormalRoutingClass(result.routingClass),
						QuarantinePrefix: result.quarantinePrefix,
						Probe:            result.audit,
					})
				}
				if contentProbeEmit == "reflow-input" || contentProbeEmit == "both" {
					var sourceLastMod *time.Time
					if result.meta != nil && !result.meta.LastModified.IsZero() {
						t := result.meta.LastModified.UTC()
						sourceLastMod = &t
					}
					_ = w.WriteAny(outputCtx, "gonimbus.reflow.input.v1", &reflowInputRecord{
						SourceURI:        task.URI,
						SourceKey:        task.Key,
						SourceETag:       result.meta.ETag,
						SourceSize:       result.meta.Size,
						SourceLastMod:    sourceLastMod,
						Vars:             result.vars,
						RoutingClass:     omitNormalRoutingClass(result.routingClass),
						QuarantinePrefix: result.quarantinePrefix,
						Probe:            result.audit,
					})
				}
			}
		}()
	}

	for _, in := range inputs {
		if ctx.Err() != nil {
			break
		}
		if err := enqueueContentProbeInput(ctx, in, tasks, w, getProvider, invalidCount, &errorCount); err != nil {
			w.markFatal(foundry.ExitExternalServiceUnavailable, contentProbeErrCode(err))
			errorCount.Add(1)
			_ = emitContentProbeError(context.Background(), w, "", "failed to enqueue input", err, map[string]any{"input": strings.TrimSpace(in)})
		}
	}
	close(tasks)
	wg.Wait()

	return nil
}

func validateContentProbeBytes(n int64) error {
	if n < 0 {
		return fmt.Errorf("bytes must be >= 0")
	}
	if n > contentProbeMaxBytes {
		return fmt.Errorf("bytes must be <= %d", contentProbeMaxBytes)
	}
	return nil
}

func compileContentProbeRewriteCapture(raw string) (*transfer.ReflowCapture, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	return transfer.CompileReflowCapture(raw)
}

func contentProbeInitialVars(task probeTask, rewriteCapture *transfer.ReflowCapture) (map[string]string, error) {
	if rewriteCapture == nil {
		return nil, nil
	}
	vars, err := rewriteCapture.Apply(task.Key)
	if err != nil {
		return nil, fmt.Errorf("rewriteFrom capture failed: %w", err)
	}
	return vars, nil
}

type contentProbeTaskResult struct {
	vars             map[string]string
	audit            *probe.ProbeAudit
	meta             *provider.ObjectMeta
	bytesRequested   int64
	bytesRead        int64
	routingClass     string
	quarantinePrefix string
	extractErr       error
}

func runContentProbeTask(ctx context.Context, prov contentProbeProvider, task probeTask, prober *probe.Prober, cfg *probe.Config, rewriteCapture *transfer.ReflowCapture) (*contentProbeTaskResult, error) {
	prov = wrapContentProbeReadTimeout(prov, contentProbeReadTimeout)
	initialVars, err := contentProbeInitialVars(task, rewriteCapture)
	if err != nil {
		return &contentProbeTaskResult{meta: &provider.ObjectMeta{}, bytesRequested: contentProbeBytes, routingClass: "normal", extractErr: err}, nil
	}
	if cfg.ReadStrategy.Mode == probe.ReadStrategyUntilResolved {
		return runContentProbeUntilResolved(ctx, prov, task.Key, prober, cfg, initialVars)
	}

	b, meta, err := content.HeadBytesWithPartial(ctx, prov, task.Key, contentProbeBytes)
	if err != nil {
		return &contentProbeTaskResult{meta: meta, bytesRead: int64(len(b))}, err
	}
	termination := probe.TerminationAllRequiredResolved
	if (prober.HasPriorityExtractors() || prober.HasDelimitedExtractors()) && fixedWindowHitBoundary(b, meta, contentProbeBytes) {
		termination = probe.TerminationFixedWindow
	}
	res, err := prober.ProbeDetailedWithVars(b, int64(len(b)), termination, initialVars)
	if err != nil {
		return &contentProbeTaskResult{meta: meta, bytesRequested: contentProbeBytes, bytesRead: int64(len(b)), extractErr: err}, nil
	}
	routingClass, requiredFailed, failureErr := prober.ApplyMissingPoliciesDetailed(res.Vars, &res.Audit, res.Failures)
	if requiredFailed {
		if failureErr == nil {
			failureErr = fmt.Errorf("required extractors unresolved")
		}
		return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: contentProbeBytes, bytesRead: int64(len(b)), routingClass: routingClass, extractErr: failureErr}, nil
	}
	return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: contentProbeBytes, bytesRead: int64(len(b)), routingClass: routingClass, quarantinePrefix: quarantinePrefixForRouting(routingClass, cfg)}, nil
}

const (
	maxUntilResolvedMidBodyRetries = 3
	maxConsecutiveEmptyReads       = 100
)

var untilResolvedMidBodyBackoff = []time.Duration{
	50 * time.Millisecond,
	150 * time.Millisecond,
	450 * time.Millisecond,
}

// readExactOrEOF fills dst from r until len(dst) bytes are read, r returns
// io.EOF (clean end of stream), or r returns a non-EOF error (transport failure).
// Unlike io.ReadFull, a clean io.EOF after a partial read returns (n, true, nil)
// instead of io.ErrUnexpectedEOF so callers distinguish short objects from
// mid-stream transport drops.
func readExactOrEOF(r io.Reader, dst []byte) (int, bool, error) {
	var (
		total      int
		emptyReads int
	)
	for total < len(dst) {
		n, err := r.Read(dst[total:])
		if n > 0 {
			total += n
			emptyReads = 0
		}
		if err == io.EOF {
			return total, true, nil
		}
		if err != nil {
			return total, false, err
		}
		if n == 0 {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				return total, false, io.ErrNoProgress
			}
		}
	}
	return total, false, nil
}

func isRetryableMidBodyReadErr(err error) bool {
	if err == nil || errors.Is(err, io.EOF) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if provider.IsNotFound(err) || provider.IsAccessDenied(err) || provider.IsInvalidCredentials(err) || credentialErrCode(err) != "" {
		return false
	}
	return errors.Is(err, io.ErrUnexpectedEOF) ||
		transfer.IsTransientNetworkError(err) ||
		provider.IsThrottled(err) ||
		provider.IsProviderUnavailable(err)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func runContentProbeUntilResolved(ctx context.Context, prov contentProbeProvider, key string, prober *probe.Prober, cfg *probe.Config, initialVars map[string]string) (*contentProbeTaskResult, error) {
	ranger, ok := prov.(provider.ObjectRanger)
	if !ok {
		return nil, fmt.Errorf("provider does not support range reads")
	}
	meta, err := prov.Head(ctx, key)
	if err != nil {
		return nil, err
	}
	readLimit := cfg.ReadStrategy.MaxBytesValue
	exhaustsObject := false
	if meta.Size > 0 && meta.Size <= readLimit {
		readLimit = meta.Size
		exhaustsObject = true
	}
	chunkBytes := cfg.ReadStrategy.ChunkBytesValue
	if chunkBytes <= 0 {
		chunkBytes = probe.DefaultChunkBytes
	}

	session := prober.NewStreamSession(initialVars)
	defer session.Close()

	var (
		bytesRead    int64
		lastErr      error
		resolvedAt   = map[string]int64{}
		lastProbeRes *probe.Result
	)
	termination := probe.TerminationStreamExhausted

	// feedChunk advances the stream session by one logical chunk and returns:
	// - doneResult != nil when all required extractors resolved (caller returns immediately);
	// - stop == true when a parse error or readLimit ends the loop.
	feedChunk := func(chunk []byte) (doneResult *contentProbeTaskResult, stop bool) {
		bytesRead += int64(len(chunk))
		atReadLimit := bytesRead >= readLimit
		chunkTerm := ""
		if atReadLimit {
			if exhaustsObject {
				chunkTerm = probe.TerminationStreamExhausted
			} else {
				chunkTerm = probe.TerminationMaxBytesReached
			}
		}

		res, feedErr := session.FeedChunk(chunk, bytesRead, chunkTerm, atReadLimit, func(err error) bool {
			return (!atReadLimit || !exhaustsObject) && isIncompleteProbeParseError(err)
		})
		if feedErr != nil {
			lastErr = feedErr
			if isIncompleteProbeParseError(feedErr) && atReadLimit && !exhaustsObject {
				termination = probe.TerminationMaxBytesReached
			} else {
				termination = probe.TerminationParseError
			}
			return nil, true
		}
		rememberBytesAtResolution(res, resolvedAt)
		lastProbeRes = res
		allResolved := prober.RequiredResolvedForTermination(res)
		if allResolved || session.RequiredSettledForTermination(res) {
			if allResolved {
				res.Audit.TerminationReason = probe.TerminationAllRequiredResolved
			} else if atReadLimit && exhaustsObject {
				res.Audit.TerminationReason = probe.TerminationStreamExhausted
			} else {
				res.Audit.TerminationReason = probe.TerminationAllRequiredSettled
			}
			probe.FinalizeAuditForTermination(&res.Audit)
			applyBytesAtResolution(&res.Audit, resolvedAt)
			routingClass, requiredFailed, failureErr := prober.ApplyMissingPoliciesDetailed(res.Vars, &res.Audit, res.Failures)
			if requiredFailed {
				if failureErr == nil {
					failureErr = fmt.Errorf("required extractors unresolved")
				}
				return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: failureErr}, true
			}
			return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, quarantinePrefix: quarantinePrefixForRouting(routingClass, cfg)}, true
		}
		if atReadLimit {
			if exhaustsObject {
				termination = probe.TerminationStreamExhausted
			} else {
				termination = probe.TerminationMaxBytesReached
			}
			return nil, true
		}
		return nil, false
	}

	// Request 1: read the first logical chunk [0, min(chunkBytes, readLimit)-1]
	// and drain it to EOF so HTTP/1.1 keep-alive connection reuse stays intact
	// for the common early-resolving case. When Head reports Size == 0 (either
	// a genuinely empty object where ranged GET returns 416 InvalidRange, or an
	// object whose Head omitted Content-Length), read via one unranged,
	// length-limited GetObject when supported.
	if getter, ok := prov.(provider.ObjectGetter); readLimit > 0 && meta.Size == 0 && ok {
		streamBody, _, openErr := getter.GetObject(ctx, key)
		if openErr != nil {
			return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead}, openErr
		}
		defer func() { _ = streamBody.Close() }()
		limitedBody := io.LimitReader(streamBody, readLimit)
		for bytesRead < readLimit {
			want := chunkBytes
			if rem := readLimit - bytesRead; rem < want {
				want = rem
			}
			chunkBuf := make([]byte, want)
			n, eof, readErr := readExactOrEOF(limitedBody, chunkBuf)
			if readErr != nil {
				return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(n)}, readErr
			}
			if n == 0 {
				termination = probe.TerminationStreamExhausted
				break
			}
			doneResult, stop := feedChunk(chunkBuf[:n])
			if doneResult != nil {
				return doneResult, nil
			}
			if stop {
				break
			}
			if eof {
				termination = probe.TerminationStreamExhausted
				break
			}
		}
	} else if readLimit > 0 {
		firstEnd := chunkBytes - 1
		if firstEnd >= readLimit {
			firstEnd = readLimit - 1
		}
		firstExpected := firstEnd + 1
		firstBody, _, err := ranger.GetRange(ctx, key, 0, firstEnd)
		if err != nil {
			return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead}, err
		}
		firstBuf := make([]byte, firstExpected)
		firstN, firstEOF, firstErr := readExactOrEOF(firstBody, firstBuf)
		_ = firstBody.Close()
		if firstErr != nil {
			return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(firstN)}, firstErr
		}
		if firstN == 0 {
			termination = probe.TerminationStreamExhausted
		} else if doneResult, stop := feedChunk(firstBuf[:firstN]); doneResult != nil {
			return doneResult, nil
		} else if !stop && firstEOF && int64(firstN) < firstExpected {
			// Object ended cleanly before firstExpected (e.g., unknown meta.Size
			// shorter than chunk_bytes): do not open a second request.
			termination = probe.TerminationStreamExhausted
		} else if !stop && bytesRead < readLimit {
			// Request 2: open at most one bounded ranged read [bytesRead, readLimit-1]
			// and consume it in exact chunkBytes logical steps.
			streamOffset := bytesRead
			streamBody, _, openErr := ranger.GetRange(ctx, key, streamOffset, readLimit-1)
			if openErr != nil {
				return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead}, openErr
			}
			limitedBody := io.LimitReader(streamBody, readLimit-streamOffset)
			closeStreamBody := func() {
				if streamBody != nil {
					_ = streamBody.Close()
					streamBody = nil
					limitedBody = nil
				}
			}
			defer closeStreamBody()

			midBodyRetries := 0
			for bytesRead < readLimit {
				want := chunkBytes
				if rem := readLimit - bytesRead; rem < want {
					want = rem
				}
				chunkBuf := make([]byte, want)
				filled := 0
				streamEOF := false
				for filled < int(want) {
					n, eof, readErr := readExactOrEOF(limitedBody, chunkBuf[filled:])
					filled += n
					streamOffset += int64(n)
					if eof {
						streamEOF = true
						break
					}
					if readErr == nil {
						break
					}
					if !isRetryableMidBodyReadErr(readErr) || midBodyRetries >= maxUntilResolvedMidBodyRetries || streamOffset >= readLimit {
						return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(filled)}, readErr
					}
					closeStreamBody()
					backoff := untilResolvedMidBodyBackoff[midBodyRetries]
					midBodyRetries++
					if err := sleepWithContext(ctx, backoff); err != nil {
						return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(filled)}, err
					}
					nextBody, _, reopenErr := ranger.GetRange(ctx, key, streamOffset, readLimit-1)
					if reopenErr != nil {
						return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(filled)}, reopenErr
					}
					streamBody = nextBody
					limitedBody = io.LimitReader(streamBody, readLimit-streamOffset)
				}
				if filled == 0 {
					termination = probe.TerminationStreamExhausted
					break
				}
				doneResult, stop := feedChunk(chunkBuf[:filled])
				if doneResult != nil {
					return doneResult, nil
				}
				if stop {
					break
				}
				if streamEOF {
					termination = probe.TerminationStreamExhausted
					break
				}
			}
		}
	}

	if termination != probe.TerminationParseError && bytesRead >= cfg.ReadStrategy.MaxBytesValue && !exhaustsObject {
		termination = probe.TerminationMaxBytesReached
	}
	res, err := session.Finalize(bytesRead, termination)
	if err != nil {
		if termination != probe.TerminationParseError && (termination != probe.TerminationMaxBytesReached || !isIncompleteProbeParseError(err)) {
			termination = probe.TerminationParseError
		}
		if lastProbeRes != nil {
			res = lastProbeRes
			res.Audit.BytesRead = bytesRead
		} else {
			res = prober.UnresolvedResult(bytesRead, termination)
		}
		lastErr = err
	}
	res.Audit.TerminationReason = termination
	probe.FinalizeAuditForTermination(&res.Audit)
	applyBytesAtResolution(&res.Audit, resolvedAt)
	routingClass, requiredFailed, failureErr := prober.ApplyMissingPoliciesDetailed(res.Vars, &res.Audit, res.Failures)
	if requiredFailed {
		if failureErr == nil {
			failureErr = lastErr
		}
		if failureErr == nil {
			failureErr = fmt.Errorf("required extractors unresolved")
		}
		if lastErr != nil {
			return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: failureErr}, nil
		}
		return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: failureErr}, nil
	}
	if lastErr != nil && routingClass != "quarantine" {
		return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: lastErr}, nil
	}
	return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, quarantinePrefix: quarantinePrefixForRouting(routingClass, cfg)}, nil
}

func rememberBytesAtResolution(res *probe.Result, resolvedAt map[string]int64) {
	if res == nil {
		return
	}
	for _, item := range res.Audit.Extractors {
		if !item.Resolved || item.BytesAtResolution == nil {
			continue
		}
		key := auditResolutionKey(item)
		if _, ok := resolvedAt[key]; !ok {
			resolvedAt[key] = *item.BytesAtResolution
		}
	}
}

func applyBytesAtResolution(audit *probe.ProbeAudit, resolvedAt map[string]int64) {
	if audit == nil {
		return
	}
	for i := range audit.Extractors {
		at, ok := resolvedAt[auditResolutionKey(audit.Extractors[i])]
		if !ok {
			continue
		}
		audit.Extractors[i].BytesAtResolution = &at
	}
}

func fixedWindowHitBoundary(data []byte, meta *provider.ObjectMeta, requested int64) bool {
	bytesRead := int64(len(data))
	if meta != nil && meta.Size > 0 {
		return meta.Size > bytesRead
	}
	return requested > 0 && bytesRead >= requested
}

func auditResolutionKey(item probe.ExtractorAudit) string {
	if item.ResolvedPriority != nil {
		return fmt.Sprintf("%s#%d#%s", item.Name, *item.ResolvedPriority, item.ResolvedXPath)
	}
	return item.Name
}

func quarantinePrefixForRouting(routingClass string, cfg *probe.Config) string {
	if routingClass != "quarantine" || cfg == nil {
		return ""
	}
	return strings.Trim(cfg.QuarantinePrefix, "/") + "/"
}

func omitNormalRoutingClass(routingClass string) string {
	if routingClass == "normal" {
		return ""
	}
	return routingClass
}

func isIncompleteProbeParseError(err error) bool {
	return probe.IsIncompleteParseError(err)
}

func loadProbeConfig(data []byte, path string) (*probe.Config, error) {
	var cfg probe.Config
	// Heuristic: yaml.v3 can parse JSON as well; use extension only for better errors later.
	_ = path
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func newContentProbeProber(cfg *probe.Config, rewriteCaptureNames []string) (*probe.Prober, error) {
	return probe.NewNormalizedWithRewriteCaptures(cfg, rewriteCaptureNames)
}

func readLines(r io.Reader) ([]string, error) {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 64*1024), 1024*1024)
	var out []string
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" {
			continue
		}
		out = append(out, line)
	}
	if err := s.Err(); err != nil {
		return out, err
	}
	return out, nil
}

func enqueueContentProbeInput(
	ctx context.Context,
	input string,
	ch chan<- probeTask,
	w output.Writer,
	getProvider func(src *uri.ObjectURI) (contentProbeProvider, error),
	invalidCount *stampedCounter,
	errorCount *atomic.Int64,
) error {
	terminal, _ := w.(*probeTerminalWriter)
	admitted := func() {
		if terminal != nil {
			terminal.enumerated.Add(1)
		}
	}
	fatal := func(code string) {
		if terminal != nil {
			if !probe.KnownErrorCode(code) {
				code = output.ErrCodeInternal
			}
			terminal.markFatal(foundry.ExitExternalServiceUnavailable, code)
		}
	}
	line := strings.TrimSpace(input)
	if line == "" {
		return nil
	}

	// JSONL index objects.
	if strings.HasPrefix(line, "{") {
		var env struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			invalidCount.Add(1)
			_ = emitContentProbeInputError(context.Background(), w, "", "invalid json input", err, map[string]any{"input_kind": "jsonl"})
			return nil
		}
		if env.Type == output.TypeError {
			if err := emitContentProbeErrorPassthrough(context.Background(), w, env.Data); err != nil {
				invalidCount.Add(1)
				_ = emitContentProbeInputError(context.Background(), w, "", "invalid json input", err, map[string]any{"input_kind": "jsonl", "record_type": output.TypeError})
				return nil
			}
			errorCount.Add(1)
			if terminal != nil {
				var upstream output.ErrorRecord
				_ = json.Unmarshal(env.Data, &upstream)
				switch upstream.Code {
				case output.ErrCodeInvalidInput:
					terminal.invalid.Add(1)
				case output.ErrCodeNotFound, output.ErrCodeAlreadyExists:
				default:
					fatal(upstream.Code)
				}
			}
			return nil
		}
		if env.Type != "gonimbus.index.object.v1" {
			invalidCount.Add(1)
			recordType := sanitizeContentProbeDetailString(env.Type)
			_ = emitContentProbeInputError(context.Background(), w, "", "unsupported json input", fmt.Errorf("unsupported json record type %q", recordType), map[string]any{"input_kind": "jsonl", "record_type": recordType})
			return nil
		}
		var data struct {
			BaseURI   string  `json:"base_uri"`
			Key       string  `json:"key"`
			ETag      string  `json:"etag"`
			SizeBytes int64   `json:"size_bytes"`
			RelKey    string  `json:"rel_key"`
			DeletedAt *string `json:"deleted_at"`
		}
		if err := json.Unmarshal(env.Data, &data); err != nil {
			invalidCount.Add(1)
			_ = emitContentProbeInputError(context.Background(), w, "", "invalid json input", err, map[string]any{"input_kind": "jsonl", "record_type": env.Type})
			return nil
		}
		if data.DeletedAt != nil {
			return nil
		}
		base, err := uri.ParseURI(data.BaseURI)
		if err != nil {
			invalidCount.Add(1)
			_ = emitContentProbeInputError(context.Background(), w, "", "invalid base_uri", err, map[string]any{"base_uri": data.BaseURI})
			return nil
		}
		key := strings.TrimPrefix(data.Key, "/")
		if key == "" {
			key = strings.TrimPrefix(data.RelKey, "/")
		}
		if key == "" {
			invalidCount.Add(1)
			_ = emitContentProbeInputError(context.Background(), w, "", "missing key", fmt.Errorf("missing key in index record"), map[string]any{"base_uri": data.BaseURI})
			return nil
		}
		target := commandSourceTargetForRead(base)
		uri := fmt.Sprintf("%s://%s/%s", base.Provider, base.Bucket, key)
		if base.Provider == string(provider.ProviderFile) {
			uri = fileURI(filepath.Join(target.ProviderURI.Key, filepath.FromSlash(key)))
		}
		select {
		case ch <- probeTask{ProviderURI: target.ProviderURI, Key: key, URI: uri, BaseInput: "jsonl", ETag: data.ETag, Size: data.SizeBytes}:
			admitted()
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	parsed, err := uri.ParseURI(line)
	if err != nil {
		invalidCount.Add(1)
		_ = emitContentProbeInputError(context.Background(), w, "", "invalid URI", err, map[string]any{"uri": line})
		return nil
	}
	target := commandSourceTargetForRead(parsed)

	if !parsed.IsPrefix() && !parsed.IsPattern() {
		select {
		case ch <- probeTask{ProviderURI: target.ProviderURI, Key: target.QueryURI.Key, URI: parsed.String(), BaseInput: line}:
			admitted()
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	prov, err := getProvider(target.ProviderURI)
	if err != nil {
		fatal(contentProbeErrCode(err))
		errorCount.Add(1)
		_ = emitContentProbeErrorWithCode(context.Background(), w, contentProbeErrCode(err), "", "failed to connect to provider", errors.New("provider setup failed"), map[string]any{"uri": line})
		return nil
	}

	var matcher *match.Matcher
	if parsed.IsPattern() {
		m, err := match.New(match.Config{
			Includes:      []string{parsed.Pattern},
			IncludeHidden: contentProbeIncludeHidden,
		})
		if err != nil {
			invalidCount.Add(1)
			_ = emitContentProbeInputError(context.Background(), w, "", "invalid pattern", err, map[string]any{"uri": line})
			return nil
		}
		matcher = m
	}

	var token string
	seenTokens := map[string]bool{}
	for {
		res, err := prov.List(ctx, provider.ListOptions{Prefix: target.QueryURI.Key, ContinuationToken: token})
		if err != nil {
			fatal(contentProbeErrCode(err))
			errorCount.Add(1)
			_ = emitContentProbeError(context.Background(), w, parsed.Key, "list failed", err, map[string]any{"uri": line})
			return nil
		}
		if res == nil {
			fatal(output.ErrCodeInternal)
			return fmt.Errorf("invalid provider listing result")
		}
		for _, obj := range res.Objects {
			if matcher != nil && !matcher.Match(obj.Key) {
				continue
			}
			uri := fmt.Sprintf("%s://%s/%s", parsed.Provider, parsed.Bucket, obj.Key)
			if parsed.Provider == string(provider.ProviderFile) {
				uri = fileURI(filepath.Join(target.ProviderURI.Key, filepath.FromSlash(obj.Key)))
			}
			select {
			case ch <- probeTask{ProviderURI: target.ProviderURI, Key: obj.Key, URI: uri, BaseInput: line, ETag: obj.ETag, Size: obj.Size}:
				admitted()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if !res.IsTruncated {
			break
		}
		if res.ContinuationToken == "" || seenTokens[res.ContinuationToken] {
			fatal(output.ErrCodeInternal)
			return fmt.Errorf("invalid provider listing pagination")
		}
		seenTokens[res.ContinuationToken] = true
		token = res.ContinuationToken
	}
	return nil
}

func emitContentProbeError(ctx context.Context, w output.Writer, key, msg string, err error, details map[string]any) error {
	return emitContentProbeErrorWithCode(ctx, w, contentProbeErrCode(err), key, msg, err, details)
}

func emitContentProbeInputError(ctx context.Context, w output.Writer, key, msg string, err error, details map[string]any) error {
	return emitContentProbeErrorWithCode(ctx, w, output.ErrCodeInvalidInput, key, msg, err, details)
}

func emitContentProbeErrorWithCode(ctx context.Context, w output.Writer, code string, key, msg string, err error, details map[string]any) error {
	safeDetails := sanitizeContentProbeDetails(details)
	safeDetails["mode"] = "content_probe"
	return w.WriteError(ctx, &output.ErrorRecord{Code: code, Message: reflowpkg.FormatErrorMessage(msg, err), Key: key, Details: safeDetails})
}

func contentProbeErrCode(err error) string {
	code := output.ErrCodeInternal
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		code = output.ErrCodeTimeout
	case provider.IsNotFound(err):
		code = output.ErrCodeNotFound
	case provider.IsAccessDenied(err), provider.IsInvalidCredentials(err):
		code = output.ErrCodeAccessDenied
	case credentialErrCode(err) != "":
		code = credentialErrCode(err)
	case provider.IsThrottled(err):
		code = output.ErrCodeThrottled
	case provider.IsProviderUnavailable(err):
		code = output.ErrCodeProviderUnavailable
	case transfer.IsTransientNetworkError(err):
		code = output.ErrCodeTransient
	}
	return code
}

func emitContentProbeErrorPassthrough(ctx context.Context, w output.Writer, data json.RawMessage) error {
	var rec output.ErrorRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return err
	}
	if !probe.KnownErrorCode(rec.Code) {
		return fmt.Errorf("invalid upstream error code")
	}
	details := sanitizeContentProbeDetailsAny(rec.Details)
	detailMap, ok := details.(map[string]any)
	if !ok || detailMap == nil {
		detailMap = map[string]any{}
	}
	detailMap["mode"] = "content_probe"
	return w.WriteError(ctx, &output.ErrorRecord{
		Code:    rec.Code,
		Message: reflowpkg.SanitizeOperationCauseMessage(errors.New(rec.Message)),
		Key:     rec.Key,
		Details: detailMap,
	})
}

func sanitizeContentProbeDetails(details map[string]any) map[string]any {
	if details == nil {
		return map[string]any{}
	}
	safe := make(map[string]any, len(details))
	for k, v := range details {
		if k == "input" {
			continue
		}
		safe[k] = sanitizeContentProbeDetailsAny(v)
	}
	return safe
}

func sanitizeContentProbeDetailsAny(v any) any {
	switch typed := v.(type) {
	case nil:
		return nil
	case string:
		return sanitizeContentProbeDetailString(typed)
	case map[string]any:
		return sanitizeContentProbeDetails(typed)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = sanitizeContentProbeDetailsAny(item)
		}
		return out
	default:
		return typed
	}
}

func sanitizeContentProbeDetailString(s string) string {
	if s == "" {
		return ""
	}
	return reflowpkg.SanitizeOperationCauseMessage(errors.New(s))
}

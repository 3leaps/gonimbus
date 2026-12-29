package cmd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/internal/reflowprobe"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
	providerfile "github.com/3leaps/gonimbus/pkg/provider/file"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/reflowstate"
	"github.com/3leaps/gonimbus/pkg/transfer"
	"github.com/3leaps/gonimbus/pkg/uri"
)

const (
	provenanceSchema        = "gonimbus.provenance.v1"
	provenanceSchemaVer     = "1.0.0"
	provenanceModeNone      = "none"
	provenanceModeSidecar   = "sidecar"
	provenancePlaceSibling  = "sibling"
	provenancePlaceMirror   = "mirrored-root"
	provenanceErrorWarn     = "warn"
	provenanceErrorFail     = "fail"
	provenanceSuffix        = ".gnb.json"
	reflowCollisionSkip     = "skip-if-duplicate"
	reflowCollisionLog      = "log"
	reflowCollisionFail     = "fail"
	reflowCollisionOver     = "overwrite"
	reflowCollisionQuar     = "quarantine"
	reflowCollisionSrcNew   = "overwrite-if-source-newer"
	collisionDuplicate      = "duplicate"
	collisionConflict       = "conflict"
	collisionQuarantined    = "conflict_quarantined"
	collisionOverwritten    = "overwritten"
	collisionSrcOlder       = "skipped_src_older"
	collisionConcurrentMut  = "skipped_concurrent_mutation"
	decisionIfAbsentHead    = "ifabsent_then_head"
	decisionOverwrite       = "unconditional_overwrite"
	decisionQuarantine      = "quarantine_routed"
	decisionHeadCompare     = "head_compare_then_conditional_overwrite"
	decisionHeadFallback    = "head_compare_fallback"
	ifAbsentFallbackWarning = "REFLOW_IFABSENT_FALLBACK_ACTIVE"
	reasonSrcNewer          = "src_newer"
	reasonSrcOlder          = "src_older"
	reasonEqualSizeDiffers  = "equal_time_size_differs"
	reasonConcurrentMut     = "concurrent_mutation"
	metadataPolicyClear     = "clear"
	metadataPolicyPreserve  = "preserve"
	metadataPolicyMerge     = "merge"
	metadataMissingSkip     = "skip"
	// metadataMaxTotalBytes mirrors the pkg/reflow S3 user-metadata budget; used
	// by integration tests to construct oversized metadata. Enforcement lives in
	// reflow.ValidateMetadataBudget.
	metadataMaxTotalBytes   = 8 * 1024
	storageClassPropagate   = "propagate"
	reflowSymlinkSkip       = "skip"
	reflowSymlinkFollow     = "follow"
	reflowHiddenSkip        = "skip"
	reflowHiddenInclude     = "include"
	reflowSourceFailSkip    = "skip"
	reflowSourceFailFail    = "fail"
	operationTransferReflow = "transfer-reflow"
)

var transferReflowCmd = &cobra.Command{
	Use:   "reflow [source-uri]",
	Short: "Copy objects to a new key layout (JSONL)",
	Long: `Copy objects from a source location to a destination prefix while rewriting keys.

Input can be provided via --stdin (one item per line):
- Plain URIs: s3://bucket/key, s3://bucket/prefix/, s3://bucket/prefix/**/*.xml
- JSONL reflow inputs: {"type":"gonimbus.reflow.input.v1", ...}
- JSONL index objects: {"type":"gonimbus.index.object.v1", ...}

Notes:
- A single source bucket (or local root) is supported per reflow run.
- For high-duplicate S3 backfills and reruns, --dest-precheck=head skips matching single-part objects via destination HEAD before opening source bodies. Pair with --s3-etag-semantics=md5 for S3 LIST, JSONL stdin, or custom S3-compatible endpoints only when both sides use plaintext-MD5 single-part ETags; under default --s3-etag-semantics=auto, unqualified ETags emit REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG and fall back to streaming comparison.
- Metadata values supplied via --metadata-set, --metadata-set-from-source-key, --metadata-set-from-source-derived, or carried by --metadata-policy=preserve|merge, --preserve-content-type, or --destination-storage-class are durable destination metadata and are not redacted at destination. For file destinations, metadata is written in cleartext JSON sidecars using --metadata-sidecar-suffix.
- Per-object metadata derivation is an explicit allow-list: each destination key must be named. Audit derivation expressions against the source metadata inventory before running against buckets that may contain sensitive source subfields.
- With --readonly (or GONIMBUS_READONLY=1), only --dry-run is allowed; copies and --resume-run are refused before the run starts.
- Local-tree reflow skips hidden files and dot-directories by default. Use --hidden=include only after reviewing --dry-run output. Hidden filtering is not gitignore-aware; use --exclude for non-hidden generated paths such as node_modules/*, dist/*, target/*, and *.log.

Output is JSONL on stdout.
Errors are emitted on stdout as gonimbus.error.v1 records.
`,
	Args: validateTransferReflowArgs,
	RunE: runTransferReflow,
}

var (
	reflowStdin               bool
	reflowDest                string
	reflowRewriteFrom         string
	reflowRewriteTo           string
	reflowParallel            int
	reflowNoAdaptive          bool
	reflowMemoryBudget        string
	reflowResourceProbeForRun = reflowpkg.DefaultResourceProbe()
	reflowDryRun              bool
	reflowRequireSourceMatch  bool
	reflowRequireCreateOnly   bool
	reflowResume              bool
	reflowResumeRun           string
	reflowRunID               string
	reflowCheckpoint          string
	reflowOverwrite           bool
	reflowOnCollision         string
	reflowDestPrecheck        string
	reflowS3ETagSemantics     string
	reflowCollQuar            string
	reflowProvenance          string
	reflowProvRoot            string
	reflowProvSuffix          string
	reflowProvOnError         string
	reflowProvUnsafe          bool
	reflowMetaPolicy          string
	reflowMetaSets            []string
	reflowMetaSrcKeys         []string
	reflowMetaDerived         []string
	reflowMetaMissing         string
	reflowMetaContent         bool
	reflowMetaStorage         string
	reflowMetaSuffix          string
	reflowSymlinks            string
	reflowHidden              string
	reflowExcludes            []string
	reflowPreserve            bool
	reflowSrcFailure          string

	reflowSrcRegion     string
	reflowSrcProfile    string
	reflowSrcEndpoint   string
	reflowSrcGCPProject string
	reflowDstRegion     string
	reflowDstProfile    string
	reflowDstEndpoint   string
	reflowDstGCPProject string
)

var (
	newReflowStateStore = func(ctx context.Context, cfg reflowstate.Config) (reflowStateStore, error) {
		return reflowstate.Open(ctx, cfg)
	}
)

func init() {
	transferCmd.AddCommand(transferReflowCmd)

	transferReflowCmd.Flags().BoolVar(&reflowStdin, "stdin", false, "Read selection from stdin")
	transferReflowCmd.Flags().StringVar(&reflowDest, "dest", "", "Destination base URI (prefix), e.g. s3://bucket/base/ or file:///tmp/out/")
	transferReflowCmd.Flags().StringVar(&reflowRewriteFrom, "rewrite-from", "", "Rewrite source template (segment captures)")
	transferReflowCmd.Flags().StringVar(&reflowRewriteTo, "rewrite-to", "", "Rewrite destination template (segment renders)")
	transferReflowCmd.Flags().IntVar(&reflowParallel, "parallel", 16, "Requested concurrent copy ceiling")
	transferReflowCmd.Flags().BoolVar(&reflowNoAdaptive, "no-adaptive", false, "Disable adaptive concurrency and run fixed at the resource-capped --parallel ceiling")
	transferReflowCmd.Flags().StringVar(&reflowMemoryBudget, "memory-budget", "", "Memory budget governing transfer retry buffering and concurrency sizing — not total process or provider-SDK memory (e.g. 8GiB; min 64MiB, max 4TiB; values above the detected memory limit are clamped to it; omitted: 25% of the detected limit)")
	transferReflowCmd.Flags().BoolVar(&reflowDryRun, "dry-run", false, "Emit planned mappings without writing")
	transferReflowCmd.Flags().BoolVar(&reflowRequireSourceMatch, "require-source-match", false, "Bind every source read to the expected input revision token via conditional/pinned read; refuse if the source provider lacks RevisionGetter or if an input line lacks a token")
	transferReflowCmd.Flags().BoolVar(&reflowRequireCreateOnly, "require-create-only", false, "Refuse before any user-key write unless If-Absent create-only publication is verified for destination and sidecar roots; rejects overwrite, overwrite-if-source-newer, and quarantine modes; writes provenance sidecars conditionally with byte-compare on conflict")
	transferReflowCmd.Flags().BoolVar(&reflowResume, "resume", false, "Resume an item-checkpoint run: re-supply the full original invocation plus the same --checkpoint path (do not combine with --resume-run)")
	transferReflowCmd.Flags().StringVar(&reflowResumeRun, "resume-run", "", "Resume by operation run id from a resumable failure hint: restores checkpointed config and rejects foreground flags such as --checkpoint, --dest, or source args (use --resume + --checkpoint for an explicit DB path)")
	transferReflowCmd.Flags().StringVar(&reflowRunID, "run-id", "", "Use a specific run id for a new run (default: a generated id). Must be a single safe identifier segment (letters, digits, '.', '-', '_'; no path separators or '..'). Provenance run.run_id and the checkpoint key derive from it; reusing an id targets that run's existing checkpoint")
	transferReflowCmd.Flags().StringVar(&reflowCheckpoint, "checkpoint", "", "Item-checkpoint SQLite DB path; pair with --resume and the full original args (not with --resume-run)")
	transferReflowCmd.Flags().BoolVar(&reflowOverwrite, "overwrite", false, "Allow overwriting destination objects")
	transferReflowCmd.Flags().StringVar(&reflowOnCollision, "on-collision", reflowCollisionSkip, "Collision policy: skip-if-duplicate|fail|overwrite|quarantine|overwrite-if-source-newer (log is a deprecated alias)")
	transferReflowCmd.Flags().StringVar(&reflowDestPrecheck, "dest-precheck", reflowpkg.DestPrecheckNone, "Pre-copy destination check: none|head (head skips metadata-equal duplicates via destination HEAD without reading source bytes; pair with --s3-etag-semantics=md5 for S3 LIST, JSONL, or custom endpoints, otherwise auto emits REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG and falls back to streaming)")
	transferReflowCmd.Flags().StringVar(&reflowS3ETagSemantics, "s3-etag-semantics", reflowpkg.S3ETagSemanticsAuto, "S3 single-part 32-hex ETag qualification: auto|md5 (auto trusts only adapter-proven native AWS S3 plaintext-MD5 headers; md5 asserts plaintext-MD5 ETags for eligible S3 LIST/JSONL sources and custom endpoints—do not use with non-MD5 S3-compatible ETags or unprobed SSE-KMS/SSE-C sources; always overridden if HEAD reports KMS, SSE-C, or directory buckets)")
	transferReflowCmd.Flags().StringVar(&reflowCollQuar, "collision-quarantine-prefix", "", "Relative destination prefix for --on-collision=quarantine")
	transferReflowCmd.Flags().StringVar(&reflowProvenance, "provenance", provenanceModeNone, "Provenance mode: none|sidecar")
	transferReflowCmd.Flags().StringVar(&reflowProvRoot, "provenance-sidecar-root", "", "Sidecar root URI for mirrored-root provenance placement (must end in /)")
	transferReflowCmd.Flags().StringVar(&reflowProvSuffix, "provenance-suffix", provenanceSuffix, "Sidecar key suffix (default .gnb.json)")
	transferReflowCmd.Flags().StringVar(&reflowProvOnError, "provenance-on-write-error", provenanceErrorWarn, "Sidecar write failure policy: warn|fail")
	transferReflowCmd.Flags().BoolVar(&reflowProvUnsafe, "allow-unsafe-suffix", false, "Allow a provenance suffix that collides with common data extensions")
	transferReflowCmd.Flags().StringVar(&reflowMetaPolicy, "metadata-policy", metadataPolicyClear, "Destination user metadata policy: clear|preserve|merge")
	transferReflowCmd.Flags().StringArrayVar(&reflowMetaSets, "metadata-set", nil, "Destination user metadata key=value override; repeatable; keys are normalized to lower case")
	transferReflowCmd.Flags().StringArrayVar(&reflowMetaSrcKeys, "metadata-set-from-source-key", nil, "Destination user metadata dest=source-key projection from each source object's metadata; repeatable")
	transferReflowCmd.Flags().StringArrayVar(&reflowMetaDerived, "metadata-set-from-source-derived", nil, "Destination user metadata dest=expression projection from each source object; repeatable")
	transferReflowCmd.Flags().StringVar(&reflowMetaMissing, "metadata-on-missing-source", metadataMissingSkip, "Per-object metadata missing/unsupported value policy: skip|fail|empty")
	transferReflowCmd.Flags().BoolVar(&reflowMetaContent, "preserve-content-type", false, "Preserve the source Content-Type on destination objects")
	transferReflowCmd.Flags().StringVar(&reflowMetaStorage, "destination-storage-class", "", "Destination storage class, or propagate to copy source storage class")
	transferReflowCmd.Flags().StringVar(&reflowMetaSuffix, "metadata-sidecar-suffix", providerfile.DefaultMetadataSidecarSuffix, "File destination metadata sidecar suffix")
	transferReflowCmd.Flags().StringVar(&reflowSymlinks, "symlinks", reflowSymlinkSkip, "File source symlink policy: skip|follow")
	transferReflowCmd.Flags().StringVar(&reflowHidden, "hidden", reflowHiddenSkip, "File source hidden path policy: skip|include")
	transferReflowCmd.Flags().StringArrayVar(&reflowExcludes, "exclude", nil, "File source exclusion glob relative to source root; repeatable.")
	transferReflowCmd.Flags().BoolVar(&reflowPreserve, "preserve-mode", false, "Preserve Unix mode bits for file:// source to file:// destination; warns and no-ops for other cells")
	transferReflowCmd.Flags().StringVar(&reflowSrcFailure, "on-source-failure", reflowSourceFailSkip, "Source failure policy: skip|fail")

	transferReflowCmd.Flags().StringVar(&reflowSrcRegion, "src-region", "", "Source AWS region")
	transferReflowCmd.Flags().StringVar(&reflowSrcProfile, "src-profile", "", "Source AWS profile")
	transferReflowCmd.Flags().StringVar(&reflowSrcEndpoint, "src-endpoint", "", "Source custom S3 endpoint")
	transferReflowCmd.Flags().StringVar(&reflowSrcGCPProject, "src-gcp-project", "", "Source GCP project hint for GCS")
	transferReflowCmd.Flags().StringVar(&reflowDstRegion, "dest-region", "", "Destination AWS region")
	transferReflowCmd.Flags().StringVar(&reflowDstProfile, "dest-profile", "", "Destination AWS profile")
	transferReflowCmd.Flags().StringVar(&reflowDstEndpoint, "dest-endpoint", "", "Destination custom S3 endpoint")
	transferReflowCmd.Flags().StringVar(&reflowDstGCPProject, "dest-gcp-project", "", "Destination GCP project hint for GCS")

	_ = viper.BindPFlag("memory_budget", transferReflowCmd.Flags().Lookup("memory-budget"))
	_ = viper.BindPFlag("on_collision", transferReflowCmd.Flags().Lookup("on-collision"))
	_ = viper.BindPFlag("collision_quarantine_prefix", transferReflowCmd.Flags().Lookup("collision-quarantine-prefix"))
	_ = viper.BindPFlag("provenance.mode", transferReflowCmd.Flags().Lookup("provenance"))
	_ = viper.BindPFlag("provenance.sidecar_root", transferReflowCmd.Flags().Lookup("provenance-sidecar-root"))
	_ = viper.BindPFlag("provenance.suffix", transferReflowCmd.Flags().Lookup("provenance-suffix"))
	_ = viper.BindPFlag("provenance.on_write_error", transferReflowCmd.Flags().Lookup("provenance-on-write-error"))
	_ = viper.BindPFlag("provenance.allow_unsafe_suffix", transferReflowCmd.Flags().Lookup("allow-unsafe-suffix"))
	_ = viper.BindPFlag("metadata.policy", transferReflowCmd.Flags().Lookup("metadata-policy"))
	_ = viper.BindPFlag("metadata.set", transferReflowCmd.Flags().Lookup("metadata-set"))
	_ = viper.BindPFlag("metadata.set_from_source_key", transferReflowCmd.Flags().Lookup("metadata-set-from-source-key"))
	_ = viper.BindPFlag("metadata.set_from_source_derived", transferReflowCmd.Flags().Lookup("metadata-set-from-source-derived"))
	_ = viper.BindPFlag("metadata.on_missing_source", transferReflowCmd.Flags().Lookup("metadata-on-missing-source"))
	_ = viper.BindPFlag("metadata.preserve_content_type", transferReflowCmd.Flags().Lookup("preserve-content-type"))
	_ = viper.BindPFlag("metadata.destination_storage_class", transferReflowCmd.Flags().Lookup("destination-storage-class"))
	_ = viper.BindPFlag("metadata.sidecar_suffix", transferReflowCmd.Flags().Lookup("metadata-sidecar-suffix"))
	_ = viper.BindPFlag("source.symlinks", transferReflowCmd.Flags().Lookup("symlinks"))
	_ = viper.BindPFlag("source.hidden", transferReflowCmd.Flags().Lookup("hidden"))
	_ = viper.BindPFlag("source.exclude", transferReflowCmd.Flags().Lookup("exclude"))
	_ = viper.BindPFlag("source.preserve_mode", transferReflowCmd.Flags().Lookup("preserve-mode"))
	_ = viper.BindPFlag("source.on_failure", transferReflowCmd.Flags().Lookup("on-source-failure"))

}

func validateTransferReflowArgs(cmd *cobra.Command, args []string) error {
	resumeRun, _ := cmd.Flags().GetString("resume-run")
	if strings.TrimSpace(resumeRun) != "" {
		if len(args) > 0 {
			return fmt.Errorf("do not provide source-uri arguments with --resume-run")
		}
		return nil
	}
	stdin, _ := cmd.Flags().GetBool("stdin")
	if stdin {
		if len(args) > 0 {
			return fmt.Errorf("when using --stdin, do not provide source-uri arguments")
		}
		return nil
	}
	if len(args) != 1 {
		return fmt.Errorf("requires exactly 1 argument: [source-uri] (or use --stdin)")
	}
	return nil
}

// reflowRunIDPattern bounds an operator-supplied run id to a single safe path
// segment (letters, digits, '.', '-', '_'; must start alphanumeric; <=128 chars).
var reflowRunIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// validateReflowRunID enforces that a caller-supplied --run-id is a single safe
// identifier segment before it is joined into the checkpoint path or used as the
// run identity. An empty value selects a generated id. It rejects path
// separators, dot segments, traversal ('..'), absolute forms, control characters,
// and over-long values, so --run-id cannot escape the run root.
func validateReflowRunID(runID string) error {
	if runID == "" {
		return nil
	}
	if strings.Contains(runID, "..") || !reflowRunIDPattern.MatchString(runID) {
		return fmt.Errorf("--run-id must be a single safe identifier segment (letters, digits, '.', '-', '_'; no path separators or '..'): %q", runID)
	}
	return nil
}

func runTransferReflow(cmd *cobra.Command, args []string) (retErr error) {
	// Once the run header has been written, every non-zero exit ends with
	// exactly one terminal operation error record. Paths that do not write one
	// themselves (setup failures after the header, resume bookkeeping after
	// the inner run) are covered here.
	term := &reflowTerminalState{}
	previousCtx := cmd.Context()
	cmd.SetContext(withReflowTerminalState(previousCtx, term))
	defer cmd.SetContext(previousCtx)
	defer func() {
		if retErr != nil {
			term.emitFallback(cmd.OutOrStdout(), retErr)
		}
	}()
	ctx := cmd.Context()
	// Readonly mode refuses any copy execution, on every execution path and on
	// resume, before a run header, checkpoint or provider exists. Dry runs
	// remain allowed; a resume always copies (it restores dry-run off from the
	// checkpoint), so it is refused even with --dry-run.
	resumeRun := strings.TrimSpace(reflowResumeRun)
	if IsReadOnly() && (!reflowDryRun || resumeRun != "") {
		return exitError(foundry.ExitInvalidArgument, "readonly mode enabled: refusing to execute transfer reflow", fmt.Errorf("use --dry-run or disable --readonly"))
	}
	if resumeRun != "" {
		return runTransferReflowResume(ctx, cmd, resumeRun)
	}
	runID := strings.TrimSpace(reflowRunID)
	// Validate before any checkpoint-path resolution, state-store open, or provider
	// construction, so an unsafe run id is refused with zero side effects.
	if err := validateReflowRunID(runID); err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid --run-id", err)
	}
	return runTransferReflowWithRunID(cmd, args, runID)
}

func runTransferReflowWithRunID(cmd *cobra.Command, args []string, runID string) error {
	ctx, cancelWork := context.WithCancel(cmd.Context())
	defer cancelWork()
	// Record when an external interruption (signal, parent deadline) was first
	// observed, so the terminal error record carries detection time.
	term := reflowTerminalStateFrom(cmd.Context())
	stopInterruptClock := context.AfterFunc(cmd.Context(), func() {
		term.noteInterrupted(time.Now().UTC())
	})
	defer stopInterruptClock()
	if reflowParallel < 1 {
		return exitError(foundry.ExitInvalidArgument, "Invalid --parallel value", fmt.Errorf("parallel must be >= 1"))
	}
	memoryBudgetBytes, err := resolveReflowMemoryBudgetBytes(cmd)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid --memory-budget value", err)
	}
	if reflowResume && strings.TrimSpace(reflowCheckpoint) == "" {
		return exitError(foundry.ExitInvalidArgument, "Invalid --resume usage", fmt.Errorf("--resume requires --checkpoint"))
	}
	if strings.TrimSpace(reflowDest) == "" {
		return exitError(foundry.ExitInvalidArgument, "Missing --dest", fmt.Errorf("--dest is required"))
	}
	rewriteFromSet := strings.TrimSpace(reflowRewriteFrom) != ""
	rewriteToSet := strings.TrimSpace(reflowRewriteTo) != ""
	if !reflowStdin || rewriteFromSet || rewriteToSet {
		if !rewriteFromSet {
			return exitError(foundry.ExitInvalidArgument, "Missing --rewrite-from", fmt.Errorf("--rewrite-from is required when --rewrite-to is set or when not using --stdin"))
		}
		if !rewriteToSet {
			return exitError(foundry.ExitInvalidArgument, "Missing --rewrite-to", fmt.Errorf("--rewrite-to is required when --rewrite-from is set or when not using --stdin"))
		}
	}
	collCfg, err := resolveCollisionConfig(cmd)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid collision configuration", err)
	}
	destPrecheckMode, err := reflowpkg.NormalizeDestPrecheck(reflowDestPrecheck)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid --dest-precheck value", err)
	}
	s3ETagSemanticsMode, err := reflowpkg.NormalizeS3ETagSemantics(reflowS3ETagSemantics)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid --s3-etag-semantics value", err)
	}
	if collCfg.DeprecatedLog {
		_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "warning: --on-collision=log is deprecated; use --on-collision=skip-if-duplicate")
	}
	if collCfg.Mode == reflowCollisionOver && !reflowOverwrite {
		return exitError(foundry.ExitInvalidArgument, "Overwrite not enabled", fmt.Errorf("--on-collision=overwrite requires --overwrite"))
	}
	if reflowRequireCreateOnly {
		if reflowOverwrite {
			return exitError(foundry.ExitInvalidArgument, "Invalid create-only configuration", fmt.Errorf("--require-create-only cannot be combined with --overwrite"))
		}
		if err := reflowpkg.RequireCreateOnlyCollisionMode(collCfg.Mode); err != nil {
			return exitError(foundry.ExitInvalidArgument, "Invalid create-only configuration", err)
		}
	}
	destSpec, err := parseReflowDest(reflowDest)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid --dest URI", err)
	}
	if destSpec.Provider == string(provider.ProviderS3) {
		destSpec.Region = reflowDstRegion
		destSpec.Endpoint = reflowDstEndpoint
		destSpec.Profile = reflowDstProfile
		destSpec.ForcePathStyle = reflowDstEndpoint != ""
	}
	if destSpec.Provider == string(provider.ProviderGCS) {
		destSpec.GCPProject = strings.TrimSpace(reflowDstGCPProject)
	}
	destURI := destSpec.BaseURI
	concurrencyCfg := reflowpkg.ResolveConcurrencyWithBudget(reflowParallel, !reflowNoAdaptive, reflowResourceProbeForRun, memoryBudgetBytes)
	concurrencyLimiter := reflowpkg.NewConcurrencyLimiter(concurrencyCfg)

	metaCfg, err := resolveMetadataConfig(cmd)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid metadata configuration", err)
	}
	srcCfg, err := resolveSourceConfig(cmd)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid source configuration", err)
	}

	provCfg, err := resolveProvenanceConfig(cmd, destSpec)
	if err != nil {
		return exitError(foundry.ExitInvalidArgument, "Invalid provenance configuration", err)
	}
	emitProvenancePlacementWarnings(cmd.ErrOrStderr(), destSpec, provCfg)

	var rewrite *transfer.ReflowRewrite
	if rewriteFromSet && rewriteToSet {
		rewrite, err = transfer.CompileReflowRewrite(reflowRewriteFrom, reflowRewriteTo)
		if err != nil {
			return exitError(foundry.ExitInvalidArgument, "Invalid rewrite templates", err)
		}
	}
	cmd.SilenceUsage = true

	// Bounded, replayable first-record sniff — the honest pre-execution refusal
	// boundary. It runs before the JSONL writer, the checkpoint store, and any
	// provider is constructed, so an unsupported stdin record is refused with no
	// record emitted and no I/O, rather than silently falling through to the CLI
	// pool. The replay reader carries the full stream to the engine or pool below.
	reflowInput := cmd.InOrStdin()
	firstRecordClass := firstRecordEngineReady
	if reflowStdin {
		var (
			refusalReason string
			classifyErr   error
		)
		reflowInput, firstRecordClass, refusalReason, classifyErr = classifyTransferReflowFirstRecord(reflowInput)
		if classifyErr != nil {
			return exitError(foundry.ExitInvalidArgument, "Failed to read input", classifyErr)
		}
		if firstRecordClass == firstRecordRefuse {
			return exitError(foundry.ExitInvalidArgument, "Unsupported reflow input", errors.New(refusalReason))
		}
	}

	jobID := strings.TrimSpace(runID)
	if jobID == "" {
		jobID = uuid.New().String()
	}
	// The run identity is known from here, so a provider connection failure
	// during setup can still end with a terminal record.
	term.prepare(jobID, reflowDryRun)
	w := output.NewJSONLWriter(cmd.OutOrStdout(), jobID, destSpec.Provider)
	defer func() { _ = w.Close() }()
	if err := emitReflowConcurrencyClampWarning(ctx, w, cmd.ErrOrStderr(), concurrencyCfg); err != nil {
		return exitError(foundry.ExitFileWriteError, "Failed to write concurrency warning", err)
	}

	checkpointPath, err := resolveReflowCheckpointPath(jobID)
	if err != nil {
		return exitError(foundry.ExitFileWriteError, "Failed to resolve checkpoint path", err)
	}
	if strings.TrimSpace(reflowCheckpoint) != "" {
		checkpointPath = reflowCheckpoint
	}
	checkpointCfg := transferReflowCheckpointConfigFromEffective(args, checkpointPath, collCfg, metaCfg, srcCfg, provCfg, memoryBudgetBytes)

	rawState, err := newReflowStateStore(ctx, reflowstate.Config{Path: checkpointPath})
	if err != nil {
		return exitError(foundry.ExitFileWriteError, "Failed to open checkpoint", err)
	}
	state := reflowStateStore(&sanitizingReflowStateStore{reflowStateStore: rawState})
	defer func() { _ = state.Close() }()

	cpCreateOnly, cpErr := state.RequireCreateOnly(ctx)
	if cpErr != nil {
		return exitError(foundry.ExitFileWriteError, "Failed to read checkpoint create-only state", cpErr)
	}
	if cpCreateOnly && !reflowRequireCreateOnly {
		return emitReflowConfigError(ctx, w, "Checkpoint requires --require-create-only; refusing to use without it", opcheckpoint.ErrIdentityMismatch, map[string]any{
			"reason": "checkpoint_identity_mismatch",
		})
	}
	if !cpCreateOnly && reflowRequireCreateOnly {
		hasDone, doneErr := state.HasDoneItems(ctx)
		if doneErr != nil {
			return exitError(foundry.ExitFileWriteError, "Failed to inspect checkpoint completion state", doneErr)
		}
		if hasDone {
			return emitReflowConfigError(ctx, w, "Checkpoint already has completed or skipped items written without --require-create-only; refusing to use with --require-create-only", opcheckpoint.ErrIdentityMismatch, map[string]any{
				"reason": "checkpoint_identity_mismatch",
			})
		}
	}

	var (
		srcProv             provider.Provider
		dstProv             provider.Provider
		sidecarProv         provider.Provider
		srcProviderIdentity string
		preserveWarned      bool
		provMu              sync.Mutex
	)
	dstProv, err = newDestProvider(ctx, destSpec, metaCfg, concurrencyCfg)
	if err != nil {
		term.markProviderSetupFailed()
		return exitError(foundry.ExitExternalServiceUnavailable, "Failed to connect to destination provider", err)
	}
	defer func() {
		provMu.Lock()
		toCloseSrc := srcProv
		toCloseDst := dstProv
		toCloseSidecar := sidecarProv
		provMu.Unlock()
		if toCloseSrc != nil {
			_ = toCloseSrc.Close()
		}
		if toCloseDst != nil {
			_ = toCloseDst.Close()
		}
		if toCloseSidecar != nil && toCloseSidecar != toCloseDst {
			_ = toCloseSidecar.Close()
		}
	}()
	if err := ensureMetadataCapability(dstProv, destSpec.Provider, metaCfg); err != nil {
		return emitReflowConfigError(ctx, w, "Invalid metadata configuration", err, map[string]any{
			"missing_capability": "MetadataAwarePutter",
			"flags":              metadataCapabilityFlags(metaCfg),
			"provider":           destSpec.Provider,
		})
	}
	if err := ensureCollisionCapability(dstProv, destSpec.Provider, collCfg); err != nil {
		return emitReflowConfigError(ctx, w, "Invalid collision configuration", err, map[string]any{
			"missing_capability": collisionMissingCapabilityLabel(err),
			"on_collision":       collCfg.Mode,
			"provider":           destSpec.Provider,
		})
	}

	if reflowDryRun && isObjectStoreProvider(destSpec.Provider) {
		if err := runObjectStoreReflowDryRunPreflight(ctx, w, dstProv, destSpec); err != nil {
			return exitError(foundry.ExitExternalServiceUnavailable, "Destination write preflight failed", err)
		}
	}
	enginePlan := planTransferReflowEngineAdapter(ctx, reflowInput, firstRecordClass, positionalReflowSource(args), destSpec, dstProv, collCfg, metaCfg, provCfg, concurrencyCfg, state, jobID)
	reflowInput = enginePlan.input
	// Structural exclusivity: an enabled (plan-vetted) plan returns here, so the
	// CLI-pool body below is reachable only for a disabled/fallback plan. The
	// helper fails closed on any engine error — an ErrNotImplemented is contract
	// drift, never a pool fall-through.
	if enginePlan.enabled {
		// The engine writes the run header through its event sink, which marks
		// the run as started for the terminal record contract.
		engineErr := runEnabledTransferReflowEngine(ctx, enginePlan, runTransferReflowViaEngine, w, checkpointPath, reflowResume, provCfg, metaCfg)
		// Sterile checkpoint-writer diagnostics after engine summary (checkpoint measure).
		emitCheckpointWriterStatsIfPresent(context.Background(), w, state)
		// The terminal operation error record is the last stdout line.
		term.flushPending(cmd.OutOrStdout())
		return engineErr
	}
	if reflowRequireSourceMatch && !reflowDryRun {
		var preflightURI *uri.ObjectURI
		var preflightVersionPresent bool
		var preflightVersionID string
		if !reflowStdin && len(args) > 0 {
			parsed, parseErr := uri.ParseURI(args[0])
			if parseErr != nil {
				return emitReflowConfigError(ctx, w, "Invalid source URI", parseErr, map[string]any{
					"reason": "invalid_source_uri",
				})
			}
			preflightURI = parsed
		} else if reflowStdin && reflowInput != nil {
			var peekErr error
			preflightURI, preflightVersionPresent, preflightVersionID, reflowInput, peekErr = peekCLIReflowFirstSourceURI(reflowInput)
			if peekErr != nil {
				if provider.IsReplayUnverifiable(peekErr) {
					return emitReflowConfigError(ctx, w, "source preflight failed for --require-source-match", peekErr, map[string]any{
						"reason":             "replay_unverifiable",
						"missing_capability": "RevisionGetter",
					})
				}
				return exitError(foundry.ExitInvalidArgument, "Failed to read reflow input", peekErr)
			}
		}
		if preflightURI != nil {
			if (preflightVersionPresent || preflightVersionID != "") && (strings.TrimSpace(preflightVersionID) == "" || preflightVersionID == "null" || !reflowpkg.ProviderSupportsNativeVersion(preflightURI.Provider)) {
				replayErr := &reflowpkg.ReplayUnverifiableError{Provider: preflightURI.Provider, Err: provider.ErrReplayUnverifiable}
				return emitReflowConfigError(ctx, w, "source provider does not support native source_version_id", replayErr, map[string]any{
					"reason":   "replay_unverifiable",
					"provider": preflightURI.Provider,
				})
			}
			pNew, pErr := newSourceProvider(ctx, preflightURI, concurrencyCfg)
			if pErr != nil {
				term.markProviderSetupFailed()
				return exitError(foundry.ExitExternalServiceUnavailable, "Failed to connect to source provider", pErr)
			}
			if _, ok := pNew.(provider.RevisionGetter); !ok {
				_ = pNew.Close()
				replayErr := &reflowpkg.ReplayUnverifiableError{Provider: preflightURI.Provider, Err: provider.ErrReplayUnverifiable}
				return emitReflowConfigError(ctx, w, "source provider does not support --require-source-match", replayErr, map[string]any{
					"reason":             "replay_unverifiable",
					"missing_capability": "RevisionGetter",
					"provider":           preflightURI.Provider,
				})
			}
			srcProv = pNew
			srcProviderIdentity = reflowSourceIdentity(preflightURI)
		}
	}
	emitCLICreateOnlyRefusal := func(createOnlyErr *reflowpkg.CreateOnlyUnverifiedError) error {
		term.markProviderSetupFailed()
		code := reflowErrCode(createOnlyErr)
		reason := reflowReasonForErr(createOnlyErr, code)
		details := map[string]any{
			"reason": reason,
			"root":   createOnlyErr.Root,
			"flag":   "--require-create-only",
		}
		if createOnlyErr.Provider != "" {
			details["provider"] = createOnlyErr.Provider
		}
		// Never interpolate raw ProviderError text (which may carry bucket/key) into error.v1.
		_ = emitReflowErrorWithCode(ctx, w, code, "", createOnlyErr.Error(), nil, details)
		class := reflowClassForCode(code)
		cause := &opcheckpoint.ErrorCause{
			Code:        code,
			Reason:      reason,
			Message:     "create-only publication capability could not be verified",
			Resumable:   false,
			Disposition: reflowOperationCauseDispositionNoCheckpt,
		}
		_ = term.emit(cmd.OutOrStdout(), class, cause, nil, time.Now().UTC(), false)
		return exitError(foundry.ExitFailure, "Create-only publication capability could not be verified", createOnlyErr)
	}

	var ifAbsentCapability reflowIfAbsentCapability
	if reflowRequireCreateOnly {
		if destSpec.Provider == string(provider.ProviderFile) {
			return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
				Root:     "destination",
				Provider: destSpec.Provider,
				Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_unsupported",
			})
		}
		if provCfg.enabled() && provCfg.PlacementMode == provenancePlaceMirror && provCfg.SidecarRoot != nil && provCfg.SidecarRoot.Provider == string(provider.ProviderFile) {
			return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
				Root:     "sidecar",
				Provider: provCfg.SidecarRoot.Provider,
				Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_unsupported",
			})
		}
		if isObjectStoreProvider(destSpec.Provider) && !reflowpkg.IsCanonicalObjectStoreKeyPrefix(destSpec.Prefix) {
			return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
				Root:     "destination",
				Provider: destSpec.Provider,
				Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_noncanonical_prefix",
			})
		}
		if provCfg.enabled() && provCfg.PlacementMode == provenancePlaceMirror && provCfg.SidecarRoot != nil && isObjectStoreProvider(provCfg.SidecarRoot.Provider) && !reflowpkg.IsCanonicalObjectStoreKeyPrefix(provCfg.SidecarRoot.Prefix) {
			return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
				Root:     "sidecar",
				Provider: provCfg.SidecarRoot.Provider,
				Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_noncanonical_prefix",
			})
		}
		if reflowDryRun {
			ifAbsentCapability = detectReflowIfAbsentCapability(ctx, dstProv, destSpec, collCfg, true)
			ifAbsentCapability.FallbackActive = false
			ifAbsentCapability.CreateOnlyRequested = true
			ifAbsentCapability.CreateOnlyVerified = reflowpkg.BoolPtr(false)
		} else {
			isFileSidecarMirror := provCfg.enabled() && provCfg.PlacementMode == provenancePlaceMirror && provCfg.SidecarRoot != nil && provCfg.SidecarRoot.Provider == string(provider.ProviderFile)
			if isFileSidecarMirror && provCfg.SidecarRoot.BaseDir != destSpec.BaseDir {
				pNew, sErr := newDestProvider(ctx, provCfg.SidecarRoot, metaCfg, concurrencyCfg)
				if sErr != nil {
					term.markProviderSetupFailed()
					return exitError(foundry.ExitExternalServiceUnavailable, "Failed to connect to provenance sidecar provider", sErr)
				}
				sidecarProv = pNew
			} else {
				sidecarProv = dstProv
			}
			destProbePrefix := reflowProbePrefix(destSpec)
			var (
				sidecarProbePrefix string
				distinctSidecar    bool
			)
			if provCfg.enabled() && provCfg.PlacementMode == provenancePlaceMirror && provCfg.SidecarRoot != nil {
				sidecarProbePrefix = reflowpkg.ProbePrefixForKeyPrefix(provCfg.SidecarRoot.Prefix)
				distinctSidecar = isFileSidecarMirror || sidecarProbePrefix != destProbePrefix
			}
			needSidecarReadOnDst := provCfg.enabled() && !distinctSidecar
			if capErr := reflowpkg.RequireCreateOnlyCapability(dstProv, needSidecarReadOnDst); capErr != nil {
				return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
					Root:     "destination",
					Provider: destSpec.Provider,
					Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
					Reason:   "create_only_unsupported",
					Err:      capErr,
				})
			}
			destCap, destRawErr := reflowpkg.ProbeIfAbsentForRoot(ctx, dstProv, destProbePrefix)
			if err := emitIfAbsentProbeCleanupWarning(ctx, w, collCfg, destSpec, reflowIfAbsentCapabilityFromEngine(destCap)); err != nil {
				return exitError(foundry.ExitFileWriteError, "Failed to write IfAbsent probe cleanup warning", err)
			}
			if destCap.ProbeStatus != preflight.IfAbsentProbeHonored {
				return emitCLICreateOnlyRefusal(reflowpkg.BuildCreateOnlyRefusalError("destination", destSpec.Provider, destCap, destRawErr))
			}
			if distinctSidecar {
				if capErr := reflowpkg.RequireCreateOnlyCapability(sidecarProv, true); capErr != nil {
					return emitCLICreateOnlyRefusal(&reflowpkg.CreateOnlyUnverifiedError{
						Root:     "sidecar",
						Provider: provCfg.SidecarRoot.Provider,
						Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
						Reason:   "create_only_unsupported",
						Err:      capErr,
					})
				}
				sidecarCap, sidecarRawErr := reflowpkg.ProbeIfAbsentForRoot(ctx, sidecarProv, sidecarProbePrefix)
				if err := emitIfAbsentProbeCleanupWarningForRoot(ctx, w, collCfg, provCfg.SidecarRoot, reflowIfAbsentCapabilityFromEngine(sidecarCap), "sidecar"); err != nil {
					return exitError(foundry.ExitFileWriteError, "Failed to write IfAbsent probe cleanup warning", err)
				}
				if sidecarCap.ProbeStatus != preflight.IfAbsentProbeHonored {
					return emitCLICreateOnlyRefusal(reflowpkg.BuildCreateOnlyRefusalError("sidecar", provCfg.SidecarRoot.Provider, sidecarCap, sidecarRawErr))
				}
			}
			// Bind the checkpoint to --require-create-only only after all enabled
			// roots have been verified and before any user-key write begins.
			if setErr := state.SetRequireCreateOnly(ctx, true); setErr != nil {
				return exitError(foundry.ExitFileWriteError, "Failed to record checkpoint create-only state", setErr)
			}
			ifAbsentCapability = reflowIfAbsentCapabilityFromEngine(destCap)
			ifAbsentCapability.CreateOnlyRequested = true
			ifAbsentCapability.CreateOnlyVerified = reflowpkg.BoolPtr(true)
			ifAbsentCapability.FallbackActive = false
		}
	} else {
		ifAbsentCapability = detectReflowIfAbsentCapability(ctx, dstProv, destSpec, collCfg, reflowDryRun)
		if err := emitIfAbsentFallbackWarning(ctx, w, collCfg, destSpec, ifAbsentCapability); err != nil {
			return exitError(foundry.ExitFileWriteError, "Failed to write IfAbsent fallback warning", err)
		}
		if err := emitIfAbsentProbeCleanupWarning(ctx, w, collCfg, destSpec, ifAbsentCapability); err != nil {
			return exitError(foundry.ExitFileWriteError, "Failed to write IfAbsent probe cleanup warning", err)
		}
	}

	concurrencyLimiter.ResetOccupancyWindow()
	_ = w.WriteAny(ctx, reflowpkg.RunRecordType, reflowpkg.RunRecord{
		DestURI:             destURI,
		CheckpointPath:      checkpointPath,
		DryRun:              reflowDryRun,
		Resume:              reflowResume,
		Parallel:            reflowParallel,
		ExecutionPath:       reflowpkg.ExecutionPathCLIPool,
		ConcurrencyStats:    concurrencyLimiter.Snapshot(),
		DestPrecheck:        reflowpkg.DestPrecheckRecordValue(destPrecheckMode),
		S3ETagSemantics:     reflowpkg.S3ETagSemanticsRecordValue(s3ETagSemanticsMode),
		CreateOnlyRequested: ifAbsentCapability.CreateOnlyRequested,
		CreateOnlyVerified:  ifAbsentCapability.CreateOnlyVerified,
		Provenance:          provCfg.runConfig(),
		Metadata:            metadataRunConfig(metaCfg),
	})
	term.markStarted(jobID, reflowDryRun)

	if !reflowStdin {
		if parsed, parseErr := uri.ParseURI(args[0]); parseErr == nil {
			emitReflowSourceRunRecord(ctx, w, state, parsed)
			if parsed.Provider == string(provider.ProviderFile) {
				if _, pfErr := runFileReflowPreflight(ctx, w, parsed, destSpec, srcCfg); pfErr != nil {
					return exitError(foundry.ExitInvalidArgument, "File source preflight failed", pfErr)
				}
			}
		}
	}

	// Source providers are created after we discover the source URI shape.
	getProviders := func(srcURI *uri.ObjectURI) (provider.Provider, provider.Provider, provider.Provider, error) {
		provMu.Lock()
		defer provMu.Unlock()

		if dstProv == nil {
			pNew, err := newDestProvider(ctx, destSpec, metaCfg, concurrencyCfg)
			if err != nil {
				return nil, nil, nil, err
			}
			if err := ensureMetadataCapability(pNew, destSpec.Provider, metaCfg); err != nil {
				return nil, nil, nil, err
			}
			if err := ensureCollisionCapability(pNew, destSpec.Provider, collCfg); err != nil {
				return nil, nil, nil, err
			}
			dstProv = pNew
		}
		if sidecarProv == nil {
			if provCfg.PlacementMode == provenancePlaceMirror && provCfg.SidecarRoot != nil && provCfg.SidecarRoot.Provider == string(provider.ProviderFile) && provCfg.SidecarRoot.BaseDir != destSpec.BaseDir {
				pNew, err := newDestProvider(ctx, provCfg.SidecarRoot, metaCfg, concurrencyCfg)
				if err != nil {
					return nil, nil, nil, err
				}
				sidecarProv = pNew
			} else {
				sidecarProv = dstProv
			}
		}
		identity := reflowSourceIdentity(srcURI)
		if srcCfg.PreserveMode && !preserveWarned {
			emitPreserveModeWarning(cmd.ErrOrStderr(), srcURI.Provider, destSpec.Provider)
			preserveWarned = true
		}
		if srcProv == nil {
			pNew, err := newSourceProvider(ctx, srcURI, concurrencyCfg)
			if err != nil {
				return nil, nil, nil, err
			}
			if reflowRequireSourceMatch && !reflowDryRun {
				if _, ok := pNew.(provider.RevisionGetter); !ok {
					_ = pNew.Close()
					return nil, nil, nil, &reflowpkg.ReplayUnverifiableError{Provider: srcURI.Provider, Err: provider.ErrReplayUnverifiable}
				}
			}
			srcProv = pNew
			srcProviderIdentity = identity
		} else if srcProviderIdentity != "" && identity != "" && srcProviderIdentity != identity {
			return nil, nil, nil, fmt.Errorf("multiple source roots are not supported: got %q expected %q", identity, srcProviderIdentity)
		}
		return srcProv, dstProv, sidecarProv, nil
	}
	getInputProviders := func(srcURI *uri.ObjectURI) (provider.Provider, provider.Provider, error) {
		src, dst, _, err := getProviders(srcURI)
		return src, dst, err
	}

	var (
		invalidCount atomic.Int64
		errorCount   atomic.Int64
		fatalMu      sync.Mutex
		fatalRun     *reflowFatalRunError
	)
	stats := newReflowRunStats()
	writeReflowRecord := func(ctx context.Context, rec reflowpkg.Record) {
		stats.record(rec)
		_ = w.WriteAny(ctx, reflowpkg.RecordType, rec)
	}
	stageStats := reflowpkg.NewStageStats()
	copyObjectWithOptions := func(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey string, expectedSize int64, opts provider.PutOptions, revision *provider.SourceRevision, expectedSourceETag string, receipt *transfer.CopyReceipt) (int64, error) {
		releaseMem, err := concurrencyLimiter.ReserveCopyMemory(ctx, expectedSize)
		if err != nil {
			return 0, err
		}
		defer releaseMem()
		// Phase-split global permits across source-read and dest-write so Get of
		// object B can overlap Put of object A (same ceiling; ADR-0006 parity
		// with pkg/reflow limitedCopy).
		gate := reflowpkg.NewLimiterCopyGate(concurrencyLimiter, stageStats)
		*receipt, err = transfer.CopyObjectWithReceipt(ctx, src, dst, srcKey, dstKey, expectedSize, transfer.CopyReceiptOptions{Upload: transfer.UploadOptions{RetryBufferBytes: concurrencyLimiter.RetryBufferCap(), PutOptions: opts}, Revision: revision, ExpectedSourceETag: expectedSourceETag, Gate: gate})
		concurrencyLimiter.ObserveProviderResult(err)
		return receipt.Bytes, err
	}
	copyObjectConditionalWithOptions := func(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey string, expectedSize int64, precond provider.PutPrecondition, opts provider.PutOptions, revision *provider.SourceRevision, expectedSourceETag string, receipt *transfer.CopyReceipt) (int64, provider.PutResult, error) {
		releaseMem, err := concurrencyLimiter.ReserveCopyMemory(ctx, expectedSize)
		if err != nil {
			return 0, provider.PutResult{}, err
		}
		defer releaseMem()
		gate := reflowpkg.NewLimiterCopyGate(concurrencyLimiter, stageStats)
		*receipt, err = transfer.CopyObjectWithReceipt(ctx, src, dst, srcKey, dstKey, expectedSize, transfer.CopyReceiptOptions{Upload: transfer.UploadOptions{RetryBufferBytes: concurrencyLimiter.RetryBufferCap(), Precondition: precond, PutOptions: opts}, Revision: revision, ExpectedSourceETag: expectedSourceETag, Gate: gate})
		concurrencyLimiter.ObserveProviderResult(err)
		return receipt.Bytes, provider.PutResult{ETag: receipt.ETag, Version: receipt.Version}, err
	}
	// retryProbeHead bounds standalone HEAD probes on the adaptive limiter and
	// retries throttled attempts without holding a slot during the retry delay.
	retryProbeHead := func(ctx context.Context, p provider.Provider, key string) (*provider.ObjectMeta, error) {
		return reflowprobe.Run(ctx, concurrencyLimiter, func(ctx context.Context) (*provider.ObjectMeta, error) {
			return p.Head(ctx, key)
		})
	}
	retryProbeHeadRevision := func(ctx context.Context, p provider.Provider, key string, rev provider.SourceRevision) (*provider.ObjectMeta, error) {
		header, ok := p.(provider.RevisionHeader)
		if !ok {
			return nil, provider.ErrReplayUnverifiable
		}
		return reflowprobe.Run(ctx, concurrencyLimiter, func(ctx context.Context) (*provider.ObjectMeta, error) {
			return header.HeadRevision(ctx, key, rev)
		})
	}
	buildSourceMatchOnError := func(ctx context.Context, src provider.Provider, key, expectedETag, expectedVersionID string, bindingApplied bool, copyErr error) *reflowpkg.SourceMatchInfo {
		if !bindingApplied || !provider.IsSourceChanged(copyErr) {
			return nil
		}
		match := &reflowpkg.SourceMatchInfo{
			ExpectedETag:      reflowpkg.SafeReceiptHandle(expectedETag),
			ExpectedVersionID: reflowpkg.SafeSourceVersionID(expectedVersionID),
		}
		var etagMismatch *transfer.SourceETagMismatchError
		var providerObs interface {
			ObservedSourceRevision() (string, string)
		}
		switch {
		case errors.As(copyErr, &etagMismatch):
			match.ObservedETag = reflowpkg.SafeReceiptHandle(etagMismatch.ObservedETag)
			match.ObservedVersionID = reflowpkg.SafeSourceVersionID(etagMismatch.ObservedVersion)
		case errors.As(copyErr, &providerObs):
			obsETag, obsVer := providerObs.ObservedSourceRevision()
			match.ObservedETag = reflowpkg.SafeReceiptHandle(obsETag)
			match.ObservedVersionID = reflowpkg.SafeSourceVersionID(obsVer)
		case expectedVersionID == "":
			if headMeta, headErr := retryProbeHead(ctx, src, key); headErr == nil && headMeta != nil {
				match.ObservedETag = reflowpkg.SafeReceiptHandle(headMeta.ETag)
				match.ObservedVersionID = reflowpkg.SafeSourceVersionID(headMeta.Version)
			}
		}
		return match
	}
	retryProbeCompare := func(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey string, srcEvidence reflowpkg.SourceMetadataEvidence, destProvider, destBucket string, dstMeta *provider.ObjectMeta, revision *provider.SourceRevision, expectedSourceETag string) (bool, string, error) {
		var etagBasis string
		dup, cmpErr := reflowprobe.Run(ctx, concurrencyLimiter, func(ctx context.Context) (bool, error) {
			matched, basis, err := isDuplicateCollisionForReflow(ctx, src, dst, srcKey, dstKey, srcEvidence, destProvider, destBucket, s3ETagSemanticsMode, dstMeta, revision, expectedSourceETag)
			if err == nil {
				etagBasis = basis
			}
			return matched, err
		})
		return dup, etagBasis, cmpErr
	}
	recordFatalReflowError := func(err error) bool {
		classification := classifyTransferReflowRunErrorWithConfig(err, checkpointCfg)
		if !classification.Resumable {
			return false
		}
		fatalMu.Lock()
		defer fatalMu.Unlock()
		if fatalRun == nil {
			fatalRun = &reflowFatalRunError{
				err:        err,
				cause:      reflowOperationErrorCause(err, classification),
				detectedAt: time.Now().UTC(),
			}
			cancelWork()
		}
		return true
	}
	currentFatalReflowError := func() *reflowFatalRunError {
		fatalMu.Lock()
		defer fatalMu.Unlock()
		return fatalRun
	}
	// Per-object failures and invalid inputs are counted here and aggregated
	// into the run-level class of the terminal operation error record.
	runErrs := &term.runErrs
	noteRunError := func(err error) {
		errorCount.Add(1)
		code := reflowErrCode(err)
		runErrs.observeCodeWithReason(code, reflowReasonForErr(err, code), time.Now().UTC())
	}
	noteRunInvalid := func() {
		invalidCount.Add(1)
		runErrs.observeInvalid(time.Now().UTC())
	}

	// checkpointWriteFailed records a non-strict checkpoint-store write failure.
	// A fatal writer failure (ErrWriterFailed) means the coordinator can no longer
	// durably persist terminal state, so the FIRST such error across the whole run
	// is surfaced once above Debug (devrev#2) — a run-level durability event, not a
	// per-item detail — while ordinary, non-fatal write errors stay at Debug. It
	// does not alter control flow: strict terminals suppress their success record
	// at the call site; best-effort/auxiliary writes log here and continue.
	var firstFatalWriterOnce sync.Once
	checkpointWriteFailed := func(werr error) {
		if errors.Is(werr, reflowstate.ErrWriterFailed) {
			firstFatalWriterOnce.Do(func() {
				observability.CLILogger.Error("Reflow checkpoint writer failed; terminal acknowledgements are fail-closed for the remainder of the run", zap.Error(werr))
			})
			return
		}
		observability.CLILogger.Debug("Checkpoint write failed", zap.Error(werr))
	}

	// Workers sized to the larger domain (dest may be 2× under PR2).
	tasks := make(chan reflowTask, concurrencyCfg.EffectiveCeiling*4)
	destArbiter := newReflowDestKeyArbiter()
	var wg sync.WaitGroup
	workerCount := reflowpkg.DestAdmittedN(concurrencyCfg)
	if workerCount < concurrencyCfg.EffectiveCeiling {
		workerCount = concurrencyCfg.EffectiveCeiling
	}
	if workerCount < 1 {
		workerCount = 1
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				if ctx.Err() != nil {
					return
				}
				srcAuditURI := task.auditSourceURI()
				srcCheckpointURI := task.checkpointSourceURI()
				if task.SourceFailure != "" {
					rec := task.reflowRecord("", "", "skipped")
					rec.Reason = task.SourceFailure
					if srcCfg.OnSourceFailure == reflowSourceFailFail {
						err := errors.New(task.SourceFailure)
						noteRunError(err)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source failure", err, map[string]any{"source_uri": srcAuditURI})
						rec.Status = "failed"
					}
					writeReflowRecord(ctx, rec)
					continue
				}

				src, dst, sidecarDst, err := getProviders(task.sourceProviderURI())
				if err != nil {
					if recordFatalReflowError(err) {
						continue
					}
					noteRunError(err)
					_ = emitReflowError(context.Background(), w, task.SourceKey, "failed to connect to provider", err, map[string]any{"source_uri": srcAuditURI})
					continue
				}

				var destRel string
				if task.RoutingClass == "quarantine" {
					destRel = buildQuarantineDestRel(task.QuarantinePrefix, task.SourceKey)
				} else if task.DestRelKey != "" {
					destRel = task.DestRelKey
				} else {
					if rewrite == nil {
						noteRunInvalid()
						err := fmt.Errorf("stdin record lacks dest_rel_key and no rewrite templates were supplied")
						_ = emitReflowInputError(context.Background(), w, task.SourceKey, "destination mapping unavailable", err, map[string]any{"source_uri": srcAuditURI})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: "", SourceKey: task.SourceKey, DestKey: "", SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						continue
					}
					mapped, _, err := rewrite.ApplyWithVars(task.SourceKey, task.Vars)
					if err != nil {
						noteRunInvalid()
						_ = emitReflowError(context.Background(), w, task.SourceKey, "rewrite failed", err, map[string]any{"source_uri": srcAuditURI})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: "", SourceKey: task.SourceKey, DestKey: "", SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", ErrorCode: output.ErrCodeInternal, ErrorMessage: err.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						continue
					}
					destRel = mapped
				}

				dstKey := buildReflowDestKey(destSpec, destRel)
				dstURI := buildReflowDestURI(destSpec, dstKey)

				if reflowResume {
					done, status, err := state.ItemDone(ctx, srcCheckpointURI, dstURI)
					if err != nil {
						noteRunError(err)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint read failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
						continue
					}
					if done {
						rec := task.reflowRecord(dstURI, dstKey, "skipped")
						rec.Reason = "resume." + status
						writeReflowRecord(ctx, rec)
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "skipped", Reason: "resume." + status}); werr != nil {
							checkpointWriteFailed(werr)
						}
						continue
					}
				}

				if reflowDryRun {
					writeReflowRecord(ctx, task.reflowRecord(dstURI, dstKey, "planned"))
					continue
				}

				expectedETag := reflowpkg.NormalizeETagForCompare(task.SourceETag)
				expectedVersionID := task.SourceVersionID
				hasVersionPin := task.SourceVersionIDPresent || expectedVersionID != ""
				bindingApplied := reflowRequireSourceMatch || hasVersionPin
				var sourceRevision *provider.SourceRevision
				var expectedSourceETag string
				if hasVersionPin {
					if strings.TrimSpace(expectedVersionID) == "" || expectedVersionID == "null" || !reflowpkg.ProviderSupportsNativeVersion(task.SourceProvider) {
						replayErr := &reflowpkg.ReplayUnverifiableError{Provider: task.SourceProvider, Err: provider.ErrReplayUnverifiable}
						noteRunError(replayErr)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source provider does not support native source_version_id", replayErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "replay_unverifiable"})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", Reason: "replay_unverifiable", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: replayErr.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						rec := task.reflowRecord(dstURI, dstKey, "failed")
						rec.Reason = "replay_unverifiable"
						writeReflowRecord(ctx, rec)
						continue
					}
					sourceRevision = &provider.SourceRevision{Kind: provider.RevisionNative, Value: expectedVersionID}
					expectedSourceETag = expectedETag
				}

				if task.RejectSymlinkPath {
					sourcePath := filepath.Join(task.SourceRoot, filepath.FromSlash(task.SourceKey))
					hasSymlink, err := filePathContainsSymlink(sourcePath)
					if err != nil {
						noteRunError(err)
						if errors.Is(err, os.ErrNotExist) {
							notFoundErr := &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderFile, Key: task.SourceKey, Err: provider.ErrNotFound}
							_ = emitReflowError(context.Background(), w, task.SourceKey, "source object not found", notFoundErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "not_found"})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", Reason: "not_found", ErrorCode: output.ErrCodeNotFound, ErrorMessage: notFoundErr.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = "not_found"
							writeReflowRecord(ctx, rec)
							continue
						}
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source path validation failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						rec := task.reflowRecord(dstURI, dstKey, "failed")
						rec.Reason = "source.path.validation_failed"
						writeReflowRecord(ctx, rec)
						continue
					}
					if hasSymlink {
						err := errors.New("file source path uses a symlink")
						noteRunError(err)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source symlink refused", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						rec := task.reflowRecord(dstURI, dstKey, "failed")
						rec.Reason = "source.symlink.refused"
						writeReflowRecord(ctx, rec)
						continue
					}
				}

				writeReflowRecord(ctx, task.reflowRecord(dstURI, dstKey, "in_progress"))

				if !hasVersionPin && reflowRequireSourceMatch {
					if expectedETag == "" {
						noteRunError(reflowpkg.ErrSourceTokenMissing)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source revision token missing", reflowpkg.ErrSourceTokenMissing, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "source_token_missing"})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: task.SourceETag, SourceSize: task.SourceSize, Status: "failed", Reason: "source_token_missing", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: reflowpkg.ErrSourceTokenMissing.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						rec := task.reflowRecord(dstURI, dstKey, "failed")
						rec.Reason = "source_token_missing"
						writeReflowRecord(ctx, rec)
						continue
					}
					sourceRevision = &provider.SourceRevision{Kind: provider.RevisionETag, Value: expectedETag}
				}

				listedETag := task.SourceETag
				listedETagDigest := task.SourceETagDigest
				listedETagDisqualified := task.SourceETagDisqualified
				listedSize := task.SourceSize
				listedSizeKnown := task.SourceSizeKnown
				var sourceChangedObserved bool

				srcETag := task.SourceETag
				srcETagDigest := task.SourceETagDigest
				srcETagDisqualified := task.SourceETagDisqualified
				srcSize := task.SourceSize
				srcSizeKnown := task.SourceSizeKnown
				var sourceMeta *provider.ObjectMeta
				needsSourceHeadForCollision := collCfg.Mode == reflowCollisionSrcNew && task.SourceLastMod.IsZero()
				mandatorySourceHead := metaCfg.NeedsSourceHead() || needsSourceHeadForCollision
				zeroSizePrecheckEligible, _ := reflowpkg.QualifyPrecheckCandidate(reflowpkg.SourceMetadataEvidence{
					Provider:            task.SourceProvider,
					Bucket:              task.SourceBucket,
					ETag:                listedETag,
					ProvenETagDigest:    listedETagDigest,
					ETagDisqualified:    listedETagDisqualified,
					Size:                listedSize,
					SizeKnown:           listedSizeKnown,
					HasNativeVersionPin: hasVersionPin,
				}, destSpec.Provider, destSpec.Bucket, s3ETagSemanticsMode)
				skipOptionalZeroSizeHead := destPrecheckMode == reflowpkg.DestPrecheckHead &&
					collCfg.Mode != reflowCollisionOver &&
					!mandatorySourceHead &&
					listedSizeKnown &&
					listedSize == 0 &&
					zeroSizePrecheckEligible
				if hasVersionPin {
					if mandatorySourceHead {
						meta, err := retryProbeHeadRevision(ctx, src, task.SourceKey, *sourceRevision)
						if err == nil {
							sourceMeta = meta
							if meta.ETagDigestDisqualified {
								listedETagDisqualified = true
								listedETagDigest = ""
								srcETagDisqualified = true
								srcETagDigest = ""
							} else if meta.ETagContentDigest == "" {
								listedETagDigest = ""
								srcETagDigest = ""
							}
							if expectedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) != reflowpkg.NormalizeETagForCompare(expectedETag) {
								noteRunError(provider.ErrSourceChanged)
								match := &reflowpkg.SourceMatchInfo{
									ExpectedETag:      reflowpkg.SafeReceiptHandle(expectedETag),
									ExpectedVersionID: reflowpkg.SafeSourceVersionID(expectedVersionID),
									ObservedETag:      reflowpkg.SafeReceiptHandle(meta.ETag),
									ObservedVersionID: reflowpkg.SafeSourceVersionID(meta.Version),
								}
								_ = emitReflowError(context.Background(), w, task.SourceKey, "source changed before copy", provider.ErrSourceChanged, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "source_changed"})
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: expectedETag, SourceSize: srcSize, Status: "failed", Reason: "source_changed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: provider.ErrSourceChanged.Error()}); werr != nil {
									checkpointWriteFailed(werr)
								}
								rec := task.withSourceMeta(expectedETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
								rec.Reason = "source_changed"
								rec.SourceMatch = match
								writeReflowRecord(ctx, rec)
								continue
							}
							if (listedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) != reflowpkg.NormalizeETagForCompare(listedETag)) || (listedSizeKnown && (!meta.SizeKnown || meta.Size != listedSize)) {
								sourceChangedObserved = true
							}
							if !meta.ETagDigestDisqualified && !sourceChangedObserved && srcETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) == reflowpkg.NormalizeETagForCompare(srcETag) && meta.ETagContentDigest != "" {
								srcETagDigest = meta.ETagContentDigest
							}
							if meta.SizeKnown {
								srcSize = meta.Size
								srcSizeKnown = true
							}
							if !meta.LastModified.IsZero() {
								task.SourceLastMod = meta.LastModified
							}
						} else if recordFatalReflowError(err) {
							continue
						} else {
							noteRunError(err)
							code := reflowErrCode(err)
							reason := reflowReasonForErr(err, code)
							sourceMatch := buildSourceMatchOnError(ctx, src, task.SourceKey, expectedETag, expectedVersionID, bindingApplied, err)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "source metadata read failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": reason})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: reason, ErrorCode: code, ErrorMessage: err.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = reason
							rec.SourceMatch = sourceMatch
							writeReflowRecord(ctx, rec)
							continue
						}
					}
				} else if mandatorySourceHead || (!skipOptionalZeroSizeHead && (srcETag == "" || srcSize == 0)) {
					meta, err := retryProbeHead(ctx, src, task.SourceKey)
					if err == nil {
						sourceMeta = meta
						if meta.ETagDigestDisqualified {
							listedETagDisqualified = true
							listedETagDigest = ""
						} else if meta.ETagContentDigest == "" {
							listedETagDigest = ""
						}
						if reflowRequireSourceMatch && expectedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) != reflowpkg.NormalizeETagForCompare(expectedETag) {
							noteRunError(provider.ErrSourceChanged)
							match := &reflowpkg.SourceMatchInfo{
								ExpectedETag:      reflowpkg.SafeReceiptHandle(expectedETag),
								ObservedETag:      reflowpkg.SafeReceiptHandle(meta.ETag),
								ObservedVersionID: reflowpkg.SafeSourceVersionID(meta.Version),
							}
							_ = emitReflowError(context.Background(), w, task.SourceKey, "source changed before copy", provider.ErrSourceChanged, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "source_changed"})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: expectedETag, SourceSize: srcSize, Status: "failed", Reason: "source_changed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: provider.ErrSourceChanged.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(expectedETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = "source_changed"
							rec.SourceMatch = match
							writeReflowRecord(ctx, rec)
							continue
						}
						if (listedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) != reflowpkg.NormalizeETagForCompare(listedETag)) || (listedSizeKnown && (!meta.SizeKnown || meta.Size != listedSize)) {
							sourceChangedObserved = true
						}
						if mandatorySourceHead && !meta.ETagDigestDisqualified && !sourceChangedObserved && listedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) == reflowpkg.NormalizeETagForCompare(listedETag) && meta.ETagContentDigest != "" {
							listedETagDigest = meta.ETagContentDigest
						}
						if !bindingApplied {
							srcETag = meta.ETag
							srcETagDigest = meta.ETagContentDigest
							srcETagDisqualified = meta.ETagDigestDisqualified
						} else if meta.ETagDigestDisqualified {
							srcETagDigest = ""
							srcETagDisqualified = true
						} else if srcETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) == reflowpkg.NormalizeETagForCompare(srcETag) {
							srcETagDigest = meta.ETagContentDigest
						} else {
							srcETagDigest = ""
						}
						if meta.SizeKnown {
							srcSize = meta.Size
							srcSizeKnown = true
						}
						if !meta.LastModified.IsZero() {
							task.SourceLastMod = meta.LastModified
						}
					} else if recordFatalReflowError(err) {
						continue
					} else if mandatorySourceHead {
						noteRunError(err)
						code := reflowErrCode(err)
						reason := reflowReasonForErr(err, code)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "source metadata read failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": reason})
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: reason, ErrorCode: code, ErrorMessage: err.Error()}); werr != nil {
							checkpointWriteFailed(werr)
						}
						rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
						rec.Reason = reason
						writeReflowRecord(ctx, rec)
						continue
					}
				}
				if collCfg.Mode == reflowCollisionSrcNew && task.SourceLastMod.IsZero() {
					err := fmt.Errorf("source LastModified is required for --on-collision=%s", reflowCollisionSrcNew)
					noteRunError(err)
					_ = emitReflowError(context.Background(), w, task.SourceKey, "source metadata unavailable", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
					continue
				}
				var receipt transfer.CopyReceipt
				putOptions, err := metaCfg.PutOptions(sourceMeta)
				if err == nil && destSpec.Provider == string(provider.ProviderS3) {
					err = reflowpkg.ValidateMetadataBudget(putOptions.UserMetadata)
				}
				if err != nil {
					details := map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI}
					var budgetErr *metadataBudgetError
					if errors.As(err, &budgetErr) {
						for key, value := range budgetErr.Details() {
							details[key] = value
						}
					}
					var derivErr *metadataDerivationError
					if errors.As(err, &derivErr) {
						for key, value := range derivErr.Details() {
							details[key] = value
						}
					}
					_ = emitReflowError(context.Background(), w, task.SourceKey, "destination metadata options failed", err, details)
					if derivErr != nil && collCfg.Mode == reflowCollisionQuar {
						quarantineDestRel := buildQuarantineDestRel(collCfg.QuarantinePrefix, task.SourceKey)
						quarantineDstKey := buildReflowDestKey(destSpec, quarantineDestRel)
						quarantineDstURI := buildReflowDestURI(destSpec, quarantineDstKey)
						bytes, qerr := copyObjectWithOptions(ctx, src, dst, task.SourceKey, quarantineDstKey, srcSize, provider.PutOptions{}, sourceRevision, expectedSourceETag, &receipt)
						if qerr != nil {
							if recordFatalReflowError(qerr) {
								continue
							}
							noteRunError(qerr)
							code := reflowErrCode(qerr)
							sourceMatch := buildSourceMatchOnError(ctx, src, task.SourceKey, expectedETag, expectedVersionID, bindingApplied, qerr)
							qReason := "metadata.quarantine_copy_failed"
							if provider.IsSourceChanged(qerr) {
								qReason = "source_changed"
							} else if provider.IsNotFound(qerr) {
								qReason = "not_found"
							}
							_ = emitReflowError(context.Background(), w, task.SourceKey, "metadata quarantine copy failed", qerr, map[string]any{"source_uri": srcAuditURI, "dest_uri": quarantineDstURI, "original_dest_uri": dstURI, "reason": qReason})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: qReason, ErrorCode: code, ErrorMessage: qerr.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
							rec.Reason = qReason
							rec.RoutingClass = "quarantine"
							rec.SourceMatch = sourceMatch
							writeReflowRecord(ctx, rec)
							continue
						}
						if werr := state.NoteDestKeySource(context.Background(), quarantineDstKey, srcCheckpointURI, srcETag, srcSize); werr != nil {
							checkpointWriteFailed(werr)
						}
						destMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: quarantineDstKey, Size: bytes}}
						sidecarRef, sidecarFatal := writeProvenanceSidecar(ctx, w, sidecarDst, provCfg, destSpec, task.withSourceMeta(srcETag, srcSize), quarantineDestRel, quarantineDstKey, quarantineDstURI, destMeta, reflowRewriteTo, "quarantined", jobID, nil)
						if sidecarFatal {
							noteRunError(errReflowSidecarWriteFailed)
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeInternal, ErrorMessage: "provenance sidecar write failed"}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
							rec.Reason = "provenance.write_failed"
							rec.Bytes = bytes
							rec.RoutingClass = "quarantine"
							rec.Provenance = sidecarRef
							writeReflowRecord(ctx, rec)
							continue
						}
						if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "quarantined", Reason: "metadata.derivation.quarantined", Bytes: bytes}); werr != nil {
							// Strict terminal (matching the engine and the complete/duplicate
							// terminals): a quarantine is never acknowledged as durable on a
							// store that could not record it. Report failed (typed); resume
							// against a healthy store re-drives the quarantine.
							noteRunError(werr)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": quarantineDstURI, "original_dest_uri": dstURI})
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
							rec.Reason = "checkpoint.write_failed"
							rec.Bytes = bytes
							rec.RoutingClass = "quarantine"
							rec.Provenance = sidecarRef
							writeReflowRecord(ctx, rec)
							continue
						}
						rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "quarantined")
						rec.Reason = "metadata.derivation.quarantined"
						rec = reflowpkg.RecordWithReceipt(rec, receipt, destSpec.Provider)
						if bindingApplied {
							rec = reflowpkg.RecordWithSourceBinding(rec, receipt, expectedETag, expectedVersionID)
						}
						rec.Bytes = bytes
						rec.RoutingClass = "quarantine"
						rec.Provenance = sidecarRef
						writeReflowRecord(ctx, rec)
						continue
					}
					noteRunError(err)
					if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
						checkpointWriteFailed(werr)
					}
					continue
				}

				currentSrcEvidence := func() reflowpkg.SourceMetadataEvidence {
					return reflowpkg.SourceMetadataEvidence{
						Provider:         task.SourceProvider,
						Bucket:           task.SourceBucket,
						ETag:             srcETag,
						ProvenETagDigest: srcETagDigest,
						ETagDisqualified: srcETagDisqualified,
						Size:             srcSize,
						SizeKnown:        srcSizeKnown,
					}
				}
				var collision *reflowpkg.CollisionInfo
				var bytes int64
				var putResult provider.PutResult
				if collCfg.Mode == reflowCollisionOver {
					dstMeta, headErr := retryProbeHead(ctx, dst, dstKey)
					if headErr == nil {
						kind := collisionConflict
						if reflowpkg.IsOverwriteInformationalDuplicate(currentSrcEvidence(), destSpec.Provider, destSpec.Bucket, dstMeta) {
							kind = collisionDuplicate
						}
						collision = newCollisionInfo(kind, dstMeta, decisionOverwrite)
						if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionOverwrite, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
							checkpointWriteFailed(werr)
						}
					} else if !provider.IsNotFound(headErr) {
						if recordFatalReflowError(headErr) {
							continue
						}
						noteRunError(headErr)
						_ = emitReflowError(context.Background(), w, task.SourceKey, "destination head failed", headErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
						continue
					}
					bytes, err = copyObjectWithOptions(ctx, src, dst, task.SourceKey, dstKey, srcSize, putOptions, sourceRevision, expectedSourceETag, &receipt)
				} else {
					gate, releaseGate := destArbiter.acquire(dstKey)
					// Keep active mutexes bounded to in-flight keys; durable per-run
					// destination observations live in the checkpoint DB.
					recoverDeferredZeroSizeSource := func() (aborted bool) {
						if !skipOptionalZeroSizeHead {
							return false
						}
						skipOptionalZeroSizeHead = false
						meta, headErr := retryProbeHead(ctx, src, task.SourceKey)
						if headErr == nil && meta != nil {
							if reflowRequireSourceMatch && expectedETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) != reflowpkg.NormalizeETagForCompare(expectedETag) {
								releaseGate()
								noteRunError(provider.ErrSourceChanged)
								match := &reflowpkg.SourceMatchInfo{
									ExpectedETag:      reflowpkg.SafeReceiptHandle(expectedETag),
									ObservedETag:      reflowpkg.SafeReceiptHandle(meta.ETag),
									ObservedVersionID: reflowpkg.SafeSourceVersionID(meta.Version),
								}
								_ = emitReflowError(context.Background(), w, task.SourceKey, "source changed before copy", provider.ErrSourceChanged, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "source_changed"})
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: expectedETag, SourceSize: srcSize, Status: "failed", Reason: "source_changed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: reflowpkg.SanitizeOperationCauseMessage(provider.ErrSourceChanged)}); werr != nil {
									checkpointWriteFailed(werr)
								}
								rec := task.withSourceMeta(expectedETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
								rec.Reason = "source_changed"
								rec.SourceMatch = match
								writeReflowRecord(ctx, rec)
								return true
							}
							if !bindingApplied {
								srcETag = meta.ETag
								srcETagDigest = meta.ETagContentDigest
								srcETagDisqualified = meta.ETagDigestDisqualified
							} else if meta.ETagDigestDisqualified {
								srcETagDigest = ""
								srcETagDisqualified = true
							} else if srcETag != "" && meta.ETag != "" && reflowpkg.NormalizeETagForCompare(meta.ETag) == reflowpkg.NormalizeETagForCompare(srcETag) {
								srcETagDigest = meta.ETagContentDigest
							} else {
								srcETagDigest = ""
							}
							if meta.SizeKnown {
								srcSize = meta.Size
								srcSizeKnown = true
							}
							if !meta.LastModified.IsZero() {
								task.SourceLastMod = meta.LastModified
							}
						} else if headErr != nil && recordFatalReflowError(headErr) {
							releaseGate()
							return true
						}
						return false
					}
					if gate.observed {
						if recoverDeferredZeroSizeSource() {
							continue
						}
						err = &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderType(destSpec.Provider), Key: dstKey, Err: provider.ErrAlreadyExists}
					} else {
						observed, observedErr := state.DestKeyObserved(ctx, dstKey)
						if observedErr != nil {
							releaseGate()
							if recordFatalReflowError(observedErr) {
								continue
							}
							noteRunError(observedErr)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "destination arbitration state lookup failed", observedErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
							continue
						}
						if observed {
							gate.observed = true
							if recoverDeferredZeroSizeSource() {
								continue
							}
							err = &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderType(destSpec.Provider), Key: dstKey, Err: provider.ErrAlreadyExists}
						} else {
							var precheckResolved bool
							var precheckSkip bool
							var precheckFail error
							if destPrecheckMode == reflowpkg.DestPrecheckHead {
								listedEvidence := reflowpkg.SourceMetadataEvidence{
									Provider:              task.SourceProvider,
									Bucket:                task.SourceBucket,
									ETag:                  listedETag,
									ProvenETagDigest:      listedETagDigest,
									ETagDisqualified:      listedETagDisqualified,
									Size:                  listedSize,
									SizeKnown:             listedSizeKnown,
									SourceChangedObserved: sourceChangedObserved,
									HasNativeVersionPin:   hasVersionPin,
								}
								eligible, unqual := reflowpkg.QualifyPrecheckCandidate(listedEvidence, destSpec.Provider, destSpec.Bucket, s3ETagSemanticsMode)
								if unqual && stats.claimUnqualifiedPrecheckWarning() {
									_ = w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.UnqualifiedPrecheckETagWarning())
								}
								if eligible {
									stats.recordPrecheck()
									dstMeta, headErr := retryProbeHead(ctx, dst, dstKey)
									switch {
									case headErr == nil:
										matched, etagBasis, unqualDest := reflowpkg.MatchPrecheckDestination(listedEvidence, destSpec.Provider, destSpec.Bucket, s3ETagSemanticsMode, dstMeta)
										if unqualDest && stats.claimUnqualifiedPrecheckWarning() {
											_ = w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.UnqualifiedPrecheckETagWarning())
										}
										if matched {
											gate.observed = true
											if markErr := state.MarkDestKeyObserved(ctx, dstKey); markErr != nil {
												checkpointWriteFailed(markErr)
												_ = w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.Warning{
													Code:    "REFLOW_ARBITRATION_STATE_WRITE_FAILED",
													Message: fmt.Sprintf("destination arbitration state write failed: %s", reflowpkg.SanitizeOperationCauseMessage(markErr)),
													Key:     dstKey,
													Details: map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI},
												})
											}
											collision = reflowpkg.NewPrecheckCollisionInfo(collisionDuplicate, listedETag, listedSize, etagBasis, dstMeta)
											precheckResolved = true
											precheckSkip = true
										}
									case provider.IsNotFound(headErr):
										// Destination absent: proceed with standard write path under held gate.
									default:
										precheckResolved = true
										precheckFail = headErr
									}
								}
							}
							if precheckResolved {
								releaseGate()
								if precheckFail != nil {
									if recordFatalReflowError(precheckFail) {
										continue
									}
									noteRunError(precheckFail)
									code := reflowErrCode(precheckFail)
									reason := reflowReasonForErr(precheckFail, code)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "destination head failed", precheckFail, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": reason})
									if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: reason, ErrorCode: code, ErrorMessage: reflowpkg.SanitizeOperationCauseMessage(precheckFail)}); werr != nil {
										checkpointWriteFailed(werr)
									}
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = reason
									writeReflowRecord(ctx, rec)
									continue
								}
								if precheckSkip {
									dstMetaSize := int64(0)
									dstMetaETag := ""
									if collision.DestSizeObserved != nil {
										dstMetaSize = *collision.DestSizeObserved
									}
									dstMetaETag = collision.DestETagObserved
									dstMetaForSidecar := &provider.ObjectMeta{
										ObjectSummary: provider.ObjectSummary{
											Key:  dstKey,
											Size: dstMetaSize,
											ETag: dstMetaETag,
										},
									}
									if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionDuplicate, srcCheckpointURI, listedETag, listedSize, dstMetaETag, dstMetaSize); werr != nil {
										checkpointWriteFailed(werr)
									}
									if collCfg.Mode == reflowCollisionSkip || collCfg.Mode == reflowCollisionQuar || collCfg.Mode == reflowCollisionSrcNew {
										sidecarRef, sidecarFailReason := writeProvenanceSidecarWithMode(ctx, w, sidecarDst, provCfg, destSpec, task.withSourceMeta(listedETag, listedSize), destRel, dstKey, dstURI, dstMetaForSidecar, reflowRewriteTo, "skipped.duplicate", jobID, collision, reflowRequireCreateOnly)
										if sidecarFailReason != "" {
											noteRunError(errReflowSidecarWriteFailed)
											sidecarErrCode := reflowSidecarCheckpointErrorCode(sidecarFailReason)
											if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: listedETag, SourceSize: listedSize, Status: "failed", Reason: sidecarFailReason, ErrorCode: sidecarErrCode, ErrorMessage: "provenance sidecar write failed"}); werr != nil {
												checkpointWriteFailed(werr)
											}
											rec := task.withSourceMeta(listedETag, listedSize).reflowRecord(dstURI, dstKey, "failed")
											rec.Reason = sidecarFailReason
											rec.Provenance = sidecarRef
											writeReflowRecord(ctx, recordWithCollision(rec, collision))
											continue
										}
										if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: listedETag, SourceSize: listedSize, Status: "skipped", Reason: "collision.duplicate"}); werr != nil {
											noteRunError(werr)
											_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
											rec := task.withSourceMeta(listedETag, listedSize).reflowRecord(dstURI, dstKey, "failed")
											rec.Reason = "checkpoint.write_failed"
											rec.Provenance = sidecarRef
											writeReflowRecord(ctx, recordWithCollision(rec, collision))
											continue
										}
										stats.recordPrecheckSkip(listedSize)
										if werr := state.NoteDestKeySource(context.Background(), dstKey, srcCheckpointURI, listedETag, listedSize); werr != nil {
											checkpointWriteFailed(werr)
										}
										rec := task.withSourceMeta(listedETag, listedSize).reflowRecord(dstURI, dstKey, "skipped")
										rec.Reason = "collision.duplicate"
										rec.Provenance = sidecarRef
										writeReflowRecord(ctx, recordWithCollision(rec, collision))
										continue
									}
									dupFailErr := fmt.Errorf("destination key exists with identical content: %s", dstKey)
									noteRunError(dupFailErr)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "collision duplicate", dupFailErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "collision": collision})
									if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: listedETag, SourceSize: listedSize, Status: "failed", ErrorCode: output.ErrCodeAlreadyExists, ErrorMessage: dupFailErr.Error()}); werr != nil {
										checkpointWriteFailed(werr)
									}
									rec := task.withSourceMeta(listedETag, listedSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "collision.exists.duplicate"
									writeReflowRecord(ctx, recordWithCollision(rec, collision))
									continue
								}
							}
							if recoverDeferredZeroSizeSource() {
								continue
							}
							if ifAbsentCapability.FallbackActive {
								if reflowRequireCreateOnly {
									err = &reflowpkg.CreateOnlyUnverifiedError{
										Root:     "destination",
										Provider: destSpec.Provider,
										Code:     reflowpkg.ErrCodeCreateOnlyUnverified,
										Reason:   "create_only_unverified",
									}
								} else {
									stats.recordFallbackObject()
									_, headErr := retryProbeHead(ctx, dst, dstKey)
									switch {
									case headErr == nil:
										err = &provider.ProviderError{Op: "Head", Provider: provider.ProviderType(destSpec.Provider), Key: dstKey, Err: provider.ErrAlreadyExists}
									case provider.IsNotFound(headErr):
										bytes, err = copyObjectWithOptions(ctx, src, dst, task.SourceKey, dstKey, srcSize, putOptions, sourceRevision, expectedSourceETag, &receipt)
									default:
										err = headErr
									}
								}
							} else {
								bytes, putResult, err = copyObjectConditionalWithOptions(ctx, src, dst, task.SourceKey, dstKey, srcSize, provider.PutPrecondition{IfAbsent: true}, putOptions, sourceRevision, expectedSourceETag, &receipt)
							}
							if err == nil || isConditionalExists(err) {
								gate.observed = true
								if markErr := state.MarkDestKeyObserved(ctx, dstKey); markErr != nil {
									checkpointWriteFailed(markErr)
									_ = w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.Warning{
										Code:    "REFLOW_ARBITRATION_STATE_WRITE_FAILED",
										Message: fmt.Sprintf("destination arbitration state write failed: %s", reflowpkg.SanitizeOperationCauseMessage(markErr)),
										Key:     dstKey,
										Details: map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI},
									})
								}
							}
						}
					}
					releaseGate()
					if err != nil && isConditionalExists(err) {
						collisionDecisionPath := decisionIfAbsentHead
						sourceNewerDecisionPath := decisionHeadCompare
						if ifAbsentCapability.FallbackActive {
							collisionDecisionPath = decisionHeadFallback
							sourceNewerDecisionPath = decisionHeadFallback
						}
						dstMeta, headErr := retryProbeHead(ctx, dst, dstKey)
						if headErr != nil {
							if recordFatalReflowError(headErr) {
								continue
							}
							noteRunError(headErr)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "destination head failed after collision", headErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
							continue
						}
						dup, dupETagBasis, dupErr := retryProbeCompare(ctx, src, dst, task.SourceKey, dstKey, currentSrcEvidence(), destSpec.Provider, destSpec.Bucket, dstMeta, sourceRevision, expectedSourceETag)
						if dupErr != nil {
							if recordFatalReflowError(dupErr) {
								continue
							}
							noteRunError(dupErr)
							code := reflowErrCode(dupErr)
							reason := reflowReasonForErr(dupErr, code)
							sourceMatch := buildSourceMatchOnError(ctx, src, task.SourceKey, expectedETag, expectedVersionID, bindingApplied, dupErr)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "destination duplicate comparison failed", dupErr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": reason})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: reason, ErrorCode: code, ErrorMessage: dupErr.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = reason
							rec.SourceMatch = sourceMatch
							writeReflowRecord(ctx, rec)
							continue
						}
						if dup {
							collision = newCollisionInfo(collisionDuplicate, dstMeta, collisionDecisionPath)
							collision.ETagBasis = dupETagBasis
							if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionDuplicate, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
								checkpointWriteFailed(werr)
							}
							if collCfg.Mode == reflowCollisionSkip || collCfg.Mode == reflowCollisionQuar || collCfg.Mode == reflowCollisionSrcNew {
								sidecarRef, sidecarFailReason := writeProvenanceSidecarWithMode(ctx, w, sidecarDst, provCfg, destSpec, task.withSourceMeta(srcETag, srcSize), destRel, dstKey, dstURI, dstMeta, reflowRewriteTo, "skipped.duplicate", jobID, collision, reflowRequireCreateOnly)
								if sidecarFailReason != "" {
									noteRunError(errReflowSidecarWriteFailed)
									sidecarErrCode := reflowSidecarCheckpointErrorCode(sidecarFailReason)
									if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: sidecarFailReason, ErrorCode: sidecarErrCode, ErrorMessage: "provenance sidecar write failed"}); werr != nil {
										checkpointWriteFailed(werr)
									}
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = sidecarFailReason
									rec.Provenance = sidecarRef
									writeReflowRecord(ctx, recordWithCollision(rec, collision))
									continue
								}
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "skipped", Reason: "collision.duplicate"}); werr != nil {
									// Terminal UpsertItem is the resume authority (matching
									// the engine path): a collision-skip is never
									// acknowledged on a store that could not record it.
									noteRunError(werr)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "checkpoint.write_failed"
									rec.Provenance = sidecarRef
									writeReflowRecord(ctx, recordWithCollision(rec, collision))
									continue
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "skipped")
								rec.Reason = "collision.duplicate"
								rec.Provenance = sidecarRef
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}

							err := fmt.Errorf("destination key exists with identical content: %s", dstKey)
							noteRunError(err)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "collision duplicate", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "collision": collision})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeAlreadyExists, ErrorMessage: err.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = "collision.exists.duplicate"
							writeReflowRecord(ctx, recordWithCollision(rec, collision))
							continue
						}

						if collCfg.Mode == reflowCollisionSrcNew {
							if dstMeta.LastModified.IsZero() {
								err := fmt.Errorf("destination LastModified is required for --on-collision=%s: %s", reflowCollisionSrcNew, dstKey)
								noteRunError(err)
								_ = emitReflowError(context.Background(), w, task.SourceKey, "destination metadata unavailable", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
									checkpointWriteFailed(werr)
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
								rec.Reason = "collision.missing_dest_last_modified"
								writeReflowRecord(ctx, rec)
								continue
							}

							decisionReason := reasonSrcOlder
							shouldOverwrite := false
							if task.SourceLastMod.After(dstMeta.LastModified) {
								decisionReason = reasonSrcNewer
								shouldOverwrite = true
							} else if task.SourceLastMod.Equal(dstMeta.LastModified) {
								if !srcSizeKnown {
									err := fmt.Errorf("source size is required to resolve an equal-timestamp conflict for --on-collision=%s: %s", reflowCollisionSrcNew, dstKey)
									noteRunError(err)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "source metadata unavailable", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "collision.source_size_unavailable"})
									if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: "collision.source_size_unavailable", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
										checkpointWriteFailed(werr)
									}
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "collision.source_size_unavailable"
									writeReflowRecord(ctx, rec)
									continue
								}
								if !dstMeta.SizeKnown {
									err := fmt.Errorf("destination size is required to resolve an equal-timestamp conflict for --on-collision=%s", reflowCollisionSrcNew)
									errorCount.Add(1)
									runErrs.observeCodeWithReason(output.ErrCodeInvalidInput, "collision.dest_size_unavailable", time.Now().UTC())
									_ = emitReflowInputError(context.Background(), w, task.SourceKey, "destination metadata unavailable", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": "collision.dest_size_unavailable"})
									if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: "collision.dest_size_unavailable", ErrorCode: output.ErrCodeInvalidInput, ErrorMessage: err.Error()}); werr != nil {
										checkpointWriteFailed(werr)
									}
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "collision.dest_size_unavailable"
									writeReflowRecord(ctx, rec)
									continue
								}
								if srcSize != dstMeta.Size {
									decisionReason = reasonEqualSizeDiffers
									shouldOverwrite = true
								}
							}
							if !shouldOverwrite {
								collision = newSourceNewerCollisionInfo(collisionSrcOlder, dstMeta, task.SourceLastMod, sourceNewerDecisionPath, decisionReason)
								if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionConflict, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
									checkpointWriteFailed(werr)
								}
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "skipped", Reason: "collision.skipped_src_older"}); werr != nil {
									// Terminal UpsertItem is the resume authority (matching the
									// engine and the complete/duplicate terminals): a
									// collision-skip is never acknowledged on a store that could
									// not record it. Report failed (typed); resume against a
									// healthy store re-drives via the collision path.
									noteRunError(werr)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "checkpoint.write_failed"
									writeReflowRecord(ctx, recordWithCollision(rec, collision))
									continue
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "skipped")
								rec.Reason = "collision.skipped_src_older"
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}

							collision = newSourceNewerCollisionInfo(collisionOverwritten, dstMeta, task.SourceLastMod, sourceNewerDecisionPath, decisionReason)
							bytes, putResult, err = copyObjectConditionalWithOptions(ctx, src, dst, task.SourceKey, dstKey, srcSize, provider.PutPrecondition{IfMatchETag: &dstMeta.ETag}, putOptions, sourceRevision, expectedSourceETag, &receipt)
							if err != nil && isConditionalExists(err) {
								collision = newSourceNewerCollisionInfo(collisionConcurrentMut, dstMeta, task.SourceLastMod, sourceNewerDecisionPath, reasonConcurrentMut)
								if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionConflict, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
									checkpointWriteFailed(werr)
								}
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "skipped", Reason: "collision.skipped_concurrent_mutation"}); werr != nil {
									// Strict terminal (matching the engine): a concurrent-mutation
									// skip is never acknowledged on a store that could not record
									// it. Report failed (typed); resume re-drives via the collision
									// path.
									noteRunError(werr)
									_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
									rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
									rec.Reason = "checkpoint.write_failed"
									writeReflowRecord(ctx, recordWithCollision(rec, collision))
									continue
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "skipped")
								rec.Reason = "collision.skipped_concurrent_mutation"
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}
							if err == nil {
								if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionOverwrite, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
									checkpointWriteFailed(werr)
								}
							}
						} else if collCfg.Mode == reflowCollisionQuar {
							quarantineDecisionPath := decisionQuarantine
							if ifAbsentCapability.FallbackActive {
								quarantineDecisionPath = collisionDecisionPath
							}
							collision = newCollisionInfo(collisionQuarantined, dstMeta, quarantineDecisionPath)
							if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionConflict, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
								checkpointWriteFailed(werr)
							}
							quarantineDestRel := buildQuarantineDestRel(collCfg.QuarantinePrefix, task.SourceKey)
							quarantineDstKey := buildReflowDestKey(destSpec, quarantineDestRel)
							quarantineDstURI := buildReflowDestURI(destSpec, quarantineDstKey)
							bytes, err = copyObjectWithOptions(ctx, src, dst, task.SourceKey, quarantineDstKey, srcSize, putOptions, sourceRevision, expectedSourceETag, &receipt)
							if err != nil {
								if recordFatalReflowError(err) {
									continue
								}
								noteRunError(err)
								code := reflowErrCode(err)
								sourceMatch := buildSourceMatchOnError(ctx, src, task.SourceKey, expectedETag, expectedVersionID, bindingApplied, err)
								qReason := "collision.quarantine_copy_failed"
								if provider.IsSourceChanged(err) {
									qReason = "source_changed"
								} else if provider.IsNotFound(err) {
									qReason = "not_found"
								}
								_ = emitReflowError(context.Background(), w, task.SourceKey, "quarantine copy failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": quarantineDstURI, "original_dest_uri": dstURI, "collision": collision, "reason": qReason})
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: qReason, ErrorCode: code, ErrorMessage: err.Error()}); werr != nil {
									checkpointWriteFailed(werr)
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
								rec.Reason = qReason
								rec.RoutingClass = "quarantine"
								rec.SourceMatch = sourceMatch
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}
							if werr := state.NoteDestKeySource(context.Background(), quarantineDstKey, srcCheckpointURI, srcETag, srcSize); werr != nil {
								checkpointWriteFailed(werr)
							}
							destMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: quarantineDstKey, Size: bytes}}
							sidecarRef, sidecarFatal := writeProvenanceSidecar(ctx, w, sidecarDst, provCfg, destSpec, task.withSourceMeta(srcETag, srcSize), quarantineDestRel, quarantineDstKey, quarantineDstURI, destMeta, reflowRewriteTo, "quarantined", jobID, collision)
							if sidecarFatal {
								noteRunError(errReflowSidecarWriteFailed)
								if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeInternal, ErrorMessage: "provenance sidecar write failed"}); werr != nil {
									checkpointWriteFailed(werr)
								}
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
								rec.Reason = "provenance.write_failed"
								rec.Bytes = bytes
								rec.RoutingClass = "quarantine"
								rec.Provenance = sidecarRef
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: quarantineDstURI, SourceKey: task.SourceKey, DestKey: quarantineDstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "quarantined", Reason: "collision.conflict.quarantined", Bytes: bytes}); werr != nil {
								// Strict terminal (matching the engine and the complete/duplicate
								// terminals): a quarantine is never acknowledged as durable on a
								// store that could not record it. Report failed (typed); resume
								// against a healthy store re-drives the quarantine.
								noteRunError(werr)
								_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": quarantineDstURI, "original_dest_uri": dstURI})
								rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "failed")
								rec.Reason = "checkpoint.write_failed"
								rec.Bytes = bytes
								rec.RoutingClass = "quarantine"
								rec.Provenance = sidecarRef
								writeReflowRecord(ctx, recordWithCollision(rec, collision))
								continue
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(quarantineDstURI, quarantineDstKey, "quarantined")
							rec.Reason = "collision.conflict.quarantined"
							rec = reflowpkg.RecordWithReceipt(rec, receipt, destSpec.Provider)
							if bindingApplied {
								rec = reflowpkg.RecordWithSourceBinding(rec, receipt, expectedETag, expectedVersionID)
							}
							rec.Bytes = bytes
							rec.RoutingClass = "quarantine"
							rec.Provenance = sidecarRef
							writeReflowRecord(ctx, recordWithCollision(rec, collision))
							continue
						} else {
							collision = newCollisionInfo(collisionConflict, dstMeta, collisionDecisionPath)
							if werr := state.NoteCollision(context.Background(), dstKey, reflowstate.CollisionConflict, srcCheckpointURI, srcETag, srcSize, dstMeta.ETag, dstMeta.Size); werr != nil {
								checkpointWriteFailed(werr)
							}
							reason := "collision.conflict"
							if collCfg.Mode == reflowCollisionFail {
								reason = "collision.exists.conflict"
							}
							err := fmt.Errorf("destination key exists with different content: %s", dstKey)
							noteRunError(err)
							_ = emitReflowError(context.Background(), w, task.SourceKey, "collision", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "collision": collision})
							if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", ErrorCode: output.ErrCodeAlreadyExists, ErrorMessage: err.Error()}); werr != nil {
								checkpointWriteFailed(werr)
							}
							rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
							rec.Reason = reason
							writeReflowRecord(ctx, recordWithCollision(rec, collision))
							continue
						}
					}
				}
				if err != nil {
					if recordFatalReflowError(err) {
						continue
					}
					noteRunError(err)
					code := reflowErrCode(err)
					reason := reflowReasonForErr(err, code)
					sourceMatch := buildSourceMatchOnError(ctx, src, task.SourceKey, expectedETag, expectedVersionID, bindingApplied, err)
					_ = emitReflowError(context.Background(), w, task.SourceKey, "copy failed", err, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI, "reason": reason})
					if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: reason, ErrorCode: code, ErrorMessage: err.Error()}); werr != nil {
						checkpointWriteFailed(werr)
					}
					rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
					rec.Reason = reason
					rec.SourceMatch = sourceMatch
					writeReflowRecord(ctx, rec)
					continue
				}
				if srcCfg.PreserveMode && task.SourceProvider == string(provider.ProviderFile) && destSpec.Provider == string(provider.ProviderFile) {
					if chmodErr := os.Chmod(filepath.Join(destSpec.BaseDir, filepath.FromSlash(dstKey)), task.SourceMode.Perm()); chmodErr != nil {
						_ = w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.Warning{
							Code:    "DESTINATION_MODE_UNREPRESENTABLE",
							Message: fmt.Sprintf("destination mode could not be preserved: %s", chmodErr.Error()),
							Key:     dstKey,
							Details: map[string]any{"reason": "destination.mode.unrepresentable", "source_uri": srcAuditURI, "dest_uri": dstURI},
						})
					}
				}

				if werr := state.NoteDestKeySource(context.Background(), dstKey, srcCheckpointURI, srcETag, srcSize); werr != nil {
					checkpointWriteFailed(werr)
				}
				destMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: dstKey, Size: bytes, ETag: putResult.ETag}}
				sidecarRef, sidecarFailReason := writeProvenanceSidecarWithMode(ctx, w, sidecarDst, provCfg, destSpec, task.withSourceMeta(srcETag, srcSize), destRel, dstKey, dstURI, destMeta, reflowRewriteTo, reflowActionForTask(task), jobID, collision, reflowRequireCreateOnly)
				if sidecarFailReason != "" {
					noteRunError(errReflowSidecarWriteFailed)
					sidecarErrCode := reflowSidecarCheckpointErrorCode(sidecarFailReason)
					if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "failed", Reason: sidecarFailReason, ErrorCode: sidecarErrCode, ErrorMessage: "provenance sidecar write failed"}); werr != nil {
						checkpointWriteFailed(werr)
					}
					rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
					rec.Reason = sidecarFailReason
					rec.Bytes = bytes
					rec.Provenance = sidecarRef
					writeReflowRecord(ctx, recordWithCollision(rec, collision))
					continue
				}
				if werr := state.UpsertItem(context.Background(), reflowstate.UpsertItemParams{SourceURI: srcCheckpointURI, DestURI: dstURI, SourceKey: task.SourceKey, DestKey: dstKey, SourceETag: srcETag, SourceSize: srcSize, Status: "complete", Bytes: bytes}); werr != nil {
					// The terminal UpsertItem is the resume authority: a completed
					// copy is never acknowledged as complete on a store that could
					// not record it. The object is reported failed (typed); resume
					// against a healthy store converges via the collision path
					// without a second land. Matches the engine path disposition.
					noteRunError(werr)
					_ = emitReflowError(context.Background(), w, task.SourceKey, "checkpoint write failed", werr, map[string]any{"source_uri": srcAuditURI, "dest_uri": dstURI})
					rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "failed")
					rec.Reason = "checkpoint.write_failed"
					rec.Bytes = bytes
					rec.Provenance = sidecarRef
					writeReflowRecord(ctx, recordWithCollision(rec, collision))
					continue
				}
				rec := task.withSourceMeta(srcETag, srcSize).reflowRecord(dstURI, dstKey, "complete")
				rec = reflowpkg.RecordWithReceipt(rec, receipt, destSpec.Provider)
				if bindingApplied {
					rec = reflowpkg.RecordWithSourceBinding(rec, receipt, expectedETag, expectedVersionID)
				}
				rec.Bytes = bytes
				rec.Provenance = sidecarRef
				writeReflowRecord(ctx, recordWithCollision(rec, collision))
			}
		}()
	}

	// Feed tasks from stdin / positional.
	var inputErr error
	var preflightReplayErr *reflowpkg.ReplayUnverifiableError
	srcIdentity := ""
	if reflowStdin {
		advisoryWarnings := reflowpkg.NewAdvisoryWarningTracker()
		emitAdvisoryWarning := func(wCtx context.Context, warning reflowpkg.Warning) {
			_ = w.WriteAny(wCtx, reflowpkg.WarningRecordType, warning)
		}
		s := bufio.NewScanner(reflowInput)
		s.Buffer(make([]byte, 64*1024), 1024*1024)
		for s.Scan() {
			line := strings.TrimSpace(s.Text())
			if line == "" {
				continue
			}
			srcIdentity, inputErr = enqueueReflowLineWithWarnings(ctx, line, srcIdentity, srcCfg, getInputProviders, tasks, advisoryWarnings, emitAdvisoryWarning)
			if inputErr != nil {
				if errors.As(inputErr, &preflightReplayErr) {
					cancelWork()
					inputErr = nil
					break
				}
				if recordFatalReflowError(inputErr) {
					inputErr = nil
					break
				}
				noteRunInvalid()
				_ = emitReflowError(context.Background(), w, "", "invalid input", inputErr, invalidReflowInputDetails(line))
				inputErr = nil
				continue
			}
		}
		if err := s.Err(); err != nil {
			inputErr = err
			code := reflowErrCode(err)
			runErrs.observeInputFailureWithReason(code, reflowReasonForErr(err, code), time.Now().UTC())
		}
		if warning, ok := advisoryWarnings.CapSummaryWarning(); ok {
			emitAdvisoryWarning(ctx, warning)
		}
	} else {
		_, inputErr = enqueueReflowLine(ctx, args[0], srcIdentity, srcCfg, getInputProviders, tasks)
		if inputErr != nil {
			if errors.As(inputErr, &preflightReplayErr) {
				cancelWork()
				inputErr = nil
			} else if recordFatalReflowError(inputErr) {
				inputErr = nil
			} else {
				code := reflowErrCode(inputErr)
				runErrs.observeInputFailureWithReason(code, reflowReasonForErr(inputErr, code), time.Now().UTC())
			}
		}
	}
	close(tasks)
	wg.Wait()
	if preflightReplayErr != nil {
		details := map[string]any{
			"reason":             "replay_unverifiable",
			"missing_capability": "RevisionGetter",
			"flag":               "--require-source-match",
		}
		if preflightReplayErr.Provider != "" {
			details["provider"] = preflightReplayErr.Provider
		}
		return emitReflowConfigError(context.Background(), w, "Source provider does not support pinned revision reads", preflightReplayErr, details)
	}
	_ = w.WriteAny(context.Background(), reflowpkg.SummaryRecordType, stats.summary(destURI, reflowDryRun, collCfg, destPrecheckMode, s3ETagSemanticsMode, ifAbsentCapability, concurrencyLimiter.Snapshot(), invalidCount.Load(), errorCount.Load()))
	// Sterile object-path stage attribution (permit wait / source read / dest write).
	stageStats.AttachLimiterPeaks(concurrencyLimiter)
	_ = w.WriteAny(context.Background(), reflowpkg.ObjectPathStageStatsRecordType, stageStats.Snapshot())
	// Sterile checkpoint-writer diagnostics for measure-first (checkpoint measure).
	// Snapshot before Close (deferred); process-local aggregates only.
	emitCheckpointWriterStatsIfPresent(context.Background(), w, state)

	fatalRunErr := currentFatalReflowError()
	if fatalRunErr != nil || ctx.Err() != nil {
		var cause *opcheckpoint.ErrorCause
		classifyErr := error(nil)
		var detectedAt time.Time
		if fatalRunErr != nil {
			classifyErr = fatalRunErr.err
			cause = fatalRunErr.cause
			detectedAt = fatalRunErr.detectedAt
		}
		if classifyErr == nil {
			classifyErr = ctx.Err()
		}
		classification := classifyTransferReflowRunErrorWithConfig(classifyErr, checkpointCfg)
		detectedAt = term.detectionTime(classification.Class, detectedAt)
		if cause == nil {
			cause = reflowOperationErrorCause(classifyErr, classification)
		}
		reportErr := classifyErr
		if cause != nil && cause.Message != "" {
			reportErr = errors.New(cause.Message)
		}
		checkpointWritten := false
		finalErr := reportErr
		progress := transferReflowProgress(invalidCount.Load(), errorCount.Load())
		if classification.Resumable && transferReflowCheckpointEligible(checkpointCfg) {
			heartbeatErr := error(nil)
			if heartbeat := resumeLeaseHeartbeatFromContext(ctx); heartbeat != nil {
				heartbeatErr = stopResumeLeaseHeartbeatBeforeFailedResumableCheckpoint(heartbeat)
			}
			switch {
			case heartbeatErr != nil:
				finalErr = heartbeatErr
			default:
				if checkpointErr := writeFailedResumableTransferReflowCheckpoint(context.Background(), state, jobID, checkpointCfg, classification.Class, progress); checkpointErr == nil {
					checkpointWritten = true
				} else {
					finalErr = fmt.Errorf("%w; write operation checkpoint: %v", reportErr, checkpointErr)
				}
			}
		}
		terminalCause := reflowTerminalCause(cause, checkpointWritten)
		if checkpointWritten {
			writeOperationErrorSummaryWithCause(cmd.ErrOrStderr(), "Transfer reflow failed with resumable checkpoint", operationTransferReflow, jobID, classification.Class, terminalCause, progress)
		}
		// The terminal operation.error.v1 record is emitted on every fatal exit,
		// with or without a checkpoint, as the last stdout line. Dry runs never
		// emit one.
		if emitErr := term.emit(cmd.OutOrStdout(), classification.Class, terminalCause, progress, detectedAt, checkpointWritten); emitErr != nil {
			finalErr = fmt.Errorf("%w; write operation error record: %v", finalErr, emitErr)
		}
		return exitError(transferReflowFatalExitCode(classification), transferReflowFatalExitMessage(classification, checkpointWritten), finalErr)
	}
	// A run that finished without a run-fatal abort but will exit non-zero
	// still ends with exactly one terminal operation error record.
	if class, cause, at, ok := runErrs.terminal(); ok {
		_ = term.emit(cmd.OutOrStdout(), class, cause, transferReflowProgress(invalidCount.Load(), errorCount.Load()), at, false)
	}
	if inputErr != nil {
		return exitError(foundry.ExitInvalidArgument, "Failed to read input", inputErr)
	}
	if invalidCount.Load() > 0 {
		return exitError(foundry.ExitInvalidArgument, "reflow completed with invalid inputs", fmt.Errorf("invalid_inputs=%d", invalidCount.Load()))
	}
	if errorCount.Load() > 0 {
		return exitError(foundry.ExitExternalServiceUnavailable, "reflow completed with errors", fmt.Errorf("errors=%d", errorCount.Load()))
	}
	return nil
}

func reflowSidecarCheckpointErrorCode(sidecarFailReason string) string {
	switch sidecarFailReason {
	case reflowpkg.ProvenanceSidecarConflictReason:
		return output.ErrCodeAlreadyExists
	case reflowpkg.ProvenanceSidecarConditionalConflictReason:
		return output.ErrCodeConditionalRequestConflict
	default:
		return output.ErrCodeInternal
	}
}

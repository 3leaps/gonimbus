package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/fulmenhq/gofulmen/foundry"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/partition"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/producer"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/reflowstate"
	"github.com/3leaps/gonimbus/pkg/uri"
)

type transferReflowEnginePlan struct {
	enabled bool
	reason  string
	cfg     reflowpkg.Config
	source  reflowpkg.Source
	input   io.Reader
	state   reflowStateStore
	close   func()
}

// firstRecordClass is the disposition derived from the bounded, replayable sniff
// of the first non-blank stdin record. It is decided before any provider or
// checkpoint I/O so the command can refuse an unsupported input outright instead
// of silently selecting the legacy CLI pool.
type firstRecordClass int

const (
	// firstRecordEngineReady marks a gonimbus.reflow.input.v1 record with an
	// s3:// source: eligible for the engine record-stream runner.
	firstRecordEngineReady firstRecordClass = iota
	// firstRecordFallback marks a form the CLI pool still accepts today: a
	// gonimbus.index.object.v1 record, a gonimbus.reflow.input.v1 record with a
	// not-yet-migrated (non-s3://) source, a bare source-URI line, or an empty
	// stream (the pool no-ops).
	firstRecordFallback
	// firstRecordRefuse marks an input the pool itself would reject at parse: a
	// JSON record with a malformed envelope or an unknown type, a first record
	// exceeding the sniff ceiling, or a nil reader. The command refuses these
	// before any state-store or provider I/O.
	firstRecordRefuse
)

// Operator-visible refusal reasons. They distinguish the refusal cause without
// echoing raw stdin content.
const (
	reflowRefuseNilReader   = "no stdin reader is available for --stdin"
	reflowRefuseMalformed   = "first stdin record is not valid JSON"
	reflowRefuseUnknownType = "first stdin record has an unsupported record type"
	reflowRefuseTooLarge    = "first stdin record exceeds the 1 MiB sniff limit"
)

// maxReflowFirstRecordSniffBytes bounds the entire first-record sniff prefix —
// any leading blank lines plus the first non-blank record. It aligns with the
// CLI pool scanner's 1 MiB max-token ceiling (the bufio.Scanner buffer in
// runTransferReflow), so a first record the pool could not tokenize is refused
// here rather than read and retained in full.
const maxReflowFirstRecordSniffBytes = 1 << 20

func planTransferReflowEngineAdapter(ctx context.Context, input io.Reader, firstClass firstRecordClass, positionalSource string, destSpec *reflowDestSpec, dst provider.Provider, collCfg collisionConfig, metaCfg reflowMetadataConfig, provCfg provenanceConfig, concurrencyCfg reflowpkg.ConcurrencyConfig, state reflowStateStore, jobID string) transferReflowEnginePlan {
	plan := transferReflowEnginePlan{input: input, state: state}
	// A positional argument selects a source shape. Every object-store shape —
	// exact object, prefix, and pattern — is migrated; a file tree still falls
	// through to the CLI pool.
	var positional *uri.ObjectURI
	if !reflowStdin {
		parsed, err := uri.ParseURI(positionalSource)
		if err != nil {
			plan.reason = "positional source path not migrated"
			return plan
		}
		if parsed.Provider != string(provider.ProviderS3) {
			plan.reason = "positional source path not migrated"
			return plan
		}
		positional = parsed
	} else if firstClass != firstRecordEngineReady {
		// Unsupported first records are refused before this adapter runs (see
		// classifyTransferReflowFirstRecord at the command dispatch); any record
		// reaching here that is not engine-ready is a migrate-pending form that
		// still falls through to the CLI pool.
		plan.reason = "stdin record stream not migrated"
		return plan
	}
	// The v0.4.1 live-copy dispatch narrowing (#159) is removed: the engine
	// record-stream runner executes live copies on its concurrent worker pool
	// behind the standing behavioral parity gate (dispatch-transparency record,
	// dual-path harness, flag matrix). plan.input (replay MultiReader) still
	// carries the sniffed first record for any CLI fallback below.
	if destSpec == nil || dst == nil {
		plan.reason = "destination provider unavailable"
		return plan
	}
	if collCfg.Mode == reflowCollisionQuar {
		plan.reason = "collision mode not migrated"
		return plan
	}
	if collCfg.Mode != reflowCollisionSkip && collCfg.Mode != reflowCollisionFail && collCfg.Mode != reflowCollisionOver && collCfg.Mode != reflowCollisionSrcNew {
		plan.reason = "collision mode not migrated"
		return plan
	}
	if strings.TrimSpace(reflowSrcFailure) != "" && strings.TrimSpace(reflowSrcFailure) != reflowSourceFailSkip {
		plan.reason = "source-failure policy not migrated"
		return plan
	}
	if reflowPreserve {
		plan.reason = "preserve-mode not migrated"
		return plan
	}
	if destSpec.Provider == string(provider.ProviderFile) {
		plan.reason = "file destination adapter not migrated"
		return plan
	}

	var (
		srcProv             provider.Provider
		srcProviderIdentity string
	)
	srcResolver := func(ctx context.Context, sourceURI string) (provider.Provider, error) {
		parsed, err := uri.ParseURI(sourceURI)
		if err != nil {
			return nil, err
		}
		identity := reflowSourceIdentity(parsed)
		if srcProv != nil {
			if srcProviderIdentity != "" && identity != "" && srcProviderIdentity != identity {
				return nil, fmt.Errorf("multiple source roots are not supported: got %q expected %q", identity, srcProviderIdentity)
			}
			return srcProv, nil
		}
		p, err := newSourceProvider(ctx, parsed, concurrencyCfg)
		if err != nil {
			// Before the run header this is the engine's source preflight
			// connect; afterwards the failure is handled per object.
			reflowTerminalStateFrom(ctx).markProviderSetupFailed()
			return nil, err
		}
		srcProv = p
		srcProviderIdentity = identity
		return srcProv, nil
	}
	if reflowDryRun {
		srcResolver = nil
	}

	plan.enabled = true
	plan.cfg = reflowpkg.Config{
		Destination: reflowpkg.Destination{
			Provider:   dst,
			ProviderID: destSpec.Provider,
			BaseURI:    destSpec.BaseURI,
		},
		Rewrite: reflowpkg.RewriteConfig{
			From: reflowRewriteFrom,
			To:   reflowRewriteTo,
		},
		Collision: reflowpkg.CollisionPolicy{
			Mode:             collCfg.Mode,
			QuarantinePrefix: collCfg.QuarantinePrefix,
		},
		DestPrecheck:       reflowDestPrecheck,
		S3ETagSemantics:    reflowS3ETagSemantics,
		Concurrency:        concurrencyCfg,
		DryRun:             reflowDryRun,
		ReadOnly:           IsReadOnly(),
		RequireSourceMatch: reflowRequireSourceMatch,
		RequireCreateOnly:  reflowRequireCreateOnly,
		Metadata:           metaCfg,
		Provenance:         provCfg.enginePlan(jobID),
		Checkpoint:         checkpointAdapter(state, reflowResume),
	}
	if positional != nil {
		// The pool resolves the source provider for a positional argument in both
		// dry-run and copy, so a credential or endpoint failure surfaces the same
		// way on either path.
		binding, err := newSourceBinding(ctx, positional, concurrencyCfg)
		if err != nil {
			plan.enabled = false
			plan.reason = "source provider unavailable"
			return plan
		}
		p := binding.Provider
		srcProv = p
		// Hand the engine the source AS SPELLED, not the canonical parsed form.
		// ObjectURI.String() emits the UNESCAPED key, so an escaped literal
		// metacharacter — a supported exact-object spelling the pool copies today —
		// would reclassify as a pattern when the engine parses it and be refused.
		// The parsed value still builds the provider, and selects the source form.
		if positional.IsPrefix() || positional.IsPattern() {
			enumerator, authority, enumErr := newPrefixLaneEnumerator(positional, positionalSource, binding, concurrencyCfg)
			if enumErr != nil {
				_ = p.Close()
				srcProv = nil
				plan.enabled = false
				plan.reason = "partitioned source unavailable"
				return plan
			}
			plan.source = reflowpkg.PrefixSource{
				Provider:   p,
				URI:        positionalSource,
				Enumerator: enumerator,
				Authority:  authority,
			}
		} else {
			plan.source = reflowpkg.ObjectSource{Provider: p, URI: positionalSource}
		}
	} else {
		plan.source = reflowpkg.RecordStreamSource{
			Records: input,
			Resolve: srcResolver,
		}
	}
	plan.close = func() {
		if srcProv != nil {
			_ = srcProv.Close()
		}
	}
	return plan
}

// positionalReflowSource returns the positional source argument, or "" when the
// command was invoked without one.
func positionalReflowSource(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return args[0]
}

// classifyTransferReflowFirstRecord performs the bounded, replayable first-record
// sniff at the honest pre-execution boundary. It reads only up to and including
// the first non-blank line — never more than maxReflowFirstRecordSniffBytes, so
// an unterminated first record or an oversized blank preamble is refused rather
// than accumulated in full — classifies it, and returns a reader that replays the
// exact original bytes (leading blanks included, trailing newline optional) for
// the engine or pool path. On refusal the second-to-last return carries an
// operator-visible reason; a nil reader refuses and a genuine read error
// surfaces as the trailing error. An empty stream classifies as fallback (the
// pool no-ops), preserving today's behavior.
func classifyTransferReflowFirstRecord(input io.Reader) (io.Reader, firstRecordClass, string, error) {
	if input == nil {
		return nil, firstRecordRefuse, reflowRefuseNilReader, nil
	}
	reader := bufio.NewReader(input)
	prefix := make([]byte, 0, 512)
	lineStart := 0
	for {
		b, err := reader.ReadByte()
		if err == nil {
			prefix = append(prefix, b)
			// Enforce the ceiling immediately after the append and before newline
			// classification, so a record whose terminating newline lands at
			// exactly max+1 cannot slip through as accepted. A prefix of exactly
			// max bytes (newline included) is still accepted. Refuse without a
			// replay reader — nothing downstream will consume the stream.
			if len(prefix) > maxReflowFirstRecordSniffBytes {
				return nil, firstRecordRefuse, reflowRefuseTooLarge, nil
			}
			if b == '\n' {
				if line := strings.TrimSpace(string(prefix[lineStart : len(prefix)-1])); line != "" {
					class, reason := classifyReflowFirstRecord(line)
					return io.MultiReader(bytes.NewReader(prefix), reader), class, reason, nil
				}
				lineStart = len(prefix)
			}
			continue
		}
		replay := io.MultiReader(bytes.NewReader(prefix), reader)
		if errors.Is(err, io.EOF) {
			if line := strings.TrimSpace(string(prefix[lineStart:])); line != "" {
				class, reason := classifyReflowFirstRecord(line)
				return replay, class, reason, nil
			}
			return replay, firstRecordFallback, "", nil
		}
		return replay, firstRecordRefuse, "", err
	}
}

// classifyReflowFirstRecord derives the disposition of a single first-record
// line, mirroring the CLI pool's own first-record accept/reject boundary
// (enqueueReflowLine): the refusal set is exactly the inputs the pool would
// deterministically reject at envelope parse — a JSON record with an unparseable
// envelope or an unsupported type. Everything the pool accepts falls through:
// a gonimbus.reflow.input.v1 record with an s3:// source is engine-ready; a v1
// record with a not-yet-migrated (non-s3://) source, a gonimbus.index.object.v1
// record, and a bare source-URI line all still run on the pool. The second
// return is an operator-visible reason, non-empty only on refusal.
func classifyReflowFirstRecord(line string) (firstRecordClass, string) {
	trimmed := strings.TrimSpace(line)
	// Bare (non-JSON) lines are source URIs the pool parses and validates.
	if !strings.HasPrefix(trimmed, "{") {
		return firstRecordFallback, ""
	}
	env := reflowpkg.InspectRecordEnvelope(trimmed)
	if env.UnmarshalErr != nil {
		return firstRecordRefuse, reflowRefuseMalformed
	}
	if env.AdvisoryMalformed {
		return firstRecordRefuse, env.FormatFirstRecordUnknownTypeReason(reflowRefuseMalformed, reflowRefuseUnknownType)
	}
	switch env.Type {
	case probe.SummaryRecordType:
		if _, err := probe.ParseSummary(env.Data); err != nil {
			return firstRecordRefuse, reflowRefuseMalformed
		}
		return firstRecordFallback, ""
	case "gonimbus.reflow.input.v1":
		var data struct {
			SourceURI string `json:"source_uri"`
		}
		if err := json.Unmarshal(env.Data, &data); err != nil {
			return firstRecordRefuse, reflowRefuseMalformed
		}
		if strings.TrimSpace(data.SourceURI) == "" {
			return firstRecordRefuse, reflowRefuseMalformed
		}
		if strings.HasPrefix(strings.TrimSpace(data.SourceURI), "s3://") {
			return firstRecordEngineReady, ""
		}
		return firstRecordFallback, ""
	case "gonimbus.index.object.v1":
		var data struct {
			BaseURI   string  `json:"base_uri"`
			Key       string  `json:"key"`
			RelKey    string  `json:"rel_key"`
			DeletedAt *string `json:"deleted_at"`
		}
		if err := json.Unmarshal(env.Data, &data); err != nil {
			return firstRecordRefuse, reflowRefuseMalformed
		}
		if data.DeletedAt != nil || strings.TrimSpace(data.BaseURI) == "" || (strings.TrimPrefix(strings.TrimSpace(data.Key), "/") == "" && strings.TrimPrefix(strings.TrimSpace(data.RelKey), "/") == "") {
			return firstRecordRefuse, reflowRefuseMalformed
		}
		return firstRecordFallback, ""
	default:
		if env.IsSkippableAdvisoryUnknown() {
			return firstRecordFallback, ""
		}
		return firstRecordRefuse, env.FormatFirstRecordUnknownTypeReason(reflowRefuseMalformed, reflowRefuseUnknownType)
	}
}

// runEnabledTransferReflowEngine runs an enabled (plan-vetted) engine plan and
// enforces the no-executor-re-selection invariant: the engine owns the run, and
// any error — including ErrNotImplemented, which signals a plan/runner contract
// drift — is terminal. It never re-selects the CLI pool. The engine entrypoint
// is passed in so the invariant is testable without a mutable production seam;
// the command always supplies the real runTransferReflowViaEngine.
func runEnabledTransferReflowEngine(
	ctx context.Context,
	plan transferReflowEnginePlan,
	runEngine func(context.Context, transferReflowEnginePlan, *output.JSONLWriter, string, bool, provenanceConfig, reflowMetadataConfig) (reflowpkg.Summary, error),
	w *output.JSONLWriter,
	checkpointPath string,
	resume bool,
	provCfg provenanceConfig,
	metaCfg reflowMetadataConfig,
) error {
	summary, runErr := runEngine(ctx, plan, w, checkpointPath, resume, provCfg, metaCfg)
	if runErr == nil {
		return nil
	}
	// Derive the terminal operation error record now; the caller writes it
	// after the engine's trailing diagnostics.
	reflowTerminalStateFrom(ctx).recordEngineFailure(runErr, summary)
	if errors.Is(runErr, reflowpkg.ErrNotImplemented) {
		return exitError(foundry.ExitFailure, "Internal error: reflow engine refused a vetted configuration", runErr)
	}
	var replayErr *reflowpkg.ReplayUnverifiableError
	if errors.As(runErr, &replayErr) {
		details := map[string]any{
			"reason":             "replay_unverifiable",
			"missing_capability": "RevisionGetter",
			"flag":               "--require-source-match",
		}
		if replayErr.Provider != "" {
			details["provider"] = replayErr.Provider
		}
		return emitReflowConfigError(ctx, w, "Source provider does not support pinned revision reads", replayErr, details)
	}
	var createOnlyErr *reflowpkg.CreateOnlyUnverifiedError
	if errors.As(runErr, &createOnlyErr) {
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
		return exitError(foundry.ExitFailure, "Create-only publication capability could not be verified", createOnlyErr)
	}
	return transferReflowEngineTerminalError(runErr)
}

func runTransferReflowViaEngine(ctx context.Context, plan transferReflowEnginePlan, w *output.JSONLWriter, checkpointPath string, resume bool, provCfg provenanceConfig, metaCfg reflowMetadataConfig) (reflowpkg.Summary, error) {
	if !plan.enabled {
		return reflowpkg.Summary{}, reflowpkg.ErrNotImplemented
	}
	if plan.close != nil {
		defer plan.close()
	}
	plan.cfg.Events = transferReflowEventSink{
		term:           reflowTerminalStateFrom(ctx),
		w:              w,
		checkpointPath: checkpointPath,
		resume:         resume,
		metadata:       metadataRunConfig(metaCfg),
		state:          plan.state,
	}
	runner, err := reflowpkg.NewRunner(plan.cfg)
	if err != nil {
		return reflowpkg.Summary{}, err
	}
	return runner.Run(ctx, plan.source)
}

func transferReflowEngineTerminalError(err error) error {
	// A source that could not be enumerated is an external-service failure, not an
	// invalid input and not a per-object error: the run never obtained the listing
	// it was asked to reflow. The engine carries a typed identity for it, so this
	// mapping does not depend on the provider's message text.
	var enumErr *reflowpkg.SourceEnumerationError
	if errors.As(err, &enumErr) {
		return exitError(foundry.ExitExternalServiceUnavailable, "reflow could not enumerate the source", enumErr)
	}
	var invalidErr *reflowpkg.InvalidInputsError
	if errors.As(err, &invalidErr) {
		return exitError(foundry.ExitInvalidArgument, "reflow completed with invalid inputs", fmt.Errorf("invalid_inputs=%d", invalidErr.Count))
	}
	var objectErr *reflowpkg.ObjectErrorsError
	if errors.As(err, &objectErr) {
		return exitError(foundry.ExitExternalServiceUnavailable, "reflow completed with errors", fmt.Errorf("errors=%d", objectErr.Count))
	}
	return err
}

type transferReflowEventSink struct {
	term           *reflowTerminalState
	w              *output.JSONLWriter
	checkpointPath string
	resume         bool
	metadata       *reflowpkg.MetadataRunConfig
	state          reflowStateStore
}

func (s transferReflowEventSink) OnRun(ctx context.Context, rec reflowpkg.RunRecord) error {
	// Bind the checkpoint to --require-create-only only after pre-write
	// capability checks and live probes have succeeded (before any worker writes).
	if s.state != nil && !rec.DryRun && rec.CreateOnlyRequested && rec.CreateOnlyVerified != nil && *rec.CreateOnlyVerified {
		if err := s.state.SetRequireCreateOnly(ctx, true); err != nil {
			return fmt.Errorf("record checkpoint create-only state: %w", err)
		}
	}
	rec.CheckpointPath = s.checkpointPath
	rec.Resume = s.resume
	// Provenance is authored by the engine from the validated plan
	// (rec.Provenance is already set); the command no longer overwrites it, so a
	// direct library caller and the command exercise one provenance authority.
	rec.Metadata = s.metadata
	if err := s.w.WriteAny(ctx, reflowpkg.RunRecordType, rec); err != nil {
		return err
	}
	if s.term != nil {
		s.term.markHeaderWritten()
	}
	return nil
}

func (s transferReflowEventSink) OnSource(ctx context.Context, rec reflowpkg.SourceRunRecord) error {
	return s.w.WriteAny(ctx, reflowpkg.SourceRecordType, rec)
}

func (s transferReflowEventSink) OnRecord(ctx context.Context, rec reflowpkg.Record) error {
	return s.w.WriteAny(ctx, reflowpkg.RecordType, rec)
}

func (s transferReflowEventSink) OnWarning(ctx context.Context, warning reflowpkg.Warning) error {
	return s.w.WriteAny(ctx, reflowpkg.WarningRecordType, warning)
}

func (s transferReflowEventSink) OnError(ctx context.Context, event reflowpkg.ErrorEvent) error {
	if s.term != nil {
		now := time.Now().UTC()
		if event.Code == output.ErrCodeInvalidInput {
			s.term.runErrs.observeInvalid(now)
		} else {
			reason, _ := event.Details["reason"].(string)
			s.term.runErrs.observeCodeWithReason(event.Code, reason, now)
		}
	}
	return s.w.WriteAny(ctx, reflowpkg.ErrorEventType, event)
}

func (s transferReflowEventSink) OnObjectPathStageStats(ctx context.Context, rec reflowpkg.ObjectPathStageStatsRecord) error {
	return s.w.WriteAny(ctx, reflowpkg.ObjectPathStageStatsRecordType, rec)
}

func (s transferReflowEventSink) OnSummary(ctx context.Context, rec reflowpkg.SummaryRecord) error {
	return s.w.WriteAny(ctx, reflowpkg.SummaryRecordType, rec)
}

func checkpointAdapter(state reflowStateStore, resume bool) reflowpkg.CheckpointStore {
	if state == nil {
		return nil
	}
	return transferReflowCheckpointAdapter{state: state, resume: resume}
}

type transferReflowCheckpointAdapter struct {
	state  reflowStateStore
	resume bool
}

func (a transferReflowCheckpointAdapter) Close() error {
	if a.state == nil {
		return nil
	}
	return a.state.Close()
}

// SetSourceRunMetadata implements the engine's optional SourceRunMetadataStore
// capability over the CLI's sqlite-backed store, whose own method keeps its
// established name.
func (a transferReflowCheckpointAdapter) SetSourceRunMetadata(ctx context.Context, meta reflowpkg.SourceRunMetadata) error {
	return a.state.SetSourceMetadata(ctx, meta.Provider, meta.Bucket, meta.Root, meta.URI)
}

func (a transferReflowCheckpointAdapter) ItemDone(ctx context.Context, sourceURI, destURI string) (bool, string, error) {
	if !a.resume {
		return false, "", nil
	}
	return a.state.ItemDone(ctx, sourceURI, destURI)
}

func (a transferReflowCheckpointAdapter) UnitDone(ctx context.Context, unitKey string) (bool, string, error) {
	if !a.resume {
		return false, "", nil
	}
	return a.state.UnitDone(ctx, unitKey)
}

func (a transferReflowCheckpointAdapter) ResumeEnabled() bool { return a.resume }

func (a transferReflowCheckpointAdapter) UpsertItem(ctx context.Context, item reflowpkg.CheckpointItem) error {
	return a.state.UpsertItem(ctx, reflowstate.UpsertItemParams{
		SourceURI:    item.SourceURI,
		DestURI:      item.DestURI,
		SourceKey:    item.SourceKey,
		DestKey:      item.DestKey,
		SourceETag:   item.SourceETag,
		SourceSize:   item.SourceSize,
		Status:       item.Status,
		Bytes:        item.Bytes,
		Reason:       item.Reason,
		ErrorCode:    item.ErrorCode,
		ErrorMessage: item.ErrorMessage,
	})
}

func (a transferReflowCheckpointAdapter) CheckpointUnit(ctx context.Context, item reflowpkg.CheckpointItem, unitKey string) error {
	return a.state.CheckpointUnit(ctx, reflowstate.UpsertItemParams{
		SourceURI:    item.SourceURI,
		DestURI:      item.DestURI,
		SourceKey:    item.SourceKey,
		DestKey:      item.DestKey,
		SourceETag:   item.SourceETag,
		SourceSize:   item.SourceSize,
		Status:       item.Status,
		Bytes:        item.Bytes,
		Reason:       item.Reason,
		ErrorCode:    item.ErrorCode,
		ErrorMessage: item.ErrorMessage,
	}, unitKey)
}

func (a transferReflowCheckpointAdapter) PersistAdmissions(ctx context.Context, admissions []producer.Admission, replay bool) ([]producer.AdmissionRefusal, error) {
	return a.state.PersistAdmissions(ctx, admissions, replay)
}

func (a transferReflowCheckpointAdapter) PersistDurableBatch(ctx context.Context, batch producer.DurableBatch) error {
	return a.state.PersistDurableBatch(ctx, batch)
}

func (a transferReflowCheckpointAdapter) MarkLaneEOF(ctx context.Context, lanes []partition.LaneRef) error {
	return a.state.MarkLaneEOF(ctx, lanes)
}

func (a transferReflowCheckpointAdapter) AcknowledgeTerminals(ctx context.Context, acks []producer.TerminalAck) error {
	return a.state.AcknowledgeTerminals(ctx, acks)
}

func (a transferReflowCheckpointAdapter) LaneStatus(ctx context.Context, lane partition.LaneRef) (producer.LaneStatus, error) {
	return a.state.LaneStatus(ctx, lane)
}

func (a transferReflowCheckpointAdapter) DestKeyObserved(ctx context.Context, destKey string) (bool, error) {
	return a.state.DestKeyObserved(ctx, destKey)
}

func (a transferReflowCheckpointAdapter) MarkDestKeyObserved(ctx context.Context, destKey string) error {
	return a.state.MarkDestKeyObserved(ctx, destKey)
}

func (a transferReflowCheckpointAdapter) NoteDestKeySource(ctx context.Context, destKey, sourceURI, sourceETag string, sourceSize int64) error {
	return a.state.NoteDestKeySource(ctx, destKey, sourceURI, sourceETag, sourceSize)
}

func (a transferReflowCheckpointAdapter) NoteCollision(ctx context.Context, collision reflowpkg.CheckpointCollision) error {
	return a.state.NoteCollision(ctx, collision.DestKey, reflowstate.CollisionKind(collision.Kind), collision.SourceURI, collision.SourceETag, collision.SourceSize, collision.DestETag, collision.DestSize)
}

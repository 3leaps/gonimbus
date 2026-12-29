package reflow

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/3leaps/gonimbus/internal/reflowprobe"
	"github.com/3leaps/gonimbus/pkg/match"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/partition"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/producer"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/transfer"
	"github.com/3leaps/gonimbus/pkg/uri"
)

// run dispatches a Source to its execution path. Deferral to the command layer
// (ErrNotImplemented) is decided here and in runRecordStream from the source form
// and config alone, before any stream bytes are read — so a caller can fall back
// to the CLI path with the same Source. Once the engine commits to reading a
// stream it never returns ErrNotImplemented; per-record problems surface as
// CLI-equivalent INVALID_INPUT events.
func (r *Runner) run(ctx context.Context, src Source) (Summary, error) {
	switch s := src.(type) {
	case RecordStreamSource:
		return r.runRecordStream(ctx, s)
	case ObjectSource:
		return r.runObjectSource(ctx, s)
	case PrefixSource:
		return r.runPrefixSource(ctx, s)
	default:
		// FileTreeSource execution lands in a later slice.
		return Summary{}, ErrNotImplemented
	}
}

// runRecordStream executes a preselected reflow-input stream.
//
// The supported stream is processed record-by-record without materializing the
// whole stream, so multi-million-object streams stay bounded in memory. A record
// the engine cannot plan (wrong type, non-s3 source, prefix URI, malformed, or
// missing both dest_rel_key and rewrite templates) is reported as a per-record
// INVALID_INPUT event — matching the command path — rather than aborting the run.
func (r *Runner) runRecordStream(ctx context.Context, src RecordStreamSource) (Summary, error) {
	if src.Records == nil {
		return Summary{}, errors.New("reflow: RecordStreamSource.Records is required")
	}
	if !r.cfg.DryRun && r.cfg.ReadOnly {
		return Summary{}, errors.New("reflow: Config.ReadOnly requires DryRun for RecordStreamSource copy execution")
	}
	if err := r.validateRunGates(); err != nil {
		return Summary{}, err
	}
	if !r.cfg.DryRun && src.Resolve == nil {
		return Summary{}, errors.New("reflow: RecordStreamSource.Resolve is required for copy execution")
	}
	if r.cfg.RequireSourceMatch && !r.cfg.DryRun {
		preflightSrc, pfErr := preflightRecordStreamRevisionGetter(ctx, src)
		if pfErr != nil {
			return Summary{}, pfErr
		}
		src = preflightSrc
	}
	plan, err := r.prepareRun(ctx)
	if err != nil {
		return Summary{}, err
	}
	layout, capability, limiter, stats := plan.layout, plan.capability, plan.limiter, plan.stats

	// The record-stream source feeds the runner's worker pool through the producer
	// seam: recordStreamProducer is the serial reader stage (parse/validate/plan,
	// inline dry-run + INVALID_INPUT emission in input order, serial resolver), and
	// drivePlannedRecords owns the task queue, the EffectiveCeiling worker pool,
	// cancellation, and drain semantics. The AIMD limiter remains the per-operation
	// concurrency authority. Contract: per-object transitions stay ordered, exactly
	// one terminal record per accepted input, the summary follows worker join, and
	// global input order is not promised.
	producer := r.recordStreamProducer(src, layout, plan.rewrite, stats)
	if err := r.drivePlannedRecords(ctx, layout, stats, plan.stages, capability, limiter, plan.arbiter, producer); err != nil {
		return Summary{}, err
	}

	return r.finishRun(ctx, plan)
}

// preflightRecordStreamRevisionGetter peeks the first resolvable input record
// before prepareRun so a non-RevisionGetter source provider is refused before
// any destination IfAbsent write-probe mutates the destination. The read is
// strictly bounded by maxPreflightSniffBytes (including individual oversized
// lines), non-EOF read errors propagate immediately, unresolved/failed source
// resolution fails closed before destination probing, and the peeked prefix is
// replayed verbatim via io.MultiReader with the resolved provider cached.
func preflightRecordStreamRevisionGetter(ctx context.Context, src RecordStreamSource) (RecordStreamSource, error) {
	const maxPreflightSniffBytes = 1 << 20
	reader := bufio.NewReaderSize(src.Records, 64*1024)
	var prefetched bytes.Buffer
	var firstURI string
	var firstProvider string
	var firstVersionPresent bool
	var firstVersionID string

	for {
		remaining := maxPreflightSniffBytes - prefetched.Len()
		line, exceeded, readErr := readBoundedPreflightLine(reader, remaining)
		if len(line) > 0 {
			prefetched.Write(line)
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return RecordStreamSource{}, readErr
		}
		if exceeded {
			return RecordStreamSource{}, &ReplayUnverifiableError{
				Err: fmt.Errorf("%w: unable to resolve source provider within %d-byte preflight sniff limit", provider.ErrReplayUnverifiable, maxPreflightSniffBytes),
			}
		}
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				if in, parseErr := parseReflowInputLine(trimmed); parseErr == nil && in.SourceURI != "" {
					firstURI = in.SourceURI
					firstProvider = in.SourceProvider
					firstVersionPresent = in.SourceVersionIDPresent || in.SourceVersionID != ""
					firstVersionID = in.SourceVersionID
					break
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	replayed := io.MultiReader(bytes.NewReader(prefetched.Bytes()), reader)
	out := RecordStreamSource{Records: replayed, Resolve: src.Resolve}
	if firstURI == "" {
		return out, nil
	}
	if firstVersionPresent && (strings.TrimSpace(firstVersionID) == "" || firstVersionID == "null" || !ProviderSupportsNativeVersion(firstProvider)) {
		return RecordStreamSource{}, &ReplayUnverifiableError{Provider: firstProvider, Err: provider.ErrReplayUnverifiable}
	}
	prov, err := src.Resolve(ctx, firstURI)
	if err != nil {
		return RecordStreamSource{}, fmt.Errorf("source preflight connect failed: %w", err)
	}
	if _, ok := prov.(provider.RevisionGetter); !ok {
		return RecordStreamSource{}, &ReplayUnverifiableError{Provider: firstProvider, Err: provider.ErrReplayUnverifiable}
	}
	origResolve := src.Resolve
	var usedFirst bool
	out.Resolve = func(ctx context.Context, u string) (provider.Provider, error) {
		if !usedFirst && u == firstURI {
			usedFirst = true
			return prov, nil
		}
		return origResolve(ctx, u)
	}
	return out, nil
}

// readBoundedPreflightLine reads at most limit bytes until '\n' or EOF without
// allocating an unbounded line buffer. If more than limit bytes appear without
// finding '\n', exceeded is true.
func readBoundedPreflightLine(r *bufio.Reader, limit int) (line []byte, exceeded bool, err error) {
	if limit <= 0 {
		return nil, true, nil
	}
	for len(line) < limit {
		frag, sliceErr := r.ReadSlice('\n')
		if len(frag) > 0 {
			take := len(frag)
			if len(line)+take > limit {
				take = limit - len(line)
				line = append(line, frag[:take]...)
				if sliceErr != nil && !errors.Is(sliceErr, bufio.ErrBufferFull) && !errors.Is(sliceErr, io.EOF) {
					return line, true, sliceErr
				}
				return line, true, nil
			}
			line = append(line, frag...)
		}
		if sliceErr == nil {
			return line, false, nil
		}
		if errors.Is(sliceErr, bufio.ErrBufferFull) {
			continue
		}
		return line, false, sliceErr
	}
	// Filled exact limit without seeing '\n': check if the stream is already at EOF.
	if _, peekErr := r.Peek(1); peekErr != nil {
		if errors.Is(peekErr, io.EOF) {
			return line, false, io.EOF
		}
		return line, false, peekErr
	}
	return line, true, nil
}

// finishRun emits the terminal summary and maps it to the run's error, shared by
// every source form so one summary and terminal contract cannot drift between
// execution paths.
func (r *Runner) finishRun(ctx context.Context, plan runPlan) (Summary, error) {
	summary := plan.stats.summary(plan.layout.BaseURI, r.cfg.Collision.Mode, r.cfg.DestPrecheck, r.cfg.S3ETagSemantics, r.cfg.DryRun, plan.capability, plan.limiter.Snapshot())
	summary.ExecutionPath = ExecutionPathEngine
	if err := r.emitSummary(ctx, summary); err != nil {
		return Summary{}, err
	}
	if plan.stages != nil {
		plan.stages.AttachLimiterPeaks(plan.limiter)
	}
	if err := r.emitObjectPathStageStats(ctx, plan.stages.Snapshot()); err != nil {
		return Summary{}, err
	}
	if summary.InvalidInputs > 0 {
		// Mirror the command path, which writes the summary and then exits non-zero
		// on invalid inputs. The Summary is returned alongside the error.
		return Summary{SummaryRecord: summary}, &InvalidInputsError{Count: summary.InvalidInputs}
	}
	if summary.Errors > 0 {
		// Mirror the command path, which writes the summary and then exits non-zero
		// when object-level errors occurred. The Summary is returned alongside the error.
		return Summary{SummaryRecord: summary}, &ObjectErrorsError{Count: summary.Errors}
	}
	return Summary{SummaryRecord: summary}, nil
}

// positionalSource is a resolved positional selector: the run-level identity a
// positional run reports and records, plus the producer that enumerates it.
//
// selector is the run-level SOURCE SELECTOR. For an exact object it is that
// object's URI; for a prefix or pattern it is the prefix/pattern, which matches
// many objects and no single one. It is never item resume authority — each
// enumerated object carries its own exact object URI on the planned input.
type positionalSource struct {
	provider string
	bucket   string
	selector string
	producer func(runPlan) recordProducer
}

// runPositional executes a positional source: the run setup shared with every
// source form, then the positional run events, then enumeration through the
// producer seam.
//
// Ordering is load-bearing and mirrors the command path: the source-independent
// refusals (validateRunGates) and the caller's source-form checks have already
// run; then prepareRun emits the run record; then OnSource; then the
// source-run-metadata setup write; then enumeration. A failed OnSource aborts
// before the metadata write, before enumeration, and before any source provider
// operation.
func (r *Runner) runPositional(ctx context.Context, src positionalSource) (Summary, error) {
	plan, err := r.prepareRun(ctx)
	if err != nil {
		return Summary{}, err
	}
	if err := r.emitSource(ctx, SourceRunRecord{
		Provider: src.provider,
		Bucket:   src.bucket,
		URI:      src.selector,
	}); err != nil {
		return Summary{}, err
	}
	r.setSourceRunMetadata(ctx, SourceRunMetadata{
		Provider: src.provider,
		Bucket:   src.bucket,
		URI:      src.selector,
	})
	if err := r.drivePlannedRecords(ctx, plan.layout, plan.stats, plan.stages, plan.capability, plan.limiter, plan.arbiter, src.producer(plan)); err != nil {
		return Summary{}, err
	}
	return r.finishRun(ctx, plan)
}

// setSourceRunMetadata performs the run-level source setup write through the
// coordinator when the configured checkpoint store implements the optional
// SourceRunMetadataStore capability. A store without the capability is a clean
// no-op.
//
// The returned error is deliberately not propagated: the command path's direct
// call logs and continues, and this preserves that. It is a narrow claim — the
// run does not fail SOLELY AND IMMEDIATELY on this return. It is NOT a claim
// that a coordinator failure cannot fail the run: the writer is globally
// fail-closed, so a poisoned statement may still surface at a later
// strict-authority request.
func (r *Runner) setSourceRunMetadata(ctx context.Context, meta SourceRunMetadata) {
	if r.cfg.Checkpoint == nil {
		return
	}
	store, ok := r.cfg.Checkpoint.(SourceRunMetadataStore)
	if !ok {
		return
	}
	_ = store.SetSourceRunMetadata(ctx, meta)
}

// runObjectSource executes a single exact object addressed by URI — the engine
// form of the command's exact-object positional argument.
//
// The object is planned from the URI alone: no HEAD is issued to recover an
// etag, size, or last-modified, matching the command path, which enqueues an
// exact-object task carrying only provider, bucket, URI, and key. A later stage
// heads the source when a metadata or collision policy actually needs it.
func (r *Runner) runObjectSource(ctx context.Context, src ObjectSource) (Summary, error) {
	if strings.TrimSpace(src.URI) == "" {
		return Summary{}, errors.New("reflow: ObjectSource.URI is required")
	}
	if !r.cfg.DryRun && r.cfg.ReadOnly {
		return Summary{}, errors.New("reflow: Config.ReadOnly requires DryRun for ObjectSource copy execution")
	}
	if err := r.validateRunGates(); err != nil {
		return Summary{}, err
	}
	// The same parser the record stream applies to a raw URI line: s3-only and
	// exact-object, so a prefix or pattern reaching ObjectSource is refused here
	// rather than silently reflowing one object named like a prefix.
	//
	// URI must be the source AS SPELLED. Parsing is escape-aware, so an escaped
	// metacharacter is a literal key character; a caller that canonicalizes first
	// would strip the escape and have its exact object reclassified as a pattern.
	in, err := parseRawS3ObjectLine(src.URI, "ObjectSource.URI")
	if err != nil {
		return Summary{}, fmt.Errorf("reflow: %w", err)
	}
	if !r.cfg.DryRun && src.Provider == nil {
		return Summary{}, errors.New("reflow: ObjectSource.Provider is required for copy execution")
	}
	if r.cfg.RequireSourceMatch && !r.cfg.DryRun {
		if _, ok := src.Provider.(provider.RevisionGetter); !ok {
			return Summary{}, &ReplayUnverifiableError{Provider: in.SourceProvider, Err: provider.ErrReplayUnverifiable}
		}
	}
	return r.runPositional(ctx, positionalSource{
		provider: in.SourceProvider,
		bucket:   in.SourceBucket,
		// For an exact object the run-level selector and the object's own URI
		// coincide. They are still populated from one place each: a prefix source
		// sets a selector that matches no single object.
		selector: in.SourceURI,
		producer: func(plan runPlan) recordProducer {
			return r.objectSourceProducer(in, src.Provider, plan)
		},
	})
}

// objectSourceProducer is the producer for an ObjectSource: a single planned
// record, dispatched through the same seam every other source uses. The source
// provider is injected by the caller, so there is no resolver stage.
func (r *Runner) objectSourceProducer(in reflowInput, sourceProvider provider.Provider, plan runPlan) recordProducer {
	return func(ctx context.Context, deps producerDeps) error {
		if deps.stopped() {
			return nil
		}
		return r.planAndDispatch(ctx, in, sourceProvider, plan, deps)
	}
}

// planAndDispatch plans one already-parsed input and hands it to the worker
// pool, or emits it as a dry-run "planned" record. Both positional producers
// share it so the destination mapping, the dry-run branch, and the INVALID_INPUT
// disposition cannot drift between one object and one listed page.
//
// A destination the rewrite cannot map is a per-object INVALID_INPUT event and
// not a producer failure: the caller continues enumerating. The returned error
// is a sink failure.
func (r *Runner) planAndDispatch(ctx context.Context, in reflowInput, sourceProvider provider.Provider, plan runPlan, deps producerDeps) error {
	destRel, err := planDestRel(in, plan.rewrite)
	if err != nil {
		plan.stats.recordInvalidInput()
		return r.emitError(ctx, ErrorEvent{
			Code:    ErrCodeInvalidInput,
			Key:     in.SourceKey,
			Message: FormatErrorMessage("destination mapping unavailable", err),
			Details: map[string]any{"error": err.Error(), "source_uri": in.SourceURI},
		})
	}
	destKey := plan.layout.DestKey(destRel)
	task := plannedRecord{
		in:      in,
		destRel: destRel,
		destKey: destKey,
		destURI: plan.layout.DestURI(destKey),
		src:     sourceProvider,
	}
	if r.cfg.DryRun {
		rec := task.in.record(task.destURI, task.destKey, "planned")
		plan.stats.record(rec)
		return r.emitRecord(ctx, rec)
	}
	deps.dispatch(task)
	return nil
}

// runPrefixSource executes a listing prefix or glob pattern — the engine form of
// the command's prefix and pattern positional arguments.
//
// The source-form checks keep ObjectSource's established position relative to
// the shared gates, with one difference the form itself forces: the provider is
// required on both the dry and live paths, because List is how a prefix is
// planned at all. Every refusal here precedes prepareRun, so it precedes the run
// record, the resolved-source event, the source-run-metadata write, and any
// provider call.
func (r *Runner) runPrefixSource(ctx context.Context, src PrefixSource) (Summary, error) {
	if strings.TrimSpace(src.URI) == "" {
		return Summary{}, errors.New("reflow: PrefixSource.URI is required")
	}
	if !r.cfg.DryRun && r.cfg.ReadOnly {
		return Summary{}, errors.New("reflow: Config.ReadOnly requires DryRun for PrefixSource copy execution")
	}
	if err := r.validateRunGates(); err != nil {
		return Summary{}, err
	}
	// URI must be the source AS SPELLED: the parse is escape-aware, so an escaped
	// metacharacter stays a literal key character and only an unescaped one derives
	// a pattern. A caller that canonicalized first would have already collapsed
	// that distinction.
	parsed, matcher, err := parsePrefixSelector(src.URI)
	if err != nil {
		return Summary{}, fmt.Errorf("reflow: %w", err)
	}
	if src.Provider == nil {
		return Summary{}, errors.New("reflow: PrefixSource.Provider is required, in dry-run as well as copy, because List is the planning operation")
	}
	if r.cfg.RequireSourceMatch && !r.cfg.DryRun {
		if _, ok := src.Provider.(provider.RevisionGetter); !ok {
			return Summary{}, &ReplayUnverifiableError{Provider: parsed.Provider, Err: provider.ErrReplayUnverifiable}
		}
	}
	if interfaceContainsTypedNil(src.Enumerator) {
		return Summary{}, errors.New("reflow: PrefixSource.Enumerator contains a typed nil implementation")
	}
	if (src.Enumerator == nil) != (src.Authority == nil) {
		return Summary{}, errors.New("reflow: PrefixSource.Enumerator and PrefixSource.Authority must be supplied together")
	}
	if src.Enumerator != nil && !r.cfg.DryRun {
		if _, ok := r.cfg.Checkpoint.(LaneCheckpointStore); !ok {
			return Summary{}, errors.New("reflow: live partitioned PrefixSource requires a keyed lane checkpoint store")
		}
	}
	return r.runPositional(ctx, positionalSource{
		provider: parsed.Provider,
		bucket:   parsed.Bucket,
		// The run-level selector is the prefix or pattern itself. Unlike an exact
		// object it matches many objects and no single one, so it is never item
		// resume authority — each listed object carries its own exact URI onto its
		// planned input. The canonical spelling is what the command path records for
		// the same argument.
		selector: parsed.String(),
		producer: func(plan runPlan) recordProducer {
			return r.prefixSourceProducer(parsed, matcher, src.Provider, src.Enumerator, src.Authority, plan)
		},
	})
}

// parsePrefixSelector parses a positional prefix or pattern selector and builds
// its matcher.
//
// The matcher is built ONLY for a pattern, from the full glob, matching the
// command path. A plain prefix therefore has no matcher and admits every listed
// object, rather than being re-tested against a pattern derived from itself.
func parsePrefixSelector(rawURI string) (*uri.ObjectURI, *match.Matcher, error) {
	parsed, err := uri.ParseURI(rawURI)
	if err != nil {
		return nil, nil, err
	}
	if parsed.Provider != string(provider.ProviderS3) {
		return nil, nil, fmt.Errorf("unsupported provider %q", parsed.Provider)
	}
	if !parsed.IsPrefix() && !parsed.IsPattern() {
		return nil, nil, errors.New("PrefixSource.URI must be a prefix or pattern URI")
	}
	if !parsed.IsPattern() {
		return parsed, nil, nil
	}
	matcher, err := match.New(match.Config{Includes: []string{parsed.Pattern}})
	if err != nil {
		return nil, nil, err
	}
	return parsed, matcher, nil
}

// prefixSourceProducer is the producer for a PrefixSource: paginated List,
// optional pattern filtering, and per-object dispatch from inside the page loop.
//
// Dispatch happens as each object is read, never after the listing completes, so
// the retained working set is one page rather than the whole selector and copies
// begin while later pages are still being listed. Objects are planned from the
// listing itself — etag, size, and last-modified come from List, so planning
// issues no HEAD.
//
// A List failure returns a SourceEnumerationError, which is the producer seam's
// stop-discovery-with-drain mode: no later page is requested and no later object
// is admitted, while work already admitted still drains to its own terminals.
func (r *Runner) prefixSourceProducer(parsed *uri.ObjectURI, matcher *match.Matcher, sourceProvider provider.Provider, enumerator producer.LaneEnumerator, authority *partition.Authority, plan runPlan) recordProducer {
	selector := sanitizeSourceURI(parsed.String())
	return func(ctx context.Context, deps producerDeps) error {
		if enumerator != nil {
			return r.partitionedPrefixSourceProducer(ctx, parsed, matcher, sourceProvider, enumerator, authority, plan, deps, selector)
		}
		var token string
		for {
			if deps.stopped() {
				return nil
			}
			res, err := sourceProvider.List(ctx, provider.ListOptions{Prefix: parsed.Key, ContinuationToken: token})
			// Cancellation outranks the enumeration-failure classification. A
			// context-aware provider returns ctx.Err() from a List the pool context
			// cancelled, and a producer-returned error outranks ctx.Err() at the seam,
			// so wrapping unconditionally would retype a cancelled run as an unlistable
			// source and hand the command the wrong disposition. Checked before both the
			// error and the nil-result branches, since either can be what a cancelled
			// provider returns. With a live context it is a no-op: a genuine List
			// failure stays the typed enumeration failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if err != nil {
				return &SourceEnumerationError{Selector: selector, Err: err}
			}
			if res == nil {
				return &SourceEnumerationError{Selector: selector, Err: errors.New("provider returned no list result")}
			}
			for _, obj := range res.Objects {
				if deps.stopped() {
					return nil
				}
				// The pattern is matched against the FULL object key, not a key made
				// relative to the derived listing prefix.
				if matcher != nil && !matcher.Match(obj.Key) {
					continue
				}
				if err := r.planAndDispatch(ctx, listedObjectInput(parsed, obj), sourceProvider, plan, deps); err != nil {
					return err
				}
			}
			// Both stop signals terminate, so a provider that reports truncation
			// without a token cannot keep the producer re-listing the same page.
			if !res.IsTruncated || res.ContinuationToken == "" {
				return nil
			}
			token = res.ContinuationToken
		}
	}
}

func (r *Runner) partitionedPrefixSourceProducer(
	ctx context.Context,
	parsed *uri.ObjectURI,
	matcher *match.Matcher,
	sourceProvider provider.Provider,
	enumerator producer.LaneEnumerator,
	authority *partition.Authority,
	plan runPlan,
	deps producerDeps,
	selector string,
) error {
	enumCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	objects, errc := enumerator.Stream(enumCtx)
	if r.cfg.DryRun {
		for item := range objects {
			if deps.stopped() {
				return nil
			}
			if err := authority.AuthorizeLane(item.Lane); err != nil {
				return fmt.Errorf("reflow: partitioned source object carries unauthorized lane identity: %w", err)
			}
			if matcher != nil && !matcher.Match(item.Object.Key) {
				continue
			}
			if err := r.planAndDispatch(ctx, listedObjectInput(parsed, item.Object), sourceProvider, plan, deps); err != nil {
				return err
			}
		}
		if enumErr := <-errc; enumErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return &SourceEnumerationError{Selector: selector, Err: enumErr}
		}
		return nil
	}

	laneStore := r.cfg.Checkpoint.(LaneCheckpointStore)
	coordinator, err := producer.NewCoordinator(authority, laneStore, laneStore.ResumeEnabled())
	if err != nil {
		return err
	}
	batch := make([]producer.LaneObject, 0, producer.DurableBatchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		admitted, err := coordinator.AdmitBatch(ctx, batch)
		if err != nil {
			return err
		}
		err = persistThenDispatchBatch(ctx, coordinator, admitted, matcher, func(item durableDispatchItem) error {
			in := listedObjectInput(parsed, item.object)
			in.UnitKey = item.unit.UnitKey
			in.SourceRevision = item.revision
			in.AdmissionError = item.refusal
			return r.planAndDispatch(ctx, in, sourceProvider, plan, deps)
		})
		if err != nil {
			return err
		}
		batch = batch[:0]
		return nil
	}
	for item := range objects {
		if deps.stopped() {
			return nil
		}
		batch = append(batch, item)
		if len(batch) == producer.DurableBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if enumErr := <-errc; enumErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &SourceEnumerationError{Selector: selector, Err: enumErr}
	}
	return coordinator.MarkEOF(ctx)
}

type durableDispatchItem struct {
	object   provider.ObjectSummary
	unit     producer.WorkUnit
	revision provider.SourceRevision
	refusal  error
}

// persistThenDispatchBatch is the source-to-worker durability barrier. The
// callback cannot run until every emitting outcome and work unit in the batch
// has committed. Keeping dispatch inside this seam makes the crash ordering
// directly testable without relying on worker scheduling.
func persistThenDispatchBatch(
	ctx context.Context,
	coordinator *producer.Coordinator,
	admitted []producer.AdmittedObject,
	matcher *match.Matcher,
	dispatch func(durableDispatchItem) error,
) error {
	durable := producer.DurableBatch{
		Outcomes:  make([]producer.ProbeOutcome, 0, len(admitted)),
		WorkUnits: make([]producer.WorkUnit, 0, len(admitted)),
	}
	dispatchItems := make([]durableDispatchItem, 0, len(admitted))
	for _, admittedObject := range admitted {
		if admittedObject.Refusal != nil {
			dispatchItems = append(dispatchItems, durableDispatchItem{
				object:  admittedObject.Item.Object,
				refusal: admittedObject.Refusal,
			})
			continue
		}
		if matcher != nil && !matcher.Match(admittedObject.Item.Object.Key) {
			durable.Outcomes = append(durable.Outcomes, producer.ProbeOutcome{
				AdmissionKey: admittedObject.Admission.AdmissionKey,
				Outcome:      producer.OutcomeFiltered,
			})
			continue
		}
		unit, err := coordinator.WorkUnit(admittedObject.Admission, "reflow")
		if err != nil {
			return err
		}
		durable.Outcomes = append(durable.Outcomes, producer.ProbeOutcome{
			AdmissionKey: admittedObject.Admission.AdmissionKey,
			Outcome:      producer.OutcomeEmitted,
		})
		durable.WorkUnits = append(durable.WorkUnits, unit)
		dispatchItems = append(dispatchItems, durableDispatchItem{
			object:   admittedObject.Item.Object,
			unit:     unit,
			revision: admittedObject.Admission.SourceRevision,
		})
	}
	if err := coordinator.PersistDurableBatch(ctx, durable); err != nil {
		return err
	}
	for _, item := range dispatchItems {
		if err := dispatch(item); err != nil {
			return err
		}
	}
	return nil
}

// listedObjectInput builds the planned input for one listed object.
//
// The object URI is the item's own exact address — the value that becomes its
// checkpoint authority — and never the selector it was listed under. Size and
// ETag digest comparability preserve the adapter's positive evidence so an
// omitted Size field is never misread as a measured zero-byte object.
func listedObjectInput(parsed *uri.ObjectURI, obj provider.ObjectSummary) reflowInput {
	return reflowInput{
		SourceProvider:   parsed.Provider,
		SourceBucket:     parsed.Bucket,
		SourceURI:        fmt.Sprintf("%s://%s/%s", parsed.Provider, parsed.Bucket, obj.Key),
		SourceKey:        obj.Key,
		SourceETag:       obj.ETag,
		SourceETagDigest: obj.ETagContentDigest,
		SourceSize:       obj.Size,
		SourceSizeKnown:  obj.SizeKnown && obj.Size >= 0,
		SourceLastMod:    obj.LastModified,
		RoutingClass:     "normal",
	}
}

// validateRunGates runs the source-independent pre-read refusals every source
// form owes a caller: collision-mode support, the collision write-precondition
// capability, and the provenance plan (including a callable sidecar putter).
// They are shared rather than copied per source form so the fail-closed boundary
// cannot drift between execution paths — the one place drift would be least
// visible and least acceptable.
//
// Source-form checks (a record stream's Records/Resolve, a positional source's
// URI and provider) are NOT here: they stay with their source, in that source's
// established order relative to these gates.
func (r *Runner) destPrecheckHeadEnabled() bool {
	return strings.TrimSpace(r.cfg.DestPrecheck) == DestPrecheckHead
}

func (r *Runner) validateRunGates() error {
	if _, err := NormalizeDestPrecheck(r.cfg.DestPrecheck); err != nil {
		return fmt.Errorf("reflow: %w", err)
	}
	if _, err := NormalizeS3ETagSemantics(r.cfg.S3ETagSemantics); err != nil {
		return fmt.Errorf("reflow: %w", err)
	}
	if r.cfg.RequireCreateOnly {
		if err := RequireCreateOnlyCollisionMode(r.cfg.Collision.Mode); err != nil {
			return fmt.Errorf("reflow: %w", err)
		}
		if r.cfg.Destination.ProviderID == string(provider.ProviderFile) {
			return &CreateOnlyUnverifiedError{
				Root:     "destination",
				Provider: r.cfg.Destination.ProviderID,
				Code:     ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_unsupported",
			}
		}
		if r.cfg.Provenance.Enabled() && r.cfg.Provenance.isFileMirror() {
			return &CreateOnlyUnverifiedError{
				Root:     "sidecar",
				Provider: string(provider.ProviderFile),
				Code:     ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_unsupported",
			}
		}
	}
	if !r.cfg.DryRun && !recordStreamCopyCollisionModeSupported(r.cfg.Collision.Mode) {
		return ErrNotImplemented
	}
	// The library owns the collision write-precondition capability check (ADR-0006
	// authority), before any stream read, event emission, IfAbsent probe, or
	// destination mutation — a direct embedder must be refused the same way the
	// command adapter refuses it, not left to fail only on the first conflict.
	if err := r.validateCollisionCapability(); err != nil {
		return err
	}
	// The provenance plan is validated in the library (the ADR-0006 authority)
	// before any stream read, event emission, provider probe, or destination
	// mutation, so a direct embedder is refused the same way the command adapter
	// is — never left to fail only when the first sidecar write is attempted.
	if err := r.cfg.Provenance.Validate(); err != nil {
		return fmt.Errorf("reflow: %w", err)
	}
	// Live provenance requires a callable sidecar ObjectPutter on the resolved
	// authority before any stream read, event emission, provider probe, or
	// destination mutation: a locally knowable capability absence is
	// refused up front, not discovered after the first main object has landed.
	// Dry-run writes no sidecars, so it needs no putter.
	if !r.cfg.DryRun && r.cfg.Provenance.Enabled() {
		sidecarDst := r.cfg.Provenance.sidecarProvider(r.cfg.Destination.Provider)
		if sidecarDst == nil {
			return errors.New("reflow: provenance sidecar destination is not configured")
		}
		if _, ok := sidecarDst.(provider.ObjectPutter); !ok {
			return errors.New("reflow: provenance sidecar destination does not support PutObject")
		}
	}
	return nil
}

// runPlan is the source-independent execution plan prepareRun resolves: the
// destination binding, the compiled rewrite, the IfAbsent capability, and the
// run-scoped concurrency/accounting state the worker pool and summary share.
type runPlan struct {
	layout     DestLayout
	rewrite    *transfer.ReflowRewrite
	capability IfAbsentCapability
	limiter    *ConcurrencyLimiter
	stats      *runStats
	stages     *StageStats
	arbiter    *destKeyArbiter
}

// prepareRun resolves the source-independent execution plan and emits the run
// event, after validateRunGates and after the caller's own source-form checks.
// It performs the first destination I/O of a live run (the IfAbsent capability
// probe), so every locally knowable refusal must already have happened.
func (r *Runner) prepareRun(ctx context.Context) (runPlan, error) {
	layout, err := ParseDestLayout(r.cfg.Destination.BaseURI)
	if err != nil {
		return runPlan{}, err
	}
	// Verify a mirrored object-store sidecar root against the actual resolved
	// destination before any I/O: a caller's SameBucketAsDest assertion is proven,
	// not trusted, so a self-asserted same-bucket root that names a different
	// bucket or provider is refused fail-closed rather than emitting a run echo
	// that disagrees with the write authority.
	if err := r.cfg.Provenance.ValidateAgainstDestination(layout.ProviderID, layout.Bucket); err != nil {
		return runPlan{}, fmt.Errorf("reflow: %w", err)
	}
	rewrite, err := r.compileRewrite()
	if err != nil {
		return runPlan{}, err
	}

	var capability IfAbsentCapability
	if r.cfg.RequireCreateOnly {
		if isObjectStoreProviderID(layout.ProviderID) && !IsCanonicalObjectStoreKeyPrefix(layout.Prefix) {
			return runPlan{}, &CreateOnlyUnverifiedError{
				Root:     "destination",
				Provider: layout.ProviderID,
				Code:     ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_noncanonical_prefix",
			}
		}
		if r.cfg.Provenance.Enabled() && r.cfg.Provenance.Placement.Mode == ProvenancePlacementMirror && r.cfg.Provenance.Placement.SidecarRoot != nil {
			sidecarRoot := r.cfg.Provenance.Placement.SidecarRoot
			if isObjectStoreProvenanceProvider(sidecarRoot.Provider) && !IsCanonicalObjectStoreKeyPrefix(sidecarRoot.Prefix) {
				return runPlan{}, &CreateOnlyUnverifiedError{
					Root:     "sidecar",
					Provider: sidecarRoot.Provider,
					Code:     ErrCodeCreateOnlyUnverified,
					Reason:   "create_only_noncanonical_prefix",
				}
			}
		}
		if r.cfg.DryRun {
			capability = dryRunIfAbsentCapability(r.cfg.Destination.ProviderID, r.cfg.Collision.Mode)
			capability.FallbackActive = false
			capability.CreateOnlyRequested = true
			capability.CreateOnlyVerified = BoolPtr(false)
		} else {
			if r.cfg.ReadOnly {
				return runPlan{}, &CreateOnlyUnverifiedError{
					Root:     "destination",
					Provider: layout.ProviderID,
					Code:     ErrCodeCreateOnlyUnverified,
					Reason:   ProbeErrorReasonMutationDisabled,
				}
			}
			destProbePrefix := reflowProbePrefix(layout)
			var (
				sidecarRoot        *ProvenanceSidecarRoot
				sidecarDst         provider.Provider
				sidecarProbePrefix string
				distinctSidecar    bool
			)
			if r.cfg.Provenance.Enabled() && r.cfg.Provenance.Placement.Mode == ProvenancePlacementMirror && r.cfg.Provenance.Placement.SidecarRoot != nil {
				sidecarRoot = r.cfg.Provenance.Placement.SidecarRoot
				sidecarDst = r.cfg.Provenance.sidecarProvider(r.cfg.Destination.Provider)
				sidecarProbePrefix = ProbePrefixForKeyPrefix(sidecarRoot.Prefix)
				distinctSidecar = r.cfg.Provenance.isFileMirror() || sidecarProbePrefix != destProbePrefix
			}
			needSidecarReadOnDst := r.cfg.Provenance.Enabled() && !distinctSidecar
			if err := RequireCreateOnlyCapability(r.cfg.Destination.Provider, needSidecarReadOnDst); err != nil {
				return runPlan{}, &CreateOnlyUnverifiedError{
					Root:     "destination",
					Provider: layout.ProviderID,
					Code:     ErrCodeCreateOnlyUnverified,
					Reason:   "create_only_unsupported",
					Err:      err,
				}
			}
			destCap, destRawErr := ProbeIfAbsentForRoot(ctx, r.cfg.Destination.Provider, destProbePrefix)
			if w := probeCleanupWarning(layout.ProviderID, r.cfg.Collision.Mode, destCap); w != nil {
				if err := r.emitWarning(ctx, *w); err != nil {
					return runPlan{}, err
				}
			}
			if destCap.ProbeStatus != preflight.IfAbsentProbeHonored {
				return runPlan{}, BuildCreateOnlyRefusalError("destination", layout.ProviderID, destCap, destRawErr)
			}
			// Probe any distinct sidecar root/prefix before workers start (even in
			// the same bucket, since prefixes can carry different bucket policies).
			if distinctSidecar {
				if err := RequireCreateOnlyCapability(sidecarDst, true); err != nil {
					return runPlan{}, &CreateOnlyUnverifiedError{
						Root:     "sidecar",
						Provider: sidecarRoot.Provider,
						Code:     ErrCodeCreateOnlyUnverified,
						Reason:   "create_only_unsupported",
						Err:      err,
					}
				}
				sidecarCap, sidecarRawErr := ProbeIfAbsentForRoot(ctx, sidecarDst, sidecarProbePrefix)
				if w := probeCleanupWarning(sidecarRoot.Provider, r.cfg.Collision.Mode, sidecarCap); w != nil {
					w.Details["root"] = "sidecar"
					if err := r.emitWarning(ctx, *w); err != nil {
						return runPlan{}, err
					}
				}
				if sidecarCap.ProbeStatus != preflight.IfAbsentProbeHonored {
					return runPlan{}, BuildCreateOnlyRefusalError("sidecar", sidecarRoot.Provider, sidecarCap, sidecarRawErr)
				}
			}
			destCap.CreateOnlyRequested = true
			destCap.CreateOnlyVerified = BoolPtr(true)
			destCap.FallbackActive = false
			capability = destCap
		}
	} else if r.cfg.DryRun {
		capability = dryRunIfAbsentCapability(r.cfg.Destination.ProviderID, r.cfg.Collision.Mode)
	} else {
		capability = liveIfAbsentCapability(ctx, r.cfg.Destination.Provider, layout, r.cfg.Collision.Mode, r.cfg.ReadOnly)
	}
	limiter := NewConcurrencyLimiter(r.cfg.Concurrency)
	limiter.ResetOccupancyWindow()
	runConcurrency := limiter.Snapshot()

	// Event order is irrelevant: an EventSink consumer is event-based, and the
	// parity harness normalizes by sorting.
	if err := r.emitRun(ctx, RunRecord{
		DestURI:             layout.BaseURI,
		DryRun:              r.cfg.DryRun,
		Parallel:            r.cfg.Concurrency.RequestedCeiling,
		ExecutionPath:       ExecutionPathEngine,
		ConcurrencyStats:    runConcurrency,
		DestPrecheck:        DestPrecheckRecordValue(r.cfg.DestPrecheck),
		S3ETagSemantics:     S3ETagSemanticsRecordValue(r.cfg.S3ETagSemantics),
		CreateOnlyRequested: capability.CreateOnlyRequested,
		CreateOnlyVerified:  capability.CreateOnlyVerified,
		Provenance:          r.cfg.Provenance.RunConfig(),
	}); err != nil {
		return runPlan{}, err
	}
	if !r.cfg.RequireCreateOnly {
		if w := fallbackWarning(r.cfg.Destination.ProviderID, r.cfg.Collision.Mode, capability); w != nil {
			if err := r.emitWarning(ctx, *w); err != nil {
				return runPlan{}, err
			}
		}
		if w := probeCleanupWarning(r.cfg.Destination.ProviderID, r.cfg.Collision.Mode, capability); w != nil {
			if err := r.emitWarning(ctx, *w); err != nil {
				return runPlan{}, err
			}
		}
	}

	return runPlan{
		layout:     layout,
		rewrite:    rewrite,
		capability: capability,
		limiter:    limiter,
		stats:      newRunStats(),
		stages:     newStageStats(),
		arbiter:    newDestKeyArbiter(),
	}, nil
}

// recordProducer enumerates a source on the serial planning stage and hands
// plannable live-copy records to the runner's worker pool via deps.dispatch. It
// runs in the runner's calling goroutine — never concurrently with itself — so a
// SourceResolver and per-source planning need no internal synchronization. The
// runner drives it with the pool context, so a worker fatal or a context
// cancellation interrupts context-aware enumeration and I/O promptly rather than
// only at the next deps.stopped() poll.
//
// The contract carries two shutdown modes:
//   - Stop-discovery-with-drain: the producer returns a non-nil error. Enumeration
//     stops and the run fails with that error, but ADMITTED work drains — the
//     runner closes the task queue and lets queued and in-flight copies finish. A
//     producer-returned error never itself cancels admitted work.
//   - Fatal cancellation: a worker's unrecoverable error, or context cancellation,
//     cancels the pool; queued-but-unstarted copies are skipped. The producer
//     observes it through the pool context (and deps.stopped()) and returns; the
//     runner surfaces the fatal or context error, which outranks any producer
//     return.
type recordProducer func(ctx context.Context, deps producerDeps) error

// producerDeps are the runner-owned queue operations a producer feeds. The runner
// owns the task channel, worker pool, and cancellation; the producer only supplies
// records and observes cancellation — it never owns the queue (ADR-0006
// producer-seam contract).
type producerDeps struct {
	// dispatch queues one planned live-copy record for the worker pool. It blocks
	// until the record is queued or the pool stops, returning false when the pool
	// has stopped (the producer should cease enumerating).
	dispatch func(plannedRecord) bool
	// stopped reports whether the worker pool has been cancelled (a worker fatal or
	// context cancellation). The producer polls it to break enumeration.
	stopped func() bool
}

// drivePlannedRecords runs the records a producer enumerates through the worker
// pool. The runner owns the task queue, the EffectiveCeiling worker pool,
// cancellation, and drain semantics; the producer only feeds records via the deps
// it is handed. Error precedence: a worker fatal outranks any producer return; a
// producer reader/sink error outranks context cancellation; cancellation outranks
// a scanner read error (the producer orders the last two at its scan completion).
// See recordProducer for the two shutdown modes.
func (r *Runner) drivePlannedRecords(ctx context.Context, layout DestLayout, stats *runStats, stages *StageStats, capability IfAbsentCapability, limiter *ConcurrencyLimiter, arbiter *destKeyArbiter, producer recordProducer) error {
	poolCtx, cancelPool := context.WithCancel(ctx)
	defer cancelPool()
	// Workers sized to fill the larger domain (dest may be 2× under PR2). Domain
	// Acquire still bounds in-flight stages; memory ledger bounds buffers.
	// When dest-bound, workers sit on dest; when source frees, they refill source.
	workers := DestAdmittedN(r.cfg.Concurrency)
	if workers < r.cfg.Concurrency.EffectiveCeiling {
		workers = r.cfg.Concurrency.EffectiveCeiling
	}
	if workers < 1 {
		workers = 1
	}
	var (
		fatalMu  sync.Mutex
		fatalErr error
	)
	recordFatal := func(err error) {
		fatalMu.Lock()
		if fatalErr == nil {
			fatalErr = markDetected(err)
		}
		fatalMu.Unlock()
		cancelPool()
	}

	tasks := make(chan plannedRecord, workers*2)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				if poolCtx.Err() != nil {
					continue // drain remaining tasks after cancellation
				}
				if err := r.copyAndEmit(poolCtx, task.src, layout, stats, stages, capability, limiter, arbiter, task.in, task.destRel, task.destKey, task.destURI); err != nil {
					recordFatal(err)
				}
			}
		}()
	}

	deps := producerDeps{
		dispatch: func(task plannedRecord) bool {
			select {
			case tasks <- task:
				return true
			case <-poolCtx.Done():
				return false
			}
		},
		stopped: func() bool { return poolCtx.Err() != nil },
	}
	// Drive the producer with the pool context so a worker fatal (recordFatal →
	// cancelPool) or a parent-context cancellation interrupts context-aware
	// producer enumeration and I/O promptly, not only at the next stopped() poll.
	// A producer-returned error does not cancel the pool, so admitted work drains.
	producerErr := markDetected(producer(poolCtx, deps))
	close(tasks)
	wg.Wait()

	fatalMu.Lock()
	firstErr := fatalErr
	fatalMu.Unlock()
	if firstErr == nil {
		firstErr = producerErr
	}
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// recordStreamProducer is the producer for a RecordStreamSource: the serial
// reader stage that scans the preselected reflow-input stream. It parses,
// validates, and plans each record; emits dry-run "planned" records and
// INVALID_INPUT events inline (so those keep input order); resolves the source
// provider on this serial stage (the resolver is never invoked concurrently); and
// dispatches plannable live copies to the worker pool. A parse/emit/resolve-emit
// sink failure returns an error (stop-discovery-with-drain); scanner read errors
// surface at loop end.
func (r *Runner) recordStreamProducer(src RecordStreamSource, layout DestLayout, rewrite *transfer.ReflowRewrite, stats *runStats) recordProducer {
	return func(ctx context.Context, deps producerDeps) error {
		sourceIdentity := ""
		advisoryWarnings := NewAdvisoryWarningTracker()
		scanner := bufio.NewScanner(src.Records)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			if deps.stopped() {
				break
			}
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			task, ok, err := r.planInputLine(ctx, layout, rewrite, stats, &sourceIdentity, advisoryWarnings, line)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			if r.cfg.DryRun {
				rec := task.in.record(task.destURI, task.destKey, "planned")
				stats.record(rec)
				if err := r.emitRecord(ctx, rec); err != nil {
					return err
				}
				continue
			}
			// Source resolution stays on the serial reader stage: SourceResolver
			// implementations are never invoked concurrently, so the adapter's lazy
			// provider cache needs no synchronization and library resolvers carry no
			// hidden concurrency requirement. Identity validation (planInputLine)
			// precedes resolution, so a divergent source root never resolves.
			sourceProvider, resolveErr := src.Resolve(ctx, task.in.SourceURI)
			if resolveErr != nil {
				// A resolve error caused by pool-context cancellation (a worker fatal
				// or parent cancellation) is not an object failure: surface the
				// context error and stop rather than manufacturing a failed record and
				// error event for a source whose connection was never really attempted.
				// Ordinary resolve errors with a live context still surface below.
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := r.recordObjectError(ctx, stats, task.in, task.destURI, task.destKey, "failed to connect to provider", resolveErr, map[string]any{"source_uri": sanitizeSourceURI(task.in.SourceURI), "dest_uri": task.destURI}, nil); err != nil {
					return err
				}
				continue
			}
			if r.cfg.RequireSourceMatch {
				if _, ok := sourceProvider.(provider.RevisionGetter); !ok {
					return &ReplayUnverifiableError{Provider: task.in.SourceProvider, Err: provider.ErrReplayUnverifiable}
				}
			}
			task.src = sourceProvider
			if !deps.dispatch(task) {
				// Pool stopped (worker fatal or context cancellation): the enqueue
				// did not happen; continue so the next stopped() check breaks the
				// loop. Admitted work still drains.
				continue
			}
		}
		// Context cancellation outranks a scanner read error: when the pool context
		// is done (worker fatal or parent cancellation), surface that rather than a
		// scanner error observed on the same pass. Reader/sink errors returned above
		// already outrank cancellation, so they are not reached here.
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := scanner.Err(); err != nil {
			return err
		}
		if warning, ok := advisoryWarnings.CapSummaryWarning(); ok {
			if err := r.emitWarning(ctx, warning); err != nil {
				return err
			}
		}
		return nil
	}
}

func recordStreamCopyCollisionModeSupported(mode string) bool {
	switch mode {
	case CollisionSkipIfDuplicate, CollisionFail, CollisionOverwrite, CollisionOverwriteIfSourceNewer:
		return true
	default:
		return false
	}
}

// MissingConditionalCapabilityError reports that a destination provider cannot
// honor a conditional-write predicate a collision mode requires. It carries the
// provider-dispatch capability label so the command adapter can surface a
// structured missing_capability preflight detail identical to its other
// capability errors, and both the library and the command adapter derive it from
// the same RequireSourceNewerCapability authority.
type MissingConditionalCapabilityError struct {
	// Mode is the collision mode that required the missing predicate.
	Mode string
	// MissingCapability is the provider-dispatch capability label, e.g.
	// "ConditionalPutter.IfMatchETag" or "ConditionalMultipartCompleter.IfMatchETag".
	MissingCapability string
	// reason is the human-readable defect phrased for the destination provider.
	reason string
}

func (e *MissingConditionalCapabilityError) Error() string {
	if e.Mode == "require-create-only" {
		return fmt.Sprintf("destination provider %s, required by --require-create-only", e.reason)
	}
	return fmt.Sprintf("destination provider %s, required by --on-collision=%s", e.reason, e.Mode)
}

// RequireSourceNewerCapability validates, from the destination provider's own
// capability declaration, that it can honor the conditional-write predicates
// overwrite-if-source-newer needs before any read or destination mutation:
//   - an If-Match single-PUT compare-and-swap, always; and
//   - conditional multipart completion when the provider routes large objects
//     through multipart (implements MultipartUploader), so a >threshold overwrite
//     cannot upload parts and then discover the predicate is unsupported only at
//     completion time.
//
// The provider's ConditionalCapabilityReporter declaration is the authority: a
// provider that does not declare its conditional-write capabilities cannot prove
// If-Match support and is refused fail-closed. The mere presence of
// ConditionalPutter is never accepted as proof — an IfAbsent-only implementation
// exposes ConditionalPutter yet cannot honor If-Match.
//
// A declared predicate must additionally be paired with the callable interface
// that exercises it. Local method availability is fully knowable and fails closed
// here, distinct from the remote-endpoint trust boundary (a declaring adapter's
// remote endpoint is trusted to honor the advertised predicate or return the
// documented unsupported error). Without this, a contradictory adapter — one that
// declares If-Match but does not implement ConditionalPutter, or declares
// conditional multipart completion but does not implement
// ConditionalMultipartCompleter — would pass the pre-I/O gate and then land a
// fresh key unconditionally through the head fallback, or upload parts before
// discovering completion is unavailable. Both the library
// (validateCollisionCapability) and the command adapter (ensureCollisionCapability)
// call this so the two surfaces refuse identically.
// RequireCreateOnlyCollisionMode enforces the collision modes compatible with
// --require-create-only / Config.RequireCreateOnly. Only non-replacing modes
// (skip-if-duplicate and fail) are accepted; overwrite,
// overwrite-if-source-newer (If-Match replacement), and quarantine
// (unconditional quarantine writes) are refused up front.
func RequireCreateOnlyCollisionMode(mode string) error {
	switch mode {
	case CollisionSkipIfDuplicate, CollisionFail:
		return nil
	case CollisionOverwrite, CollisionOverwriteIfSourceNewer, CollisionQuarantine:
		return fmt.Errorf("--require-create-only cannot be combined with --on-collision=%s (only skip-if-duplicate and fail are allowed)", mode)
	default:
		return fmt.Errorf("--require-create-only requires --on-collision=skip-if-duplicate or --on-collision=fail")
	}
}

// RequireCreateOnlyCapability validates, from a destination or sidecar
// provider's capability declaration and callable interfaces, that it can honor
// create-only (If-Absent) publication before any user-key write:
//   - declared IfAbsent capability backed by a callable ConditionalPutter;
//   - when the provider supports multipart uploads (implements
//     MultipartUploader), declared ConditionalMultipartCompletion backed by a
//     callable ConditionalMultipartCompleter;
//   - when sidecar conflict comparison is needed, a callable ObjectGetter.
func RequireCreateOnlyCapability(dst provider.Provider, needSidecarRead bool) error {
	reporter, ok := dst.(provider.ConditionalCapabilityReporter)
	if !ok {
		return &MissingConditionalCapabilityError{
			Mode:              "require-create-only",
			MissingCapability: "ConditionalPutter.IfAbsent",
			reason:            "does not declare conditional-write capabilities (If-Absent)",
		}
	}
	caps := reporter.ConditionalWriteCapabilities()
	if !caps.IfAbsent {
		return &MissingConditionalCapabilityError{
			Mode:              "require-create-only",
			MissingCapability: "ConditionalPutter.IfAbsent",
			reason:            "does not declare If-Absent write precondition support",
		}
	}
	if _, ok := dst.(provider.ConditionalPutter); !ok {
		return &MissingConditionalCapabilityError{
			Mode:              "require-create-only",
			MissingCapability: "ConditionalPutter.IfAbsent",
			reason:            "declares If-Absent support but does not implement ConditionalPutter",
		}
	}
	if _, isMultipart := dst.(provider.MultipartUploader); isMultipart {
		if !caps.ConditionalMultipartCompletion {
			return &MissingConditionalCapabilityError{
				Mode:              "require-create-only",
				MissingCapability: "ConditionalMultipartCompleter.IfAbsent",
				reason:            "supports multipart uploads but does not declare conditional multipart completion (If-Absent) for large objects",
			}
		}
		if _, ok := dst.(provider.ConditionalMultipartCompleter); !ok {
			return &MissingConditionalCapabilityError{
				Mode:              "require-create-only",
				MissingCapability: "ConditionalMultipartCompleter.IfAbsent",
				reason:            "declares conditional multipart completion but does not implement ConditionalMultipartCompleter",
			}
		}
	}
	if needSidecarRead {
		if _, ok := dst.(provider.ObjectGetter); !ok {
			return &MissingConditionalCapabilityError{
				Mode:              "require-create-only",
				MissingCapability: "ObjectGetter",
				reason:            "does not implement ObjectGetter required to compare existing provenance sidecars on conflict",
			}
		}
	}
	return nil
}

func RequireSourceNewerCapability(dst provider.Provider) error {
	reporter, ok := dst.(provider.ConditionalCapabilityReporter)
	if !ok {
		return &MissingConditionalCapabilityError{
			Mode:              CollisionOverwriteIfSourceNewer,
			MissingCapability: "ConditionalPutter.IfMatchETag",
			reason:            "does not declare conditional-write capabilities (If-Match)",
		}
	}
	caps := reporter.ConditionalWriteCapabilities()
	if !caps.IfMatchETag {
		return &MissingConditionalCapabilityError{
			Mode:              CollisionOverwriteIfSourceNewer,
			MissingCapability: "ConditionalPutter.IfMatchETag",
			reason:            "does not honor the If-Match write precondition",
		}
	}
	// The declared If-Match predicate must be exercisable: the adapter must
	// implement ConditionalPutter, not merely advertise the capability.
	if _, ok := dst.(provider.ConditionalPutter); !ok {
		return &MissingConditionalCapabilityError{
			Mode:              CollisionOverwriteIfSourceNewer,
			MissingCapability: "ConditionalPutter.IfMatchETag",
			reason:            "declares If-Match support but does not implement ConditionalPutter",
		}
	}
	if _, isMultipart := dst.(provider.MultipartUploader); isMultipart {
		if !caps.ConditionalMultipartCompletion {
			return &MissingConditionalCapabilityError{
				Mode:              CollisionOverwriteIfSourceNewer,
				MissingCapability: "ConditionalMultipartCompleter.IfMatchETag",
				reason:            "supports multipart uploads but does not declare conditional multipart completion (If-Match) for large objects",
			}
		}
		// The declared conditional-multipart predicate must be exercisable too.
		if _, ok := dst.(provider.ConditionalMultipartCompleter); !ok {
			return &MissingConditionalCapabilityError{
				Mode:              CollisionOverwriteIfSourceNewer,
				MissingCapability: "ConditionalMultipartCompleter.IfMatchETag",
				reason:            "declares conditional multipart completion but does not implement ConditionalMultipartCompleter",
			}
		}
	}
	return nil
}

// validateCollisionCapability enforces the destination write-precondition a
// collision mode requires, in the library (the ADR-0006 authority) rather than
// only in the command adapter. overwrite-if-source-newer resolves conflicts with
// an If-Match conditional PUT, so a destination that cannot prove it honors
// If-Match (and conditional multipart completion for large objects) must be
// refused up front via RequireSourceNewerCapability — otherwise a direct embedder
// mutates fresh keys unconditionally and fails only when a later conflict happens
// to need the predicate. This mirrors the command's ensureCollisionCapability so
// both surfaces refuse identically from one authority.
func (r *Runner) validateCollisionCapability() error {
	if r.cfg.Collision.Mode != CollisionOverwriteIfSourceNewer {
		return nil
	}
	if err := RequireSourceNewerCapability(r.cfg.Destination.Provider); err != nil {
		return fmt.Errorf("reflow: %w", err)
	}
	return nil
}

// InvalidInputsError reports that a run completed and emitted its terminal summary
// but encountered one or more invalid input records (surfaced as INVALID_INPUT
// events). The Summary is still returned with it. It mirrors the command path,
// which exits non-zero when invalid inputs occur, so a library caller does not
// observe success for a stream the CLI reports as failed.
type InvalidInputsError struct{ Count int64 }

func (e *InvalidInputsError) Error() string {
	return fmt.Sprintf("reflow: completed with %d invalid input(s)", e.Count)
}

// ObjectErrorsError reports that a run completed and emitted its terminal summary
// but encountered one or more object-level errors. The Summary is still returned
// with it. It mirrors the command path, which exits non-zero when per-object
// errors occur, so a library caller does not observe success for a run the CLI
// reports as failed.
type ObjectErrorsError struct{ Count int64 }

func (e *ObjectErrorsError) Error() string {
	return fmt.Sprintf("reflow: completed with %d object error(s)", e.Count)
}

// SourceEnumerationError reports that listing a source selector failed partway
// through: the engine stopped requesting pages, the work it had already admitted
// drained to its own terminal records and checkpoint dispositions, and the run
// then failed WITHOUT emitting a terminal summary.
//
// The withheld summary is the point. A summary accounts for a whole selector,
// and a run that stopped enumerating mid-selector has no such accounting to
// offer; emitting one invites a consumer to read a partial count as a complete
// one. This is a deliberate divergence from the CLI pool, which writes its
// summary after the same drain.
//
// It is a run-level failure, not an object terminal: no per-object error event
// is synthesized for the objects that were never listed. Selector names what was
// being enumerated (sanitized), and Unwrap exposes the provider's own error, so
// a caller classifies the cause with errors.Is/errors.As rather than by matching
// message text.
type SourceEnumerationError struct {
	Selector string
	Err      error
}

func (e *SourceEnumerationError) Error() string {
	return fmt.Sprintf("reflow: source enumeration failed for %s: %v", e.Selector, e.Err)
}

func (e *SourceEnumerationError) Unwrap() error { return e.Err }

// plannedRecord is a reader-stage-planned input ready for worker execution. The
// source provider handle is resolved in the serial reader stage (SourceResolver
// implementations are never invoked concurrently) and carried to the worker.
type plannedRecord struct {
	in      reflowInput
	destRel string
	destKey string
	destURI string
	src     provider.Provider
}

// planInputLine parses, validates, and plans one input line in the reader
// stage. ok is false when the line was consumed as an INVALID_INPUT event or a
// control record; a non-nil error is an infrastructure (sink) failure that
// aborts the run.
func (r *Runner) planInputLine(ctx context.Context, layout DestLayout, rewrite *transfer.ReflowRewrite, stats *runStats, sourceIdentity *string, advisoryWarnings *AdvisoryWarningTracker, line string) (plannedRecord, bool, error) {
	in, err := parseReflowInputLine(line)
	if errors.Is(err, errProbeSummaryControl) {
		return plannedRecord{}, false, nil
	}
	var skippedAdvisory *advisoryRecordSkippedError
	if errors.As(err, &skippedAdvisory) {
		if advisoryWarnings != nil {
			if warning, ok := advisoryWarnings.Observe(skippedAdvisory.RecordType); ok {
				if emitErr := r.emitWarning(ctx, warning); emitErr != nil {
					return plannedRecord{}, false, emitErr
				}
			}
		}
		return plannedRecord{}, false, nil
	}
	if err != nil {
		stats.recordInvalidInput()
		return plannedRecord{}, false, r.emitError(ctx, ErrorEvent{Code: ErrCodeInvalidInput, Message: FormatErrorMessage("invalid reflow input", err), Details: map[string]any{"error": err.Error()}})
	}
	if err := validateSourceIdentity(sourceIdentity, in); err != nil {
		stats.recordInvalidInput()
		return plannedRecord{}, false, r.emitError(ctx, ErrorEvent{Code: ErrCodeInvalidInput, Key: in.SourceKey, Message: FormatErrorMessage("invalid input", err), Details: map[string]any{"error": err.Error(), "source_uri": in.SourceURI}})
	}
	destRel, err := planDestRel(in, rewrite)
	if err != nil {
		stats.recordInvalidInput()
		return plannedRecord{}, false, r.emitError(ctx, ErrorEvent{Code: ErrCodeInvalidInput, Key: in.SourceKey, Message: FormatErrorMessage("destination mapping unavailable", err), Details: map[string]any{"error": err.Error(), "source_uri": in.SourceURI}})
	}
	destKey := layout.DestKey(destRel)
	return plannedRecord{in: in, destRel: destRel, destKey: destKey, destURI: layout.DestURI(destKey)}, true, nil
}

func validateSourceIdentity(current *string, in reflowInput) error {
	if current == nil {
		return nil
	}
	identity := in.sourceIdentity()
	if identity == "" {
		return nil
	}
	if *current == "" {
		*current = identity
		return nil
	}
	if *current != identity {
		return fmt.Errorf("multiple source roots are not supported: got %q expected %q", identity, *current)
	}
	return nil
}

func (r *Runner) copyAndEmit(ctx context.Context, sourceProvider provider.Provider, layout DestLayout, stats *runStats, stages *StageStats, capability IfAbsentCapability, limiter *ConcurrencyLimiter, arbiter *destKeyArbiter, in reflowInput, destRel, destKey, destURI string) error {
	sourceURI := sanitizeSourceURI(in.SourceURI)

	if in.AdmissionError != nil {
		return r.recordObjectError(ctx, stats, in, destURI, destKey, "source replay refused", in.AdmissionError, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
	}

	if r.cfg.Checkpoint != nil {
		if in.UnitKey != "" {
			laneStore := r.cfg.Checkpoint.(LaneCheckpointStore)
			done, status, err := laneStore.UnitDone(ctx, in.UnitKey)
			if err != nil {
				return r.recordObjectError(ctx, stats, in, destURI, destKey, "checkpoint read failed", err, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
			}
			if done {
				if err := laneStore.AcknowledgeTerminals(ctx, []producer.TerminalAck{{UnitKey: in.UnitKey, Status: status}}); err != nil {
					return r.recordObjectError(ctx, stats, in, destURI, destKey, "checkpoint reconciliation failed", err, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
				}
				rec := in.record(destURI, destKey, "skipped")
				rec.Reason = "resume." + status
				stats.record(rec)
				return r.emitRecord(ctx, rec)
			}
			if laneStore.ResumeEnabled() {
				if err := in.SourceRevision.Validate(); err != nil {
					return r.recordObjectError(ctx, stats, in, destURI, destKey, "source replay refused", provider.ErrReplayUnverifiable, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
				}
				if _, ok := sourceProvider.(provider.RevisionGetter); !ok {
					return r.recordObjectError(ctx, stats, in, destURI, destKey, "source replay refused", provider.ErrReplayUnverifiable, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
				}
			}
		} else {
			done, status, err := r.cfg.Checkpoint.ItemDone(ctx, sourceURI, destURI)
			if err != nil {
				return r.recordObjectError(ctx, stats, in, destURI, destKey, "checkpoint read failed", err, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
			}
			if done {
				rec := in.record(destURI, destKey, "skipped")
				rec.Reason = "resume." + status
				stats.record(rec)
				// The item's terminal state is already durable from the prior run;
				// failing to refresh it as a resume-skip warns rather than failing
				// an object whose destination state is settled.
				if err := r.checkpointItem(ctx, in, destURI, destKey, "skipped", rec.Reason, 0, "", ""); err != nil {
					if werr := r.emitCheckpointWriteWarning(ctx, warningCodeCheckpointWrite, destKey, destURI, err); werr != nil {
						return werr
					}
				}
				return r.emitRecord(ctx, rec)
			}
		}
	}

	inProgress := in.record(destURI, destKey, "in_progress")
	stats.record(inProgress)
	if err := r.emitRecord(ctx, inProgress); err != nil {
		return err
	}

	bindingRequired := r.cfg.RequireSourceMatch
	expectedETag := NormalizeETagForCompare(in.SourceETag)
	expectedVersionID := in.SourceVersionID
	hasExplicitVersionInput := in.SourceVersionIDPresent || expectedVersionID != ""
	hasVersionPin := hasExplicitVersionInput || in.SourceRevision.Kind == provider.RevisionNative
	bindingApplied := bindingRequired || hasVersionPin
	if hasExplicitVersionInput {
		if strings.TrimSpace(expectedVersionID) == "" || expectedVersionID == "null" || !ProviderSupportsNativeVersion(in.SourceProvider) {
			return r.recordObjectErrorWithMatch(ctx, stats, in, destURI, destKey, "source provider does not support native source_version_id", provider.ErrReplayUnverifiable, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil, nil)
		}
		in.SourceRevision = provider.SourceRevision{Kind: provider.RevisionNative, Value: expectedVersionID}
	} else if bindingRequired {
		if expectedETag == "" && in.SourceRevision.Validate() != nil {
			return r.recordObjectErrorWithMatch(ctx, stats, in, destURI, destKey, "source revision token missing", ErrSourceTokenMissing, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil, nil)
		}
		if in.SourceRevision.Validate() != nil {
			in.SourceRevision = provider.SourceRevision{Kind: provider.RevisionETag, Value: expectedETag}
		}
	}

	listedETag := in.SourceETag
	listedETagDigest := in.SourceETagDigest
	listedETagDisqualified := in.SourceETagDisqualified
	listedSize := in.SourceSize
	listedSizeKnown := in.SourceSizeKnown
	var sourceChangedObserved bool

	sourceETag := in.SourceETag
	sourceETagDigest := in.SourceETagDigest
	sourceETagDisqualified := in.SourceETagDisqualified
	sourceSize := in.SourceSize
	sourceSizeKnown := in.SourceSizeKnown
	sourceLastMod := in.SourceLastMod
	var sourceMeta *provider.ObjectMeta
	// overwrite-if-source-newer needs a source LastModified to compare against the
	// destination; head the source to recover it when the input record omitted it,
	// mirroring the CLI pool's needsSourceHeadForCollision.
	needsSourceHeadForCollision := r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer && sourceLastMod.IsZero()
	// A head required by metadata policy or source-newer collision handling is
	// mandatory; one probed only to recover an absent etag/size is optional and
	// tolerates failure (the copy proceeds with the input's values, an unknown
	// size reserving the conservative memory cap). Mirrors the CLI pool.
	// When source_version_id pins a historical version, never issue an unversioned
	// HEAD of the current object: skip optional HEADs and resolve mandatory
	// metadata/timestamps strictly from the pinned version via RevisionHeader.
	mandatorySourceHead := r.cfg.Metadata.NeedsSourceHead() || needsSourceHeadForCollision
	// Under --dest-precheck head, a declared/listed zero-byte object that is
	// actually eligible for destination HEAD precheck defers its optional
	// zero-size source HEAD until precheck falls through, keeping confirmed 0==0
	// precheck skips free of source requests while preserving live-metadata
	// recovery if precheck does not match.
	zeroSizePrecheckEligible, _ := QualifyPrecheckCandidate(SourceMetadataEvidence{
		Provider:            in.SourceProvider,
		Bucket:              in.SourceBucket,
		ETag:                listedETag,
		ProvenETagDigest:    listedETagDigest,
		ETagDisqualified:    listedETagDisqualified,
		Size:                listedSize,
		SizeKnown:           listedSizeKnown,
		HasNativeVersionPin: hasVersionPin,
	}, layout.ProviderID, layout.Bucket, r.cfg.S3ETagSemantics)
	skipOptionalZeroSizeHead := r.destPrecheckHeadEnabled() &&
		r.cfg.Collision.Mode != CollisionOverwrite &&
		!mandatorySourceHead &&
		listedSizeKnown &&
		listedSize == 0 &&
		zeroSizePrecheckEligible
	if hasVersionPin {
		if mandatorySourceHead {
			meta, err := limitedHeadRevision(ctx, limiter, stages, sourceProvider, in.SourceKey, in.SourceRevision)
			switch {
			case err == nil:
				sourceMeta = meta
				if meta.ETagDigestDisqualified {
					listedETagDisqualified = true
					listedETagDigest = ""
					sourceETagDisqualified = true
					sourceETagDigest = ""
				} else if meta.ETagContentDigest == "" {
					listedETagDigest = ""
					sourceETagDigest = ""
				}
				if expectedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(expectedETag) {
					match := &SourceMatchInfo{
						ExpectedETag:      SafeReceiptHandle(expectedETag),
						ExpectedVersionID: SafeSourceVersionID(expectedVersionID),
						ObservedETag:      SafeReceiptHandle(meta.ETag),
						ObservedVersionID: SafeSourceVersionID(meta.Version),
					}
					return r.recordObjectErrorWithMatch(ctx, stats, in.withSourceMeta(expectedETag, sourceSize), destURI, destKey, "source changed before copy", provider.ErrSourceChanged, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil, match)
				}
				if (listedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(listedETag)) || (listedSizeKnown && (!meta.SizeKnown || meta.Size != listedSize)) {
					sourceChangedObserved = true
				}
				if !meta.ETagDigestDisqualified && !sourceChangedObserved && sourceETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) == NormalizeETagForCompare(sourceETag) && meta.ETagContentDigest != "" {
					sourceETagDigest = meta.ETagContentDigest
				}
				if meta.SizeKnown {
					sourceSize = meta.Size
					sourceSizeKnown = true
				}
				if !meta.LastModified.IsZero() {
					sourceLastMod = meta.LastModified
				}
			case ctx.Err() != nil:
				return nil
			case isFatalWorkerError(err):
				return err
			default:
				var sourceMatch *SourceMatchInfo
				if provider.IsSourceChanged(err) {
					sourceMatch = &SourceMatchInfo{
						ExpectedETag:      SafeReceiptHandle(expectedETag),
						ExpectedVersionID: SafeSourceVersionID(expectedVersionID),
					}
					if obsETag, obsVer, ok := observedSourceRevisionFromError(err); ok {
						sourceMatch.ObservedETag = SafeReceiptHandle(obsETag)
						sourceMatch.ObservedVersionID = SafeSourceVersionID(obsVer)
					}
				}
				return r.recordObjectErrorWithMatch(ctx, stats, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, "source metadata read failed", err, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil, sourceMatch)
			}
		}
	} else if mandatorySourceHead || (!skipOptionalZeroSizeHead && (sourceETag == "" || sourceSize == 0)) {
		meta, err := limitedHead(ctx, limiter, stages, sourceProvider, in.SourceKey)
		switch {
		case err == nil:
			sourceMeta = meta
			if meta.ETagDigestDisqualified {
				listedETagDisqualified = true
				listedETagDigest = ""
			} else if meta.ETagContentDigest == "" {
				listedETagDigest = ""
			}
			if bindingRequired && expectedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(expectedETag) {
				match := &SourceMatchInfo{
					ExpectedETag:      SafeReceiptHandle(expectedETag),
					ObservedETag:      SafeReceiptHandle(meta.ETag),
					ObservedVersionID: SafeSourceVersionID(meta.Version),
				}
				return r.recordObjectErrorWithMatch(ctx, stats, in.withSourceMeta(expectedETag, sourceSize), destURI, destKey, "source changed before copy", provider.ErrSourceChanged, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil, match)
			}
			if (listedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(listedETag)) || (listedSizeKnown && (!meta.SizeKnown || meta.Size != listedSize)) {
				sourceChangedObserved = true
			}
			if mandatorySourceHead && !meta.ETagDigestDisqualified && !sourceChangedObserved && listedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) == NormalizeETagForCompare(listedETag) && meta.ETagContentDigest != "" {
				listedETagDigest = meta.ETagContentDigest
			}
			if !bindingApplied {
				sourceETag = meta.ETag
				sourceETagDigest = meta.ETagContentDigest
				sourceETagDisqualified = meta.ETagDigestDisqualified
			} else if meta.ETagDigestDisqualified {
				sourceETagDigest = ""
				sourceETagDisqualified = true
			} else if sourceETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) == NormalizeETagForCompare(sourceETag) {
				sourceETagDigest = meta.ETagContentDigest
			} else {
				sourceETagDigest = ""
			}
			if meta.SizeKnown {
				sourceSize = meta.Size
				sourceSizeKnown = true
			}
			if !meta.LastModified.IsZero() {
				sourceLastMod = meta.LastModified
			}
		case ctx.Err() != nil:
			return nil
		case isFatalWorkerError(err):
			return err
		case mandatorySourceHead:
			return r.recordObjectError(ctx, stats, in, destURI, destKey, "source metadata read failed", err, map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
		}
	}
	in.SourceLastMod = sourceLastMod
	if r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer && sourceLastMod.IsZero() {
		// The comparison is undecidable without a source timestamp; refuse rather
		// than overwrite blindly. Unlike the CLI pool (which emits only an error
		// event), the engine emits one terminal record per accepted input.
		return r.recordObjectError(ctx, stats, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, "source metadata unavailable",
			&collisionResolveError{code: ErrCodeInvalidInput, reason: "collision.missing_source_last_modified", msg: fmt.Sprintf("source LastModified is required for --on-collision=%s", CollisionOverwriteIfSourceNewer)},
			map[string]any{"source_uri": sourceURI, "dest_uri": destURI}, nil)
	}

	putOptions, err := r.cfg.Metadata.PutOptions(sourceMeta)
	if err == nil && layout.ProviderID == string(provider.ProviderS3) {
		err = ValidateMetadataBudget(putOptions.UserMetadata)
	}
	if err != nil {
		details := map[string]any{"source_uri": sourceURI, "dest_uri": destURI}
		var budgetErr *MetadataBudgetError
		if errors.As(err, &budgetErr) {
			for k, v := range budgetErr.Details() {
				details[k] = v
			}
		}
		var derivErr *MetadataDerivationError
		if errors.As(err, &derivErr) {
			for k, v := range derivErr.Details() {
				details[k] = v
			}
		}
		return r.recordObjectError(ctx, stats, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, "destination metadata options failed", err, details, nil)
	}

	copyInput := in.withSourceMeta(sourceETag, sourceSize)
	copyInput.SourceETagDigest = sourceETagDigest
	copyInput.SourceETagDisqualified = sourceETagDisqualified
	copyInput.SourceLastMod = sourceLastMod
	copyInput.SourceSizeKnown = sourceSizeKnown
	copyInput.ListedETag = listedETag
	copyInput.ListedETagDigest = listedETagDigest
	copyInput.ListedETagDisqualified = listedETagDisqualified
	copyInput.ListedSize = listedSize
	copyInput.ListedSizeKnown = listedSizeKnown
	copyInput.SourceChangedObserved = sourceChangedObserved
	copyInput.HasNativeVersionPin = hasVersionPin

	// Per-key linearization for the enabled-provenance path: hold the
	// destination-key gate across the land, the sidecar write, and the strict
	// terminal so the final object and the durable sidecar describe the same
	// winning operation under same-key fan-in. The gate is acquired only now
	// (after the pre-copy source/metadata reads, which need no serialization) and
	// released after the terminal record. The no-provenance path passes a nil gate
	// and keeps copyWithCollision's own gate lifecycle (and read-only-resolution
	// early release) unchanged — no concurrency regression.
	var heldGate *destKeyGate
	if r.cfg.Provenance.Enabled() {
		var releaseHeld func()
		heldGate, releaseHeld = arbiter.acquire(destKey)
		defer releaseHeld()
	}

	recoverZeroSizeSourceOnFallthrough := func() (reflowInput, error) {
		if !skipOptionalZeroSizeHead {
			return copyInput, nil
		}
		skipOptionalZeroSizeHead = false
		meta, headErr := limitedHead(ctx, limiter, stages, sourceProvider, in.SourceKey)
		switch {
		case headErr == nil && meta != nil:
			if bindingRequired && expectedETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(expectedETag) {
				return copyInput, provider.ErrSourceChanged
			}
			if !bindingApplied {
				sourceETag = meta.ETag
				sourceETagDigest = meta.ETagContentDigest
				sourceETagDisqualified = meta.ETagDigestDisqualified
			} else if meta.ETagDigestDisqualified {
				sourceETagDigest = ""
				sourceETagDisqualified = true
			} else if sourceETag != "" && meta.ETag != "" && NormalizeETagForCompare(meta.ETag) == NormalizeETagForCompare(sourceETag) {
				sourceETagDigest = meta.ETagContentDigest
			} else {
				sourceETagDigest = ""
			}
			if meta.SizeKnown {
				sourceSize = meta.Size
				sourceSizeKnown = true
			}
			if !meta.LastModified.IsZero() {
				sourceLastMod = meta.LastModified
				in.SourceLastMod = sourceLastMod
			}
			copyInput = copyInput.withSourceMeta(sourceETag, sourceSize)
			copyInput.SourceETagDigest = sourceETagDigest
			copyInput.SourceETagDisqualified = sourceETagDisqualified
			copyInput.SourceLastMod = sourceLastMod
			copyInput.SourceSizeKnown = sourceSizeKnown
		case ctx.Err() != nil:
			return copyInput, ctx.Err()
		case isFatalWorkerError(headErr):
			return copyInput, headErr
		}
		return copyInput, nil
	}

	var receipt transfer.CopyReceipt
	bytes, putResult, collision, status, reason, err := r.copyWithCollision(ctx, sourceProvider, layout, stats, stages, capability, limiter, arbiter, copyInput, destKey, putOptions, heldGate, &receipt, recoverZeroSizeSourceOnFallthrough)
	if err != nil {
		// A run-fatal failure during the copy (for example credentials that can
		// no longer be refreshed) aborts the run, as it does on the metadata
		// read above and on the CLI pool path, instead of being recorded against
		// every remaining object.
		switch {
		case ctx.Err() != nil:
			return nil
		case isFatalWorkerError(err):
			return err
		}
		details := map[string]any{"source_uri": sourceURI, "dest_uri": destURI}
		msg := "copy failed"
		if collision != nil {
			msg = "collision"
		}
		var sourceMatch *SourceMatchInfo
		if bindingApplied && provider.IsSourceChanged(err) {
			sourceMatch = &SourceMatchInfo{
				ExpectedETag:      SafeReceiptHandle(expectedETag),
				ExpectedVersionID: SafeSourceVersionID(expectedVersionID),
			}
			if obsETag, obsVer, ok := observedSourceRevisionFromError(err); ok {
				sourceMatch.ObservedETag = SafeReceiptHandle(obsETag)
				sourceMatch.ObservedVersionID = SafeSourceVersionID(obsVer)
			} else if !hasVersionPin {
				if headMeta, headErr := limitedHead(ctx, limiter, stages, sourceProvider, in.SourceKey); headErr == nil && headMeta != nil {
					sourceMatch.ObservedETag = SafeReceiptHandle(headMeta.ETag)
					sourceMatch.ObservedVersionID = SafeSourceVersionID(headMeta.Version)
				}
			}
		}
		return r.recordObjectErrorWithMatch(ctx, stats, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, msg, err, details, collision, sourceMatch)
	}

	// Provenance sidecar for an eligible terminal, written inside the held gate
	// and before the strict terminal, so a fail-policy write failure yields
	// failed/provenance.write_failed and never a success ack. An
	// undeliverable warn/error event aborts the run rather than silently
	// completing.
	var provenanceRef *ProvenanceRef
	if r.cfg.Provenance.Enabled() {
		ref, sidecarFailReason, emitErr := r.writeItemProvenanceSidecar(ctx, copyInput, layout, limiter, destRel, destKey, destURI, status, reason, collision, putResult, bytes)
		if emitErr != nil {
			return emitErr
		}
		provenanceRef = ref
		if sidecarFailReason != "" {
			return r.finalizeProvenanceFailed(ctx, stats, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, bytes, collision, provenanceRef, sidecarFailReason)
		}
	}

	if r.cfg.Checkpoint != nil {
		// The durable destination-observed mark is written inside the arbiter
		// gate (copyWithCollision); writing it again here would double a
		// serialized state-store operation per successful object.
		//
		// NoteDestKeySource is auxiliary audit state: failure warns (typed) and
		// continues. The terminal UpsertItem is the resume authority: failure is
		// strict — the object is reported failed, never acknowledged with its
		// success status on a store that could not record it.
		if err := r.cfg.Checkpoint.NoteDestKeySource(ctx, destKey, sourceURI, SafeReceiptHandle(sourceETag), sourceSize); err != nil {
			if werr := r.emitCheckpointWriteWarning(ctx, warningCodeArbitrationStateWrite, destKey, destURI, err); werr != nil {
				return werr
			}
		}
		if err := r.checkpointItem(ctx, in.withSourceMeta(sourceETag, sourceSize), destURI, destKey, status, reason, bytes, "", ""); err != nil {
			stats.recordError()
			if e := r.emitError(ctx, ErrorEvent{Code: reflowErrCode(err), Key: in.SourceKey, Message: FormatErrorMessage("checkpoint write failed", err), Details: map[string]any{"source_uri": sourceURI, "dest_uri": destURI, "mode": "transfer_reflow", "reason": "checkpoint.write_failed"}, Collision: collision}); e != nil {
				return e
			}
			rec := in.withSourceMeta(sourceETag, sourceSize).record(destURI, destKey, "failed")
			rec.Reason = "checkpoint.write_failed"
			rec.Bytes = bytes
			rec.Provenance = provenanceRef
			rec = recordWithCollision(rec, collision)
			stats.record(rec)
			return r.emitRecord(ctx, rec)
		}
	}
	_ = putResult
	rec := copyInput.record(destURI, destKey, status)
	rec = RecordWithReceipt(rec, receipt, layout.ProviderID)
	if bindingApplied {
		rec = RecordWithSourceBinding(rec, receipt, expectedETag, expectedVersionID)
	}
	rec.Reason = reason
	rec.Bytes = bytes
	rec.Provenance = provenanceRef
	rec = recordWithCollision(rec, collision)
	if rec.Status == "skipped" && collision != nil && collision.DecisionPath == DecisionHeadPrecheck {
		stats.recordPrecheckSkip(listedSize)
	}
	stats.record(rec)
	return r.emitRecord(ctx, rec)
}

// copyWithCollision resolves the destination collision and lands the object. When
// heldGate is non-nil the caller already holds the per-destination-key gate and
// owns its release (the enabled-provenance linearization, which spans the land →
// sidecar → terminal), so this function reuses it and never acquires or releases:
// all inline releases become no-ops and every mode runs the whole resolution under
// the held gate. When heldGate is nil it manages its own gate exactly as before,
// with the read-only-resolution early release preserved for the no-provenance path.
//
// INVARIANT: destKeyGate.mu is a non-reentrant mutex. When heldGate is non-nil the
// caller already holds it for destKey, so nothing on this call path (including
// copyUnconditionalOverwrite) may call arbiter.acquire(destKey) again — that would
// self-deadlock. Any future collision path that needs the gate must reuse heldGate,
// never re-acquire.
func (r *Runner) copyWithCollision(ctx context.Context, src provider.Provider, layout DestLayout, stats *runStats, stages *StageStats, capability IfAbsentCapability, limiter *ConcurrencyLimiter, arbiter *destKeyArbiter, in reflowInput, destKey string, opts provider.PutOptions, heldGate *destKeyGate, receipt *transfer.CopyReceipt, onPrecheckFallthrough func() (reflowInput, error)) (int64, provider.PutResult, *CollisionInfo, string, string, error) {
	dst := r.cfg.Destination.Provider
	if r.cfg.Collision.Mode == CollisionOverwrite {
		return r.copyUnconditionalOverwrite(ctx, src, layout, limiter, stages, in, destKey, opts, receipt)
	}

	// Per-dest-key gate: concurrent workers targeting the same destination key
	// serialize through the observed-check/copy critical section so a conditional
	// PUT never races another in-process worker for the same key. For read-only
	// resolution modes (skip/fail) the head + duplicate compare runs after an
	// early release. overwrite-if-source-newer, however, WRITES inside
	// handleExistingDestination (an If-Match conditional overwrite), so its
	// critical section must span head + decision + conditional PUT: hold the gate
	// for the whole resolution so a less-new same-run contender cannot win the
	// If-Match first and durably strand the newer source as concurrent_mutation.
	var gate *destKeyGate
	var release func()
	if heldGate != nil {
		// The caller holds the gate for the whole land → sidecar → terminal
		// section and releases it; our inline releases become no-ops.
		gate = heldGate
		release = func() {}
	} else {
		gate, release = arbiter.acquire(destKey)
	}
	if r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer {
		// Defer captures the real release (fired once at return); neutralizing the
		// variable turns the paths' inline release() calls into no-ops so the gate
		// stays held across the entire source-newer resolution. An external
		// mutation between head and PUT still yields a concurrent_mutation skip.
		defer release()
		release = func() {}
	}
	known := gate.observed
	if !known && r.cfg.Checkpoint != nil {
		observed, err := r.cfg.Checkpoint.DestKeyObserved(ctx, destKey)
		if err != nil {
			release()
			return 0, provider.PutResult{}, nil, "", "", err
		}
		if observed {
			gate.observed = true
			known = true
		}
	}
	if known {
		release()
		if onPrecheckFallthrough != nil {
			var recovErr error
			in, recovErr = onPrecheckFallthrough()
			if recovErr != nil {
				return 0, provider.PutResult{}, nil, "", "", recovErr
			}
		}
		dstMeta, headErr := limitedHead(ctx, limiter, stages, dst, destKey)
		if headErr != nil {
			return 0, provider.PutResult{}, nil, "", "", headErr
		}
		return r.handleExistingDestination(ctx, src, layout, limiter, stages, in, destKey, dstMeta, decisionIfAbsentHead, opts, receipt)
	}

	// markObserved records the key as observed on the in-process gate AND in the
	// durable checkpoint store while the gate is still held. The gate entry is
	// deleted once idle, so only the durable mark prevents a later same-key
	// worker from re-attempting a conditional PUT (mirroring the CLI pool, whose
	// durable per-run destination observations live in the checkpoint DB).
	//
	// The mark is auxiliary arbitration state, not the terminal resume
	// authority: on store failure it warns (typed, same code as the CLI pool)
	// and continues. Correctness holds — the in-process gate memo still covers
	// concurrent same-key workers, and a later worker at worst re-drives a
	// conditional PUT the provider (or head fallback) refuses. A returned error
	// is an event-sink infrastructure failure only.
	markObserved := func() error {
		gate.observed = true
		if r.cfg.Checkpoint == nil {
			return nil
		}
		if err := r.cfg.Checkpoint.MarkDestKeyObserved(ctx, destKey); err != nil {
			return r.emitCheckpointWriteWarning(ctx, warningCodeArbitrationStateWrite, destKey, "", err)
		}
		return nil
	}

	if r.destPrecheckHeadEnabled() {
		listedEvidence := in.listedPrecheckEvidence()
		eligible, unqual := QualifyPrecheckCandidate(listedEvidence, layout.ProviderID, layout.Bucket, r.cfg.S3ETagSemantics)
		if unqual && stats.claimUnqualifiedPrecheckWarning() {
			if werr := r.emitWarning(ctx, UnqualifiedPrecheckETagWarning()); werr != nil {
				release()
				return 0, provider.PutResult{}, nil, "", "", werr
			}
		}
		if eligible {
			stats.recordPrecheck()
			dstMeta, headErr := limitedHead(ctx, limiter, stages, dst, destKey)
			switch {
			case headErr == nil:
				matched, etagBasis, unqualDest := MatchPrecheckDestination(listedEvidence, layout.ProviderID, layout.Bucket, r.cfg.S3ETagSemantics, dstMeta)
				if unqualDest && stats.claimUnqualifiedPrecheckWarning() {
					if werr := r.emitWarning(ctx, UnqualifiedPrecheckETagWarning()); werr != nil {
						release()
						return 0, provider.PutResult{}, nil, "", "", werr
					}
				}
				if matched {
					markErr := markObserved()
					release()
					if markErr != nil {
						return 0, provider.PutResult{}, nil, "", "", markErr
					}
					collision := NewPrecheckCollisionInfo(collisionDuplicate, in.ListedETag, in.ListedSize, etagBasis, dstMeta)
					listedIn := in.withSourceMeta(in.ListedETag, in.ListedSize)
					if err := r.noteCollisionBestEffort(ctx, destKey, "duplicate", listedIn, dstMeta); err != nil {
						return 0, provider.PutResult{}, nil, "", "", err
					}
					if r.cfg.Collision.Mode == CollisionSkipIfDuplicate || r.cfg.Collision.Mode == CollisionQuarantine || r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer {
						return 0, provider.PutResult{}, collision, "skipped", "collision.duplicate", nil
					}
					return 0, provider.PutResult{}, collision, "", "", fmt.Errorf("destination key exists with identical content: %s", destKey)
				}
			case provider.IsNotFound(headErr):
				// Destination absent: fall through to conditional PUT under held gate.
			default:
				release()
				return 0, provider.PutResult{}, nil, "", "", headErr
			}
		}
	}

	if onPrecheckFallthrough != nil {
		var recovErr error
		in, recovErr = onPrecheckFallthrough()
		if recovErr != nil {
			release()
			return 0, provider.PutResult{}, nil, "", "", recovErr
		}
	}

	if capability.FallbackActive {
		if r.cfg.RequireCreateOnly {
			release()
			return 0, provider.PutResult{}, nil, "", "", &CreateOnlyUnverifiedError{
				Root:     "destination",
				Provider: layout.ProviderID,
				Code:     ErrCodeCreateOnlyUnverified,
				Reason:   "create_only_unverified",
			}
		}
		stats.recordFallbackObject()
		dstMeta, headErr := limitedHead(ctx, limiter, stages, dst, destKey)
		switch {
		case headErr == nil:
			markErr := markObserved()
			release()
			if markErr != nil {
				return 0, provider.PutResult{}, nil, "", "", markErr
			}
			return r.handleExistingDestination(ctx, src, layout, limiter, stages, in, destKey, dstMeta, decisionHeadFallback, opts, receipt)
		case provider.IsNotFound(headErr):
			bytes, err := limitedCopy(ctx, limiter, stages, src, dst, in.SourceKey, destKey, in.SourceSize, opts, in.SourceRevision, dualExpectedSourceETag(in), r.cfg.RequireSourceMatch, receipt)
			if err == nil {
				err = markObserved()
			}
			release()
			return bytes, provider.PutResult{}, nil, "complete", "", err
		default:
			release()
			return 0, provider.PutResult{}, nil, "", "", headErr
		}
	}

	bytes, result, err := limitedCopyConditional(ctx, limiter, stages, src, dst, in.SourceKey, destKey, in.SourceSize, provider.PutPrecondition{IfAbsent: true}, opts, in.SourceRevision, dualExpectedSourceETag(in), r.cfg.RequireSourceMatch, receipt)
	if err == nil {
		markErr := markObserved()
		release()
		if markErr != nil {
			return 0, provider.PutResult{}, nil, "", "", markErr
		}
		return bytes, result, nil, "complete", "", nil
	}
	if !isConditionalExists(err) {
		release()
		return 0, provider.PutResult{}, nil, "", "", err
	}
	markErr := markObserved()
	release()
	if markErr != nil {
		return 0, provider.PutResult{}, nil, "", "", markErr
	}
	dstMeta, headErr := limitedHead(ctx, limiter, stages, dst, destKey)
	if headErr != nil {
		return 0, provider.PutResult{}, nil, "", "", headErr
	}
	return r.handleExistingDestination(ctx, src, layout, limiter, stages, in, destKey, dstMeta, decisionIfAbsentHead, opts, receipt)
}

// copyUnconditionalOverwrite lands the source over the destination without a
// precondition. Mirroring the CLI pool, it first heads the destination so an
// existing object is reported as a collision (duplicate or conflict) on the
// "unconditional_overwrite" decision path, then copies last-write-wins. A dest
// head returning NotFound simply lands with no collision; any other head error
// is fatal. No per-key arbiter is needed — overwrite is inherently last-writer.
func (r *Runner) copyUnconditionalOverwrite(ctx context.Context, src provider.Provider, layout DestLayout, limiter *ConcurrencyLimiter, stages *StageStats, in reflowInput, destKey string, opts provider.PutOptions, receipt *transfer.CopyReceipt) (int64, provider.PutResult, *CollisionInfo, string, string, error) {
	dst := r.cfg.Destination.Provider
	var collision *CollisionInfo
	dstMeta, headErr := limitedHead(ctx, limiter, stages, dst, destKey)
	switch {
	case headErr == nil:
		kind := collisionConflict
		if IsOverwriteInformationalDuplicate(in.currentSourceEvidence(), layout.ProviderID, layout.Bucket, dstMeta) {
			kind = collisionDuplicate
		}
		collision = newCollisionInfo(kind, dstMeta, decisionOverwrite)
		if err := r.noteCollisionBestEffort(ctx, destKey, "overwrite", in, dstMeta); err != nil {
			return 0, provider.PutResult{}, nil, "", "", err
		}
	case provider.IsNotFound(headErr):
		// Destination absent: land it, no collision.
	default:
		return 0, provider.PutResult{}, nil, "", "", headErr
	}
	bytes, err := limitedCopy(ctx, limiter, stages, src, dst, in.SourceKey, destKey, in.SourceSize, opts, in.SourceRevision, dualExpectedSourceETag(in), r.cfg.RequireSourceMatch, receipt)
	return bytes, provider.PutResult{}, collision, "complete", "", err
}

func (r *Runner) handleExistingDestination(ctx context.Context, src provider.Provider, layout DestLayout, limiter *ConcurrencyLimiter, stages *StageStats, in reflowInput, destKey string, dstMeta *provider.ObjectMeta, decisionPath string, opts provider.PutOptions, receipt *transfer.CopyReceipt) (int64, provider.PutResult, *CollisionInfo, string, string, error) {
	var compareRev *provider.SourceRevision
	if r.cfg.RequireSourceMatch || in.SourceRevision.Kind != "" || strings.TrimSpace(in.SourceRevision.Value) != "" {
		rev := in.SourceRevision
		compareRev = &rev
	}
	probeStart := time.Now()
	var etagBasis string
	duplicate, err := reflowprobe.Run(ctx, limiter, func(ctx context.Context) (bool, error) {
		dup, basis, cmpErr := isDuplicateCollisionForReflow(ctx, src, r.cfg.Destination.Provider, in.SourceKey, destKey, in.currentSourceEvidence(), layout.ProviderID, layout.Bucket, r.cfg.S3ETagSemantics, dstMeta, compareRev, dualExpectedSourceETag(in))
		if cmpErr == nil {
			etagBasis = basis
		}
		return dup, cmpErr
	})
	stages.recordCollisionProbe(time.Since(probeStart))
	if err != nil {
		return 0, provider.PutResult{}, nil, "", "", err
	}
	if duplicate {
		collision := newCollisionInfo(collisionDuplicate, dstMeta, decisionPath)
		collision.ETagBasis = etagBasis
		if err := r.noteCollisionBestEffort(ctx, destKey, "duplicate", in, dstMeta); err != nil {
			return 0, provider.PutResult{}, nil, "", "", err
		}
		if r.cfg.Collision.Mode == CollisionSkipIfDuplicate || r.cfg.Collision.Mode == CollisionQuarantine || r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer {
			return 0, provider.PutResult{}, collision, "skipped", "collision.duplicate", nil
		}
		return 0, provider.PutResult{}, collision, "", "", fmt.Errorf("destination key exists with identical content: %s", destKey)
	}

	// A genuine content conflict. overwrite-if-source-newer resolves it by
	// comparing timestamps and conditionally overwriting; every other conflict
	// terminal mode fails closed.
	if r.cfg.Collision.Mode == CollisionOverwriteIfSourceNewer {
		return r.resolveSourceNewerConflict(ctx, src, limiter, stages, in, destKey, dstMeta, decisionPath, opts, receipt)
	}

	collision := newCollisionInfo(collisionConflict, dstMeta, decisionPath)
	if err := r.noteCollisionBestEffort(ctx, destKey, "conflict", in, dstMeta); err != nil {
		return 0, provider.PutResult{}, nil, "", "", err
	}
	return 0, provider.PutResult{}, collision, "", "", fmt.Errorf("destination key exists with different content: %s", destKey)
}

// resolveSourceNewerConflict resolves an overwrite-if-source-newer content
// conflict against an existing destination, mirroring the CLI pool: the source
// wins (and is conditionally overwritten with If-Match on the observed dest
// ETag) only when it is strictly newer, or equally-timed but a different size;
// otherwise the destination is preserved. A dest mutated between the head and
// the conditional PUT yields a concurrent-mutation skip. All three terminals
// carry byte-identical source-newer collision metadata for dual-path parity.
func (r *Runner) resolveSourceNewerConflict(ctx context.Context, src provider.Provider, limiter *ConcurrencyLimiter, stages *StageStats, in reflowInput, destKey string, dstMeta *provider.ObjectMeta, decisionPath string, opts provider.PutOptions, receipt *transfer.CopyReceipt) (int64, provider.PutResult, *CollisionInfo, string, string, error) {
	sourceNewerDecisionPath := decisionHeadCompare
	if decisionPath == decisionHeadFallback {
		sourceNewerDecisionPath = decisionHeadFallback
	}
	if dstMeta.LastModified.IsZero() {
		// The destination key travels only in the record's structured key/dest_uri
		// fields, never interpolated into this free-text message/cause.
		return 0, provider.PutResult{}, nil, "", "", &collisionResolveError{
			code:   ErrCodeInvalidInput,
			reason: "collision.missing_dest_last_modified",
			msg:    fmt.Sprintf("destination LastModified is required for --on-collision=%s", CollisionOverwriteIfSourceNewer),
		}
	}

	decisionReason := reasonSrcOlder
	shouldOverwrite := false
	switch {
	case in.SourceLastMod.After(dstMeta.LastModified):
		decisionReason = reasonSrcNewer
		shouldOverwrite = true
	case in.SourceLastMod.Equal(dstMeta.LastModified):
		// Equal timestamps: only a KNOWN size difference breaks the tie. An unknown
		// source size (numeric-zero sentinel from an absent field plus a tolerated
		// optional HEAD) must never be read as "different" and authorize a
		// destructive overwrite — refuse fail-closed instead.
		if !in.SourceSizeKnown {
			return 0, provider.PutResult{}, nil, "", "", &collisionResolveError{
				code:   ErrCodeInvalidInput,
				reason: "collision.source_size_unavailable",
				msg:    fmt.Sprintf("source size is required to resolve an equal-timestamp conflict for --on-collision=%s", CollisionOverwriteIfSourceNewer),
			}
		}
		if !dstMeta.SizeKnown {
			return 0, provider.PutResult{}, nil, "", "", &collisionResolveError{
				code:   ErrCodeInvalidInput,
				reason: "collision.dest_size_unavailable",
				msg:    fmt.Sprintf("destination size is required to resolve an equal-timestamp conflict for --on-collision=%s", CollisionOverwriteIfSourceNewer),
			}
		}
		if in.SourceSize != dstMeta.Size {
			decisionReason = reasonEqualSizeDiffers
			shouldOverwrite = true
		}
	}

	if !shouldOverwrite {
		collision := newSourceNewerCollisionInfo(collisionSrcOlder, dstMeta, in.SourceLastMod, sourceNewerDecisionPath, decisionReason)
		if err := r.noteCollisionBestEffort(ctx, destKey, "conflict", in, dstMeta); err != nil {
			return 0, provider.PutResult{}, nil, "", "", err
		}
		return 0, provider.PutResult{}, collision, "skipped", "collision.skipped_src_older", nil
	}

	collision := newSourceNewerCollisionInfo(collisionOverwritten, dstMeta, in.SourceLastMod, sourceNewerDecisionPath, decisionReason)
	etag := dstMeta.ETag
	bytes, result, err := limitedCopyConditional(ctx, limiter, stages, src, r.cfg.Destination.Provider, in.SourceKey, destKey, in.SourceSize, provider.PutPrecondition{IfMatchETag: &etag}, opts, in.SourceRevision, dualExpectedSourceETag(in), r.cfg.RequireSourceMatch, receipt)
	if err != nil {
		if isConditionalExists(err) {
			concurrent := newSourceNewerCollisionInfo(collisionConcurrentMut, dstMeta, in.SourceLastMod, sourceNewerDecisionPath, reasonConcurrentMut)
			if nerr := r.noteCollisionBestEffort(ctx, destKey, "conflict", in, dstMeta); nerr != nil {
				return 0, provider.PutResult{}, nil, "", "", nerr
			}
			return 0, provider.PutResult{}, concurrent, "skipped", "collision.skipped_concurrent_mutation", nil
		}
		return 0, provider.PutResult{}, collision, "", "", err
	}
	// The overwrite has landed: recording the overwrite collision is auxiliary
	// audit state, so a store failure warns (typed) rather than un-landing a
	// completed object (mirrors NoteDestKeySource and the CLI pool).
	if err := r.noteCollisionBestEffort(ctx, destKey, "overwrite", in, dstMeta); err != nil {
		return 0, provider.PutResult{}, nil, "", "", err
	}
	return bytes, result, collision, "complete", "", nil
}

func (r *Runner) recordObjectError(ctx context.Context, stats *runStats, in reflowInput, destURI, destKey, msg string, err error, details map[string]any, collision *CollisionInfo) error {
	return r.recordObjectErrorWithMatch(ctx, stats, in, destURI, destKey, msg, err, details, collision, nil)
}

func (r *Runner) recordObjectErrorWithMatch(ctx context.Context, stats *runStats, in reflowInput, destURI, destKey, msg string, err error, details map[string]any, collision *CollisionInfo, sourceMatch *SourceMatchInfo) error {
	stats.recordError()
	code := reflowErrCode(err)
	// reason is the specific failure reason (collision-aware) shared by all three
	// failure surfaces — the error event, the durable checkpoint, and the emitted
	// record — so a resume reading the checkpoint sees the same reason a consumer
	// saw on the record (e.g. collision.exists.duplicate), not the coarser error
	// class. error_code still carries the class.
	reason := failedRecordReason(err, code, collision)
	if details == nil {
		details = map[string]any{}
	}
	if _, ok := details["mode"]; !ok {
		details["mode"] = "transfer_reflow"
	}
	// The derived reason is authoritative for the event too: assign it
	// unconditionally so a caller-supplied details["reason"] can never diverge the
	// event from the checkpoint and record. This locally enforces the single-reason
	// invariant this path establishes rather than relying on every caller to omit
	// the key.
	details["reason"] = reason
	if err := r.emitError(ctx, ErrorEvent{Code: code, Key: in.SourceKey, Message: FormatErrorMessage(msg, err), Details: details, Collision: collision}); err != nil {
		return err
	}
	// Recording the failure in the checkpoint store is best-effort: the object
	// is already being reported failed, so a store write failure here warns
	// (typed) rather than escalating — an unrecorded failed item is simply
	// re-driven on resume.
	if cperr := r.checkpointItem(ctx, in, destURI, destKey, "failed", reason, 0, code, SanitizeOperationCauseMessage(err)); cperr != nil {
		if werr := r.emitCheckpointWriteWarning(ctx, warningCodeCheckpointWrite, destKey, destURI, cperr); werr != nil {
			return werr
		}
	}
	rec := in.record(destURI, destKey, "failed")
	rec.Reason = reason
	if sourceMatch != nil {
		rec.SourceMatch = sourceMatch
	}
	rec = recordWithCollision(rec, collision)
	stats.record(rec)
	return r.emitRecord(ctx, rec)
}

// Checkpoint-write warning codes. warningCodeArbitrationStateWrite matches the
// CLI pool's code for the same condition (auxiliary arbitration/audit state
// write failed; run continues); warningCodeCheckpointWrite covers best-effort
// item writes whose failure does not change the object's reported outcome.
const (
	warningCodeArbitrationStateWrite = "REFLOW_ARBITRATION_STATE_WRITE_FAILED"
	warningCodeCheckpointWrite       = "REFLOW_CHECKPOINT_WRITE_FAILED"
)

func (r *Runner) emitCheckpointWriteWarning(ctx context.Context, code, destKey, destURI string, cause error) error {
	details := map[string]any{}
	if destURI != "" {
		details["dest_uri"] = destURI
	}
	return r.emitWarning(ctx, Warning{
		Code:    code,
		Message: "checkpoint state write failed: " + SanitizeOperationCauseMessage(cause),
		Key:     destKey,
		Details: details,
	})
}

// isFatalWorkerError reports whether a worker error ends the whole run rather
// than one object. It uses the same classification as the CLI pool path.
func isFatalWorkerError(err error) bool {
	if err == nil {
		return false
	}
	return opcheckpoint.ClassifyFatalError(err, opcheckpoint.ClassifierInput{
		Interrupted: errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded),
	}).Resumable
}

func limitedHead(ctx context.Context, limiter *ConcurrencyLimiter, stages *StageStats, p provider.Provider, key string) (*provider.ObjectMeta, error) {
	start := time.Now()
	meta, err := reflowprobe.Run(ctx, limiter, func(ctx context.Context) (*provider.ObjectMeta, error) {
		return p.Head(ctx, key)
	})
	stages.recordCollisionProbe(time.Since(start))
	return meta, err
}

func limitedHeadRevision(ctx context.Context, limiter *ConcurrencyLimiter, stages *StageStats, p provider.Provider, key string, revision provider.SourceRevision) (*provider.ObjectMeta, error) {
	header, ok := p.(provider.RevisionHeader)
	if !ok {
		return nil, provider.ErrReplayUnverifiable
	}
	start := time.Now()
	meta, err := reflowprobe.Run(ctx, limiter, func(ctx context.Context) (*provider.ObjectMeta, error) {
		return header.HeadRevision(ctx, key, revision)
	})
	stages.recordCollisionProbe(time.Since(start))
	return meta, err
}

// ProviderSupportsNativeVersion reports whether a provider scheme supports
// immutable native version identifiers (S3 VersionId or GCS generation).
func ProviderSupportsNativeVersion(providerID string) bool {
	return providerID == string(provider.ProviderS3) || providerID == string(provider.ProviderGCS)
}

// observedSourceRevisionFromError extracts observed ETag/version facts reported
// directly by a pinned source read/head error without issuing an unversioned HEAD.
func observedSourceRevisionFromError(err error) (etag, version string, ok bool) {
	var etagMismatch *transfer.SourceETagMismatchError
	if errors.As(err, &etagMismatch) {
		return etagMismatch.ObservedETag, etagMismatch.ObservedVersion, true
	}
	var providerObs interface {
		ObservedSourceRevision() (string, string)
	}
	if errors.As(err, &providerObs) {
		e, v := providerObs.ObservedSourceRevision()
		return e, v, true
	}
	return "", "", false
}

func dualExpectedSourceETag(in reflowInput) string {
	if strings.TrimSpace(in.SourceVersionID) == "" {
		return ""
	}
	return NormalizeETagForCompare(in.SourceETag)
}

// limitedCopy phase-splits the global concurrency token across source-read and
// dest-write for the single-part path (see transfer.CopyGate). Memory
// reservation still spans the whole copy.
func limitedCopy(ctx context.Context, limiter *ConcurrencyLimiter, stages *StageStats, src provider.Provider, dst provider.Provider, srcKey, dstKey string, sourceSize int64, opts provider.PutOptions, revision provider.SourceRevision, expectedSourceETag string, requireBinding bool, receipt *transfer.CopyReceipt) (int64, error) {
	releaseMem, err := limiter.ReserveCopyMemory(ctx, sourceSize)
	if err != nil {
		return 0, err
	}
	defer releaseMem()
	gate := newLimiterCopyGate(limiter, stages)
	copyOpts := transfer.CopyReceiptOptions{Upload: transfer.UploadOptions{RetryBufferBytes: limiter.RetryBufferCap(), PutOptions: opts}, ExpectedSourceETag: expectedSourceETag, Gate: gate}
	if requireBinding || revision.Kind != "" || strings.TrimSpace(revision.Value) != "" {
		if err := revision.Validate(); err != nil {
			return 0, err
		}
		if _, ok := src.(provider.RevisionGetter); !ok {
			return 0, provider.ErrReplayUnverifiable
		}
		copyOpts.Revision = &revision
	}
	*receipt, err = transfer.CopyObjectWithReceipt(ctx, src, dst, srcKey, dstKey, sourceSize, copyOpts)
	limiter.ObserveProviderResult(err)
	return receipt.Bytes, err
}

func limitedCopyConditional(ctx context.Context, limiter *ConcurrencyLimiter, stages *StageStats, src provider.Provider, dst provider.Provider, srcKey, dstKey string, sourceSize int64, precond provider.PutPrecondition, opts provider.PutOptions, revision provider.SourceRevision, expectedSourceETag string, requireBinding bool, receipt *transfer.CopyReceipt) (int64, provider.PutResult, error) {
	releaseMem, err := limiter.ReserveCopyMemory(ctx, sourceSize)
	if err != nil {
		return 0, provider.PutResult{}, err
	}
	defer releaseMem()
	gate := newLimiterCopyGate(limiter, stages)
	copyOpts := transfer.CopyReceiptOptions{Upload: transfer.UploadOptions{RetryBufferBytes: limiter.RetryBufferCap(), Precondition: precond, PutOptions: opts}, ExpectedSourceETag: expectedSourceETag, Gate: gate}
	if requireBinding || revision.Kind != "" || strings.TrimSpace(revision.Value) != "" {
		if err := revision.Validate(); err != nil {
			return 0, provider.PutResult{}, err
		}
		if _, ok := src.(provider.RevisionGetter); !ok {
			return 0, provider.PutResult{}, provider.ErrReplayUnverifiable
		}
		copyOpts.Revision = &revision
	}
	*receipt, err = transfer.CopyObjectWithReceipt(ctx, src, dst, srcKey, dstKey, sourceSize, copyOpts)
	limiter.ObserveProviderResult(err)
	return receipt.Bytes, provider.PutResult{ETag: receipt.ETag, Version: receipt.Version}, err
}

func failedRecordReason(err error, code string, collision *CollisionInfo) string {
	var collisionErr *collisionResolveError
	if errors.As(err, &collisionErr) && collisionErr.reason != "" {
		return collisionErr.reason
	}
	if errors.Is(err, ErrSourceTokenMissing) {
		return "source_token_missing"
	}
	if provider.IsSourceChanged(err) {
		return "source_changed"
	}
	if provider.IsReplayUnverifiable(err) {
		return "replay_unverifiable"
	}
	if provider.IsNotFound(err) {
		return "not_found"
	}
	if collision == nil {
		return reflowReasonForErr(err, code)
	}
	if collision.Kind == collisionDuplicate {
		return "collision.exists.duplicate"
	}
	return "collision.exists.conflict"
}

func (r *Runner) checkpointItem(ctx context.Context, in reflowInput, destURI, destKey, status, reason string, bytes int64, errorCode, errorMessage string) error {
	if r.cfg.Checkpoint == nil || in.AdmissionError != nil {
		return nil
	}
	item := CheckpointItem{
		SourceURI:    sanitizeSourceURI(in.SourceURI),
		DestURI:      sanitizeSourceURI(destURI),
		SourceKey:    in.SourceKey,
		DestKey:      destKey,
		SourceETag:   SafeReceiptHandle(in.SourceETag),
		SourceSize:   in.SourceSize,
		Status:       status,
		Reason:       reason,
		Bytes:        bytes,
		ErrorCode:    errorCode,
		ErrorMessage: errorMessage,
	}
	if in.UnitKey != "" {
		return r.cfg.Checkpoint.(LaneCheckpointStore).CheckpointUnit(ctx, item, in.UnitKey)
	}
	return r.cfg.Checkpoint.UpsertItem(ctx, item)
}

func (r *Runner) noteCollision(ctx context.Context, destKey, kind string, in reflowInput, dstMeta *provider.ObjectMeta) error {
	if r.cfg.Checkpoint == nil || dstMeta == nil {
		return nil
	}
	return r.cfg.Checkpoint.NoteCollision(ctx, CheckpointCollision{
		DestKey:    destKey,
		Kind:       kind,
		SourceURI:  sanitizeSourceURI(in.SourceURI),
		SourceETag: SafeReceiptHandle(in.SourceETag),
		SourceSize: in.SourceSize,
		DestETag:   SafeReceiptHandle(dstMeta.ETag),
		DestSize:   dstMeta.Size,
	})
}

// noteCollisionBestEffort records collision audit state as auxiliary state,
// matching the CLI pool's checkpointWriteFailed contract: a store-write failure
// emits the sanitized checkpoint-state warning and is swallowed so it never
// alters the collision decision, the copy, or the terminal outcome. Only an
// event-sink failure — a genuine infrastructure fault — propagates and aborts
// the run. The terminal UpsertItem remains the strict resume authority.
func (r *Runner) noteCollisionBestEffort(ctx context.Context, destKey, kind string, in reflowInput, dstMeta *provider.ObjectMeta) error {
	if err := r.noteCollision(ctx, destKey, kind, in, dstMeta); err != nil {
		return r.emitCheckpointWriteWarning(ctx, warningCodeArbitrationStateWrite, destKey, "", err)
	}
	return nil
}

func (in reflowInput) withSourceMeta(etag string, size int64) reflowInput {
	in.SourceETag = etag
	in.SourceSize = size
	return in
}

// planDestRel resolves the destination-relative key for an input, mirroring the
// command path: quarantine routing wins, then an explicit dest_rel_key, then the
// rewrite templates.
func planDestRel(in reflowInput, rewrite *transfer.ReflowRewrite) (string, error) {
	if in.RoutingClass == "quarantine" {
		return QuarantineDestRel(in.QuarantinePrefix, in.SourceKey), nil
	}
	if in.DestRelKey != "" {
		return in.DestRelKey, nil
	}
	if rewrite != nil {
		mapped, _, err := rewrite.ApplyWithVars(in.SourceKey, in.Vars)
		if err != nil {
			return "", err
		}
		return mapped, nil
	}
	return "", fmt.Errorf("record lacks dest_rel_key and no rewrite templates were supplied")
}

// compileRewrite compiles the configured rewrite templates, or returns nil when
// none are set. A malformed template is a configuration error, surfaced before
// any stream bytes are read.
func (r *Runner) compileRewrite() (*transfer.ReflowRewrite, error) {
	from := strings.TrimSpace(r.cfg.Rewrite.From)
	to := strings.TrimSpace(r.cfg.Rewrite.To)
	if from == "" && to == "" {
		return nil, nil
	}
	rewrite, err := transfer.CompileReflowRewrite(r.cfg.Rewrite.From, r.cfg.Rewrite.To)
	if err != nil {
		return nil, fmt.Errorf("reflow: invalid rewrite templates: %w", err)
	}
	return rewrite, nil
}

// Event-emission helpers apply the engine's redaction boundary before delivery:
// every Details map is per-field sanitized, and Record source URIs are sanitized
// at construction. A nil EventSink disables delivery. Delivery is serialized
// (emitMu) so sink implementations never observe concurrent calls even though
// engine workers execute objects concurrently.

func (r *Runner) emitRun(ctx context.Context, rec RunRecord) error {
	if r.cfg.Events == nil {
		return nil
	}
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnRun(ctx, rec)
}

// emitSource reports the resolved positional source. A sink failure is fatal,
// as it is for every other engine event: EventSink's contract is that a sink
// which cannot write or persist an event surfaces that to the engine. It is
// emitted only for positional sources — a record stream has no single selector.
func (r *Runner) emitSource(ctx context.Context, rec SourceRunRecord) error {
	if r.cfg.Events == nil {
		return nil
	}
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnSource(ctx, rec)
}

func (r *Runner) emitRecord(ctx context.Context, rec Record) error {
	if r.cfg.Events == nil {
		return nil
	}
	rec.Details = sanitizeDetails(rec.Details)
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnRecord(ctx, rec)
}

func (r *Runner) emitWarning(ctx context.Context, w Warning) error {
	if r.cfg.Events == nil {
		return nil
	}
	w.Details = sanitizeDetails(w.Details)
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnWarning(ctx, w)
}

func (r *Runner) emitError(ctx context.Context, e ErrorEvent) error {
	if r.cfg.Events == nil {
		return nil
	}
	e.Details = sanitizeDetails(e.Details)
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnError(ctx, e)
}

func (r *Runner) emitSummary(ctx context.Context, rec SummaryRecord) error {
	if r.cfg.Events == nil {
		return nil
	}
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.cfg.Events.OnSummary(ctx, rec)
}

func (r *Runner) emitObjectPathStageStats(ctx context.Context, rec ObjectPathStageStatsRecord) error {
	if r.cfg.Events == nil {
		return nil
	}
	emitter, ok := r.cfg.Events.(ObjectPathStageStatsEmitter)
	if !ok {
		return nil
	}
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return emitter.OnObjectPathStageStats(ctx, rec)
}

package reflow

import (
	"fmt"
	"strings"
)

const (
	// DestPrecheckNone disables pre-copy destination HEAD checks (default).
	DestPrecheckNone = "none"
	// DestPrecheckHead HEADs the destination key before opening the source body
	// and resolves proven metadata-equal duplicates without reading or uploading
	// payload bytes.
	DestPrecheckHead = "head"
)

// NormalizeDestPrecheck validates and normalizes a destination precheck mode.
// Empty and "none" normalize to DestPrecheckNone; "head" normalizes to
// DestPrecheckHead; any other value returns an error.
func NormalizeDestPrecheck(raw string) (string, error) {
	switch strings.TrimSpace(raw) {
	case "", DestPrecheckNone:
		return DestPrecheckNone, nil
	case DestPrecheckHead:
		return DestPrecheckHead, nil
	default:
		return "", fmt.Errorf("--dest-precheck must be one of: none, head (got %q)", raw)
	}
}

// DestPrecheckRecordValue returns the wire value emitted on RunRecord and
// SummaryRecord ("head" when enabled, "" when disabled so omitempty preserves
// default output byte-for-byte).
func DestPrecheckRecordValue(raw string) string {
	if strings.TrimSpace(raw) == DestPrecheckHead {
		return DestPrecheckHead
	}
	return ""
}

// Config configures a reflow Runner. It holds injected provider handles and
// policy; provider construction and credential resolution are caller concerns.
//
// Config implements redacted String/GoString so debug logging cannot dump an
// injected provider or credential handle.
//
// This surface carries the structural knobs that have migrated into the engine.
// Provenance and file-source policy fields are added alongside their decision
// logic rather than designed speculatively here. Experimental.
type Config struct {
	// Destination is the structured reflow target.
	Destination Destination
	// Rewrite controls source->destination key mapping.
	Rewrite RewriteConfig
	// Collision selects the destination collision policy.
	Collision CollisionPolicy
	// DestPrecheck selects optional pre-copy destination checks ("none" or
	// "head"; empty defaults to "none").
	DestPrecheck string
	// Concurrency bounds the adaptive copy ceiling. The zero value is resolved to
	// defaults by the runner.
	Concurrency ConcurrencyConfig
	// DryRun plans mappings without writing.
	DryRun bool
	// ReadOnly blocks provider-side mutations, including write-probe preflight.
	ReadOnly bool
	// RequireSourceMatch requires every copied object to bind its source read to
	// an expected revision token via provider.RevisionGetter. Providers lacking
	// RevisionGetter fail at preflight before any copy is attempted.
	RequireSourceMatch bool
	// RequireCreateOnly requires verified create-only (If-Absent) publication for
	// every user object and provenance sidecar, refusing before any user-key write
	// if any enabled destination or sidecar root cannot prove If-Absent support.
	// Rejects overwrite, overwrite-if-source-newer, and quarantine collision modes.
	// Checkpoint binding and resume-identity enforcement remain the caller's
	// responsibility (see CheckpointStore): NewRunner resumes whatever store it is
	// given.
	RequireCreateOnly bool
	// Metadata controls destination metadata and storage-class PUT options.
	Metadata MetadataPlan
	// Provenance controls per-object provenance sidecar emission. The zero value
	// (mode none) disables sidecars.
	Provenance ProvenancePlan
	// Checkpoint, when non-nil, enables resume via an embedder-supplied store.
	Checkpoint CheckpointStore
	// Events, when non-nil, receives typed redacted engine events.
	Events EventSink
}

// RewriteConfig holds the segment-capture rewrite templates (the library form of
// --rewrite-from / --rewrite-to). An empty pair preserves source-relative keys.
type RewriteConfig struct {
	From string
	To   string
}

// CollisionPolicy selects how the engine handles an existing destination object.
// Mode is one of skip-if-duplicate|fail|overwrite|quarantine|overwrite-if-source-newer.
// The engine executes skip-if-duplicate, fail, overwrite, and
// overwrite-if-source-newer for a supported record-stream destination; quarantine
// (and other not-yet-migrated cells) return ErrNotImplemented so the caller can
// fall back to the command path. overwrite-if-source-newer additionally requires
// a destination that honors the If-Match write precondition (see
// runRecordStream's capability check).
type CollisionPolicy struct {
	Mode             string
	QuarantinePrefix string
}

// String returns a redacted summary; it never recurses into the injected
// provider handle or the checkpoint/event sinks.
func (c Config) String() string {
	mode := "<invalid>"
	if m, err := NormalizeDestPrecheck(c.DestPrecheck); err == nil {
		mode = m
	}
	return fmt.Sprintf("reflow.Config{Destination:%s, Rewrite:%+v, Collision:%+v, DestPrecheck:%q, DryRun:%t, ReadOnly:%t, RequireSourceMatch:%t, RequireCreateOnly:%t, Metadata:%+v, Provenance:%s, Checkpoint:%s, Events:%s}",
		c.Destination, c.Rewrite, c.Collision, mode, c.DryRun, c.ReadOnly, c.RequireSourceMatch, c.RequireCreateOnly, c.Metadata, c.Provenance,
		ifacePresence(c.Checkpoint == nil), ifacePresence(c.Events == nil))
}

// GoString implements fmt %#v with the same redaction as String.
func (c Config) GoString() string { return c.String() }

// ifacePresence renders an injected interface's presence without exposing it.
func ifacePresence(isNil bool) string {
	if isNil {
		return "<nil>"
	}
	return "<set>"
}

func fieldPresence(isEmpty bool) string {
	if isEmpty {
		return "<empty>"
	}
	return "<set>"
}

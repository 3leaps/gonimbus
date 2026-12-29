package reflow

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/3leaps/gonimbus/pkg/uri"
)

const (
	// RecordType is the JSONL type for per-object transfer reflow records.
	RecordType = "gonimbus.reflow.v1"
	// RunRecordType is the JSONL type for transfer reflow run configuration.
	RunRecordType = "gonimbus.reflow.run.v1"
	// SourceRecordType is the JSONL type for transfer reflow source metadata.
	SourceRecordType = "gonimbus.reflow.source.v1"
	// SummaryRecordType is the JSONL type for transfer reflow summaries.
	SummaryRecordType = "gonimbus.reflow.summary.v1"
	// CheckpointWriterStatsRecordType is the JSONL type for sterile checkpoint
	// writer diagnostics (queue/barrier/batch/duration aggregates). Emitted by
	// the CLI after a run when the checkpoint store exposes WriterStats.
	// Measure-first only: not product throughput marketing.
	CheckpointWriterStatsRecordType = "gonimbus.reflow.checkpoint_writer_stats.v1"
	// ObjectPathStageStatsRecordType is the JSONL type for sterile object-path
	// stage attribution (permit wait, source read, dest write, collision probe,
	// checkpoint write). Measure-first only: not product throughput marketing.
	ObjectPathStageStatsRecordType = "gonimbus.reflow.object_path_stage_stats.v1"
	// WarningRecordType is the JSONL type for transfer reflow warnings.
	WarningRecordType = "gonimbus.warning.v1"

	SourceBucketFile = "local"
)

// SourceMatchInfo records expected and observed source tokens when source-read
// binding applied to an object copy.
type SourceMatchInfo struct {
	ExpectedETag      string `json:"expected_etag,omitempty"`
	ExpectedVersionID string `json:"expected_version_id,omitempty"`
	ObservedETag      string `json:"observed_etag,omitempty"`
	ObservedVersionID string `json:"observed_version_id,omitempty"`
}

// Record is the payload for gonimbus.reflow.v1 JSONL records.
type Record struct {
	SourceURI          string           `json:"source_uri"`
	SourceBucket       string           `json:"source_bucket,omitempty"`
	SourceRoot         string           `json:"source_root,omitempty"`
	SourceKey          string           `json:"source_key"`
	SourceETag         string           `json:"source_etag,omitempty"`
	SourceVersionID    string           `json:"source_version_id,omitempty"`
	SourceSize         int64            `json:"source_size_bytes,omitempty"`
	SourceLastModified string           `json:"source_last_modified,omitempty"`
	SourceMatch        *SourceMatchInfo `json:"source_match,omitempty"`
	DestSHA256         string           `json:"dest_sha256,omitempty"`
	DestVersionID      string           `json:"dest_version_id,omitempty"`
	DestETag           string           `json:"dest_etag,omitempty"`
	DestURI            string           `json:"dest_uri"`
	DestKey            string           `json:"dest_key"`
	Bytes              int64            `json:"bytes,omitempty"`
	Status             string           `json:"status"`
	Reason             string           `json:"reason,omitempty"`
	RoutingClass       string           `json:"routing_class,omitempty"`
	Collision          *CollisionInfo   `json:"collision,omitempty"`
	Provenance         *ProvenanceRef   `json:"provenance,omitempty"`
	Details            map[string]any   `json:"details,omitempty"`
}

func (r Record) MarshalJSON() ([]byte, error) {
	type alias Record
	out := alias(r)
	if out.SourceBucket == "" {
		switch {
		case strings.HasPrefix(out.SourceURI, "file://local/"):
			out.SourceBucket = SourceBucketFile
		default:
			if parsed, err := uri.ParseURI(out.SourceURI); err == nil {
				out.SourceBucket = parsed.Bucket
			}
		}
	}
	return json.Marshal(out)
}

// Execution-path values for the dispatch-transparency contract: every run and
// summary record names the path that executed it, so path selection between the
// library engine and the CLI worker pool is observable evidence rather than an
// implementation detail. Requested concurrency stays in `parallel`; the resolved
// ceiling and observed max-active live in the embedded ConcurrencyStats.
const (
	// ExecutionPathEngine marks runs executed by the pkg/reflow engine.
	ExecutionPathEngine = "engine"
	// ExecutionPathCLIPool marks runs executed by the CLI worker pool.
	ExecutionPathCLIPool = "cli-pool"
)

// RunRecord is the payload for gonimbus.reflow.run.v1 JSONL records.
type RunRecord struct {
	DestURI        string `json:"dest_uri"`
	CheckpointPath string `json:"checkpoint_path"`
	DryRun         bool   `json:"dry_run"`
	Resume         bool   `json:"resume"`
	Parallel       int    `json:"parallel"`
	ExecutionPath  string `json:"execution_path"`
	ConcurrencyStats
	DestPrecheck        string               `json:"dest_precheck,omitempty"`
	S3ETagSemantics     string               `json:"s3_etag_semantics,omitempty"`
	CreateOnlyRequested bool                 `json:"create_only_requested,omitempty"`
	CreateOnlyVerified  *bool                `json:"create_only_verified,omitempty"`
	Provenance          *ProvenanceRunConfig `json:"provenance,omitempty"`
	Metadata            *MetadataRunConfig   `json:"metadata,omitempty"`
}

// SummaryRecord is the payload for gonimbus.reflow.summary.v1 JSONL records.
type SummaryRecord struct {
	DestURI       string `json:"dest_uri"`
	DryRun        bool   `json:"dry_run"`
	OnCollision   string `json:"on_collision"`
	ExecutionPath string `json:"execution_path"`
	ConcurrencyStats
	DestPrecheck            string           `json:"dest_precheck,omitempty"`
	S3ETagSemantics         string           `json:"s3_etag_semantics,omitempty"`
	Prechecks               *int64           `json:"prechecks,omitempty"`
	PrecheckSkips           *int64           `json:"precheck_skips,omitempty"`
	PrecheckBytesAvoided    *int64           `json:"precheck_bytes_avoided,omitempty"`
	CreateOnlyRequested     bool             `json:"create_only_requested,omitempty"`
	CreateOnlyVerified      *bool            `json:"create_only_verified,omitempty"`
	DestIfAbsentHonored     *bool            `json:"dest_ifabsent_honored"`
	DestIfAbsentProbeStatus string           `json:"dest_ifabsent_probe_status,omitempty"`
	ProbeErrorCode          string           `json:"probe_error_code,omitempty"`
	ProbeErrorReason        string           `json:"probe_error_reason,omitempty"`
	FallbackActive          bool             `json:"fallback_active"`
	IfAbsentFallbackObjects int64            `json:"ifabsent_fallback_objects"`
	Statuses                map[string]int64 `json:"statuses,omitempty"`
	Collisions              map[string]int64 `json:"collisions,omitempty"`
	InvalidInputs           int64            `json:"invalid_inputs,omitempty"`
	Errors                  int64            `json:"errors,omitempty"`
}

// CheckpointWriterStatsRecord is the payload for
// gonimbus.reflow.checkpoint_writer_stats.v1. It mirrors pkg/reflowstate
// WriterStats aggregates without importing that package (dependency boundary).
// Fields are counts and durations only — no paths, SQL, keys, URIs, or auth.
//
// BatchDuration* is wall time of the full batch write path (BeginTx through
// per-request SQL/savepoints and tx.Commit), not storage COMMIT alone.
// Barrier* outcomes are waiter-side observations, not a durable commit ledger.
// Queue depth samples are approximate.
//
// Experimental: may change with an in-release note.
type CheckpointWriterStatsRecord struct {
	MaxBatch int `json:"max_batch"`

	QueueDepthSamples int64 `json:"queue_depth_samples"`
	QueueDepthSum     int64 `json:"queue_depth_sum"`
	QueueDepthPeak    int64 `json:"queue_depth_peak"`

	Admissions            int64 `json:"admissions"`
	AdmissionWaitNanos    int64 `json:"admission_wait_nanos"`
	AdmissionWaitMaxNanos int64 `json:"admission_wait_max_nanos"`
	AdmissionBlocked      int64 `json:"admission_blocked"`

	Barriers            int64 `json:"barriers"`
	BarrierWaitNanos    int64 `json:"barrier_wait_nanos"`
	BarrierWaitMaxNanos int64 `json:"barrier_wait_max_nanos"`
	BarrierOK           int64 `json:"barrier_ok"`
	BarrierRefusal      int64 `json:"barrier_refusal"`
	BarrierWriterFailed int64 `json:"barrier_writer_failed"`
	BarrierWriterClosed int64 `json:"barrier_writer_closed"`
	BarrierCanceled     int64 `json:"barrier_canceled"`

	Batches          int64 `json:"batches"`
	BatchSizeSum     int64 `json:"batch_size_sum"`
	BatchSizeMax     int64 `json:"batch_size_max"`
	BatchSize1       int64 `json:"batch_size_1"`
	BatchSize2To8    int64 `json:"batch_size_2_to_8"`
	BatchSize9To32   int64 `json:"batch_size_9_to_32"`
	BatchSize33To128 int64 `json:"batch_size_33_to_128"`
	BatchSize129Plus int64 `json:"batch_size_129_plus"`

	Commits               int64 `json:"commits"`
	BatchDurationNanos    int64 `json:"batch_duration_nanos"`
	BatchDurationMaxNanos int64 `json:"batch_duration_max_nanos"`
	CommitFatals          int64 `json:"commit_fatals"`
	RequestRefusals       int64 `json:"request_refusals"`

	// Experimental savepoint elision counters (Phase A measure).
	SavepointsCreated int64 `json:"savepoints_created,omitempty"`
	SavepointsElided  int64 `json:"savepoints_elided,omitempty"`
}

// ObjectPathStageStatsRecord is the payload for
// gonimbus.reflow.object_path_stage_stats.v1. Counts and durations only — no
// paths, keys, URIs, SQL, or auth. Emitted after the summary when stage
// attribution was collected for the run.
//
// Experimental: may change with an in-release note.
type ObjectPathStageStatsRecord struct {
	PermitWaits        int64 `json:"permit_waits"`
	PermitWaitNanos    int64 `json:"permit_wait_nanos"`
	PermitWaitMaxNanos int64 `json:"permit_wait_max_nanos"`

	SourceReads        int64 `json:"source_reads"`
	SourceReadNanos    int64 `json:"source_read_nanos"`
	SourceReadMaxNanos int64 `json:"source_read_max_nanos"`

	DestWrites        int64 `json:"dest_writes"`
	DestWriteNanos    int64 `json:"dest_write_nanos"`
	DestWriteMaxNanos int64 `json:"dest_write_max_nanos"`

	CoupledCopies       int64 `json:"coupled_copies"`
	CoupledCopyNanos    int64 `json:"coupled_copy_nanos"`
	CoupledCopyMaxNanos int64 `json:"coupled_copy_max_nanos"`

	CollisionProbes        int64 `json:"collision_probes"`
	CollisionProbeNanos    int64 `json:"collision_probe_nanos"`
	CollisionProbeMaxNanos int64 `json:"collision_probe_max_nanos"`

	CheckpointWrites        int64 `json:"checkpoint_writes"`
	CheckpointWriteNanos    int64 `json:"checkpoint_write_nanos"`
	CheckpointWriteMaxNanos int64 `json:"checkpoint_write_max_nanos"`

	// PhaseSplitCopies counts copies that used independent source-read and
	// dest-write permits (the default single-part path after PR1).
	PhaseSplitCopies int64 `json:"phase_split_copies"`
	// CoupledCopyOps counts copies that held one permit across source+dest
	// (streaming multipart / coupled path).
	CoupledCopyOps int64 `json:"coupled_copy_ops"`

	// Per-domain permit waits (PR2): prove dest capacity was admitted separately
	// from source. Aggregate PermitWaits remains the sum of domains.
	SourcePermitWaits        int64 `json:"source_permit_waits"`
	SourcePermitWaitNanos    int64 `json:"source_permit_wait_nanos"`
	SourcePermitWaitMaxNanos int64 `json:"source_permit_wait_max_nanos"`
	DestPermitWaits          int64 `json:"dest_permit_waits"`
	DestPermitWaitNanos      int64 `json:"dest_permit_wait_nanos"`
	DestPermitWaitMaxNanos   int64 `json:"dest_permit_wait_max_nanos"`
	ProbePermitWaits         int64 `json:"probe_permit_waits"`
	ProbePermitWaitNanos     int64 `json:"probe_permit_wait_nanos"`
	ProbePermitWaitMaxNanos  int64 `json:"probe_permit_wait_max_nanos"`

	// Peak concurrent tokens observed per domain (from limiter snapshot).
	SourceMaxActive int `json:"source_max_active"`
	DestMaxActive   int `json:"dest_max_active"`
	ProbeMaxActive  int `json:"probe_max_active"`

	// Resolved dest-domain policy for the run (mirrors ConcurrencyStats).
	DestDomainMultiplier       int `json:"dest_domain_multiplier,omitempty"`
	DestDomainCeilingEffective int `json:"dest_domain_ceiling_effective,omitempty"`
}

// SourceRunRecord is the payload for gonimbus.reflow.source.v1 JSONL records.
type SourceRunRecord struct {
	Provider   string `json:"provider"`
	Bucket     string `json:"source_bucket,omitempty"`
	Root       string `json:"source_root,omitempty"`
	URI        string `json:"source_uri"`
	OutputOnly bool   `json:"source_uri_output_only,omitempty"`
}

// Warning is the payload for gonimbus.warning.v1 records emitted by reflow.
type Warning struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Key     string         `json:"key,omitempty"`
	Details map[string]any `json:"details,omitempty"`
}

// CollisionInfo describes the destination collision decision for a reflow item.
type CollisionInfo struct {
	Kind                     string     `json:"kind"`
	DestETagObserved         string     `json:"dest_etag_observed,omitempty"`
	DestSizeObserved         *int64     `json:"dest_size_observed,omitempty"`
	SrcETagCompared          string     `json:"src_etag_compared,omitempty"`
	SrcSizeCompared          *int64     `json:"src_size_compared,omitempty"`
	SourceBasis              string     `json:"source_basis,omitempty"`
	ETagBasis                string     `json:"etag_basis,omitempty"`
	SrcLastModified          *time.Time `json:"src_last_modified,omitempty"`
	DestLastModifiedObserved *time.Time `json:"dest_last_modified_observed,omitempty"`
	DecisionReason           string     `json:"decision_reason,omitempty"`
	DecisionPath             string     `json:"decision_path"`
}

// ProvenanceRef identifies a provenance sidecar emitted for a reflow item.
type ProvenanceRef struct {
	Written bool   `json:"written"`
	Key     string `json:"key"`
	URI     string `json:"uri,omitempty"`
}

// MetadataRunConfig describes destination metadata behavior for a reflow run.
type MetadataRunConfig struct {
	Policy                  string            `json:"policy"`
	SetKeys                 []string          `json:"set_keys,omitempty"`
	SourceKeyRuleKeys       []string          `json:"source_key_rule_keys,omitempty"`
	DerivedRuleKeys         []string          `json:"derived_rule_keys,omitempty"`
	OnMissingSource         string            `json:"on_missing_source,omitempty"`
	PreserveContentType     bool              `json:"preserve_content_type,omitempty"`
	DestinationStorageClass string            `json:"destination_storage_class,omitempty"`
	MetadataSidecarSuffix   string            `json:"metadata_sidecar_suffix,omitempty"`
	Set                     map[string]string `json:"set,omitempty"`
}

// ProvenanceRunConfig describes provenance behavior for a reflow run.
type ProvenanceRunConfig struct {
	Mode         string                     `json:"mode"`
	Suffix       string                     `json:"suffix,omitempty"`
	OnWriteError string                     `json:"on_write_error,omitempty"`
	Placement    ProvenancePlacementContext `json:"placement"`
}

// ProvenancePlacementContext describes where provenance sidecars are written.
type ProvenancePlacementContext struct {
	Mode        string `json:"mode"`
	SidecarRoot string `json:"sidecar_root,omitempty"`
}

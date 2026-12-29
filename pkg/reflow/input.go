package reflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/uri"
)

// ReflowInputRecordType is the JSONL type for a preselected reflow-input record,
// the line format a RecordStreamSource carries.
const ReflowInputRecordType = "gonimbus.reflow.input.v1"

var errProbeSummaryControl = errors.New("validated probe summary control")

// ErrCodeInvalidInput is the error code for a reflow-input record the engine
// cannot accept. It mirrors the command path's INVALID_INPUT wire value.
const ErrCodeInvalidInput = "INVALID_INPUT"

// reflowInput is the parsed, engine-internal form of a reflow-input line.
//
// A RecordStreamSource carries object-store gonimbus.reflow.input.v1 records (the
// `crawl --emit reflow-input` form). Local filesystem sources are modeled by
// FileTreeSource, so a file:// record is out of this contract and surfaces as
// invalid input rather than being planned here.
type reflowInput struct {
	SourceProvider         string
	SourceBucket           string
	SourceURI              string
	SourceKey              string
	SourceETag             string
	SourceETagDigest       string
	SourceETagDisqualified bool
	SourceVersionID        string
	SourceVersionIDPresent bool
	SourceSize             int64
	SourceRevision         provider.SourceRevision
	UnitKey                string
	// AdmissionError is a recoverable producer refusal. It is dispatched so the
	// normal worker accounting emits one failed object record and summary, but it
	// must never create a checkpoint for a revision that was not admitted.
	AdmissionError error
	// SourceSizeKnown distinguishes a measured/declared source size (including a
	// verified zero-byte source) from an absent one. It gates the source-newer
	// equal-timestamp size tie-breaker so an unknown size (numeric-zero sentinel)
	// can never be read as "a different size" and authorize an overwrite.
	SourceSizeKnown  bool
	SourceLastMod    time.Time
	Vars             map[string]string
	DestRelKey       string
	RoutingClass     string
	QuarantinePrefix string
	// Probe carries the content-probe audit block through to the provenance
	// sidecar (audit-trail fidelity); nil when the input record had none.
	Probe *probe.ProbeAudit

	// Listed* and SourceChangedObserved preserve the original input/listing
	// metadata before any mandatory source HEAD so --dest-precheck head compares
	// strictly against listed tokens and falls back when a mandatory source HEAD
	// already observed a mutation.
	ListedETag             string
	ListedETagDigest       string
	ListedETagDisqualified bool
	ListedSize             int64
	ListedSizeKnown        bool
	SourceChangedObserved  bool
	HasNativeVersionPin    bool
}

func (in reflowInput) listedPrecheckEvidence() SourceMetadataEvidence {
	return SourceMetadataEvidence{
		Provider:              in.SourceProvider,
		Bucket:                in.SourceBucket,
		ETag:                  in.ListedETag,
		ProvenETagDigest:      in.ListedETagDigest,
		ETagDisqualified:      in.ListedETagDisqualified,
		Size:                  in.ListedSize,
		SizeKnown:             in.ListedSizeKnown,
		SourceChangedObserved: in.SourceChangedObserved,
		HasNativeVersionPin:   in.HasNativeVersionPin,
	}
}

func (in reflowInput) currentSourceEvidence() SourceMetadataEvidence {
	return SourceMetadataEvidence{
		Provider:         in.SourceProvider,
		Bucket:           in.SourceBucket,
		ETag:             in.SourceETag,
		ProvenETagDigest: in.SourceETagDigest,
		ETagDisqualified: in.SourceETagDisqualified,
		Size:             in.SourceSize,
		SizeKnown:        in.SourceSizeKnown,
	}
}

// parseReflowInputLine parses a single reflow-input JSONL line into the engine's
// internal form. It accepts the migrated S3 reflow-input record plus existing
// exact-object stdin forms the command path already supports (S3 index-object
// records and exact S3 URI lines). Anything else returns an error; the executor
// reports it as a per-record INVALID_INPUT event (CLI-equivalent) and continues
// streaming.
func parseReflowInputLine(line string) (reflowInput, error) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "{") {
		return parseRawS3ObjectLine(line, "RecordStreamSource raw URI input")
	}
	env := InspectRecordEnvelope(line)
	if env.UnmarshalErr != nil {
		return reflowInput{}, env.UnmarshalErr
	}
	if env.AdvisoryMalformed {
		return reflowInput{}, env.FormatAdvisoryMalformedError()
	}
	switch env.Type {
	case probe.SummaryRecordType:
		if _, err := probe.ParseSummary(env.Data); err != nil {
			return reflowInput{}, err
		}
		return reflowInput{}, errProbeSummaryControl
	case ReflowInputRecordType:
		return parseReflowInputData(env.Data)
	case "gonimbus.index.object.v1":
		return parseIndexObjectInputData(env.Data)
	default:
		if env.IsSkippableAdvisoryUnknown() {
			return reflowInput{}, &advisoryRecordSkippedError{RecordType: env.SanitizedType}
		}
		return reflowInput{}, env.FormatEngineUnknownTypeError()
	}
}

func parseReflowInputData(raw json.RawMessage) (reflowInput, error) {
	var data struct {
		SourceURI        string            `json:"source_uri"`
		SourceKey        string            `json:"source_key"`
		SourceETag       string            `json:"source_etag"`
		SourceVersionID  json.RawMessage   `json:"source_version_id"`
		SourceSize       *int64            `json:"source_size_bytes"`
		SourceLastMod    time.Time         `json:"source_last_modified"`
		Vars             map[string]string `json:"vars"`
		DestRelKey       string            `json:"dest_rel_key"`
		RoutingClass     string            `json:"routing_class"`
		QuarantinePrefix string            `json:"quarantine_prefix"`
		Probe            *probe.ProbeAudit `json:"probe"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return reflowInput{}, err
	}
	if strings.TrimSpace(data.SourceURI) == "" {
		return reflowInput{}, fmt.Errorf("missing data.source_uri")
	}
	sourceSize, sourceSizeKnown, err := resolveDeclaredSize(data.SourceSize, "source_size_bytes")
	if err != nil {
		return reflowInput{}, err
	}
	u, err := uri.ParseURI(data.SourceURI)
	if err != nil {
		return reflowInput{}, err
	}
	if u.Provider != string(provider.ProviderS3) {
		return reflowInput{}, fmt.Errorf("RecordStreamSource source_uri must be an s3:// object URI; %q sources use FileTreeSource or another Source form", u.Provider)
	}
	if u.IsPrefix() || u.IsPattern() {
		return reflowInput{}, fmt.Errorf("reflow input source_uri must be an exact object URI")
	}
	routingClass := strings.TrimSpace(data.RoutingClass)
	if routingClass == "" {
		routingClass = "normal"
	}
	quarantinePrefix := strings.Trim(strings.TrimSpace(data.QuarantinePrefix), "/")
	switch routingClass {
	case "normal":
	case "quarantine":
		if quarantinePrefix == "" {
			return reflowInput{}, fmt.Errorf("quarantine_prefix is required when routing_class=quarantine")
		}
		if !IsRelativeQuarantinePrefix(data.QuarantinePrefix) {
			return reflowInput{}, fmt.Errorf("quarantine_prefix must be a relative destination prefix")
		}
	default:
		return reflowInput{}, fmt.Errorf("unsupported routing_class %q", data.RoutingClass)
	}
	key := u.Key
	if sk := strings.TrimPrefix(strings.TrimSpace(data.SourceKey), "/"); sk != "" {
		key = sk
	}
	var sourceVersionIDPresent bool
	var sourceVersionID string
	if rawVer := bytes.TrimSpace(data.SourceVersionID); len(rawVer) > 0 {
		sourceVersionIDPresent = true
		if string(rawVer) != "null" {
			if err := json.Unmarshal(rawVer, &sourceVersionID); err != nil {
				return reflowInput{}, fmt.Errorf("invalid source_version_id: %w", err)
			}
		}
	}
	return reflowInput{
		SourceProvider:         u.Provider,
		SourceBucket:           u.Bucket,
		SourceURI:              fmt.Sprintf("%s://%s/%s", u.Provider, u.Bucket, key),
		SourceKey:              key,
		SourceETag:             data.SourceETag,
		SourceVersionID:        sourceVersionID,
		SourceVersionIDPresent: sourceVersionIDPresent,
		SourceSize:             sourceSize,
		SourceSizeKnown:        sourceSizeKnown,
		SourceLastMod:          data.SourceLastMod,
		Vars:                   data.Vars,
		DestRelKey:             strings.Trim(strings.TrimSpace(data.DestRelKey), "/"),
		RoutingClass:           routingClass,
		QuarantinePrefix:       quarantinePrefix,
		Probe:                  data.Probe,
	}, nil
}

// resolveDeclaredSize validates a declared object size and reports whether it was
// present. A negative size is rejected (INVALID_INPUT) rather than silently
// recovered; an absent size is unknown (a numeric-zero sentinel a later stage
// must not treat as a measured zero); a present non-negative size — zero
// included — is a known measurement.
func resolveDeclaredSize(declared *int64, field string) (size int64, known bool, err error) {
	if declared == nil {
		return 0, false, nil
	}
	if *declared < 0 {
		return 0, false, fmt.Errorf("%s must not be negative", field)
	}
	return *declared, true, nil
}

func parseIndexObjectInputData(raw json.RawMessage) (reflowInput, error) {
	var data struct {
		BaseURI      string    `json:"base_uri"`
		Key          string    `json:"key"`
		ETag         string    `json:"etag"`
		SizeBytes    *int64    `json:"size_bytes"`
		LastModified time.Time `json:"last_modified"`
		RelKey       string    `json:"rel_key"`
		DeletedAt    *string   `json:"deleted_at"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return reflowInput{}, err
	}
	if data.DeletedAt != nil {
		return reflowInput{}, fmt.Errorf("deleted objects are not supported in reflow input")
	}
	sourceSize, sourceSizeKnown, err := resolveDeclaredSize(data.SizeBytes, "size_bytes")
	if err != nil {
		return reflowInput{}, err
	}
	base, err := uri.ParseURI(data.BaseURI)
	if err != nil {
		return reflowInput{}, fmt.Errorf("invalid base_uri: %w", err)
	}
	if base.Provider != string(provider.ProviderS3) {
		return reflowInput{}, fmt.Errorf("RecordStreamSource base_uri must be an s3:// URI; %q sources use FileTreeSource or another Source form", base.Provider)
	}
	key := strings.TrimPrefix(strings.TrimSpace(data.Key), "/")
	if key == "" {
		key = strings.TrimPrefix(strings.TrimSpace(data.RelKey), "/")
	}
	if key == "" {
		return reflowInput{}, fmt.Errorf("missing key in index record")
	}
	return reflowInput{
		SourceProvider:  string(provider.ProviderS3),
		SourceBucket:    base.Bucket,
		SourceURI:       fmt.Sprintf("s3://%s/%s", base.Bucket, key),
		SourceKey:       key,
		SourceETag:      data.ETag,
		SourceSize:      sourceSize,
		SourceSizeKnown: sourceSizeKnown,
		SourceLastMod:   data.LastModified,
		RoutingClass:    "normal",
	}, nil
}

// parseRawS3ObjectLine parses an exact S3 object URI into the engine's internal
// form. form names the caller for the refusal message, since both the record
// stream's raw-URI line and a positional ObjectSource share this parser.
//
// Parsing is escape-aware: an escaped metacharacter is a literal object-key
// character, so the caller must pass the URI AS SPELLED. A canonicalized
// spelling would have lost the escapes and be reclassified here as a pattern.
func parseRawS3ObjectLine(line, form string) (reflowInput, error) {
	parsed, err := uri.ParseURI(line)
	if err != nil {
		return reflowInput{}, err
	}
	if parsed.Provider != string(provider.ProviderS3) {
		return reflowInput{}, fmt.Errorf("unsupported provider %q", parsed.Provider)
	}
	if parsed.IsPrefix() || parsed.IsPattern() {
		return reflowInput{}, fmt.Errorf("%s must be an exact object URI", form)
	}
	key := strings.TrimPrefix(strings.TrimSpace(parsed.Key), "/")
	if key == "" {
		return reflowInput{}, fmt.Errorf("missing source key")
	}
	return reflowInput{
		SourceProvider: string(provider.ProviderS3),
		SourceBucket:   parsed.Bucket,
		SourceURI:      fmt.Sprintf("s3://%s/%s", parsed.Bucket, key),
		SourceKey:      key,
		RoutingClass:   "normal",
	}, nil
}

func (in reflowInput) sourceIdentity() string {
	if in.SourceProvider == "" || in.SourceBucket == "" {
		return ""
	}
	return in.SourceProvider + ":" + in.SourceBucket
}

// record builds the per-object reflow Record for this input at the given
// destination and status. The source URI is sanitized (presigned-URL query
// material removed) before it crosses the event boundary.
func (in reflowInput) record(destURI, destKey, status string) Record {
	return Record{
		SourceURI:          sanitizeSourceURI(in.SourceURI),
		SourceBucket:       in.SourceBucket,
		SourceKey:          in.SourceKey,
		SourceETag:         SafeReceiptHandle(in.SourceETag),
		SourceSize:         in.SourceSize,
		SourceLastModified: receiptTimestamp(in.SourceLastMod),
		DestURI:            destURI,
		DestKey:            destKey,
		Status:             status,
	}
}

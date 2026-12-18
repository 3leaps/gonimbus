package indexstore

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/bmatcuk/doublestar/v4"

	"github.com/3leaps/gonimbus/pkg/match"
)

// QueryParams specifies filters for querying indexed objects.
type QueryParams struct {
	// IndexSetID limits query to a specific index set.
	// Required.
	IndexSetID string

	// Pattern is a doublestar glob pattern to match against rel_key.
	// Optional. If empty, matches all keys.
	Pattern string

	// KeyRegex is a regex pattern to match against rel_key.
	// Applied after glob pattern (if both specified).
	// Optional.
	KeyRegex string

	// MinSize filters objects >= this size in bytes.
	// Optional. Zero means no minimum.
	MinSize int64

	// MaxSize filters objects <= this size in bytes.
	// Optional. Zero means no maximum.
	MaxSize int64

	// ModifiedAfter filters objects modified after this time.
	// Optional. Zero time means no lower bound.
	ModifiedAfter time.Time

	// ModifiedBefore filters objects modified before this time.
	// Optional. Zero time means no upper bound.
	ModifiedBefore time.Time

	// StorageClasses filters objects by exact, provider-raw storage_class values.
	// Empty means no storage class filter. Values match non-null rows only.
	StorageClasses []string

	// EnrichedAfter filters objects whose head_enriched_at is at or after this time.
	// Optional. Zero time means no enrichment timestamp lower bound.
	EnrichedAfter time.Time

	// IncludeDeleted includes soft-deleted objects in results.
	// Default: false (only non-deleted objects).
	IncludeDeleted bool

	// SinceRun filters to current rows first seen or meaningfully changed after
	// a validated run boundary. This is a forward delta over latest state, not
	// historical reconstruction.
	SinceRun *SinceRunFilter

	// Limit caps the number of results returned.
	// Optional. Zero means no limit.
	Limit int

	// CanonicalTieBreak selects the canonical row for ETag groups.
	// Optional. Empty means CanonicalTieBreakMinKey.
	CanonicalTieBreak CanonicalTieBreak
}

// CanonicalTieBreak selects the canonical row for an ETag group.
type CanonicalTieBreak string

const (
	CanonicalTieBreakMinKey      CanonicalTieBreak = "min-key"
	CanonicalTieBreakMinModified CanonicalTieBreak = "min-modified"
	CanonicalTieBreakMaxModified CanonicalTieBreak = "max-modified"
)

// QueryResult holds a single object from the query.
type QueryResult struct {
	RelKey           string
	SizeBytes        int64
	LastModified     *time.Time
	ETag             string
	StorageClass     *string
	ArchiveStatus    *string
	RestoreState     *string
	RestoreExpiry    *time.Time
	ContentType      *string
	HeadEnrichedAt   *time.Time
	FirstSeenRunID   string
	FirstSeenAt      *time.Time
	LastChangedRunID string
	LastChangedAt    *time.Time
	ChangeKind       string
	DeletedAt        *time.Time
}

// SinceRunFilter is a resolved query boundary for --since-run.
type SinceRunFilter struct {
	RunID                    string
	StartedAt                time.Time
	VerifiedDescendantRunIDs []string
	SameRun                  bool
}

// ObjectDeltaBaseline records the legacy migration boundary for an index set.
type ObjectDeltaBaseline struct {
	IndexSetID        string
	BaselineRunID     string
	BaselineStartedAt time.Time
	CreatedAt         time.Time
}

const (
	QueryChangeKindAdded   = "added"
	QueryChangeKindChanged = "changed"
)

// CanonicalObjectGroup holds one ETag group after canonical selection.
type CanonicalObjectGroup struct {
	ETag       string
	Canonical  QueryResult
	Alternates []QueryResult
}

// CanonicalOutputRecord is one output record in canonical-by-ETag mode.
// Rows with empty ETag pass through as standard object records.
type CanonicalOutputRecord struct {
	Group       *CanonicalObjectGroup
	Passthrough *QueryResult
}

// CanonicalQueryStats holds summary counts for canonical-by-ETag output.
type CanonicalQueryStats struct {
	QueryStats
	CanonicalGroups int
	PassthroughRows int
	TotalRecords    int
	// AvailableRecords is the logical record count before an output limit.
	AvailableRecords int
	// AvailablePassthroughRows counts matching empty-ETag rows before an output
	// limit. Receipt framing uses it to fail closed even when a limit would have
	// hidden those rows from the returned slice.
	AvailablePassthroughRows int
	Truncated                bool
}

// QueryStats holds statistics about the query execution.
type QueryStats struct {
	// TimestampParseErrors is the count of rows with unparseable timestamps.
	// These rows are included in results but with nil timestamp fields.
	TimestampParseErrors int64
	// Examined is the number of rows actually evaluated by the reader.
	Examined int64
	// Matched is the number of examined rows that satisfied all filters.
	Matched int64
	// RowsPrefixPruned is the number of rows within verified durable segments
	// skipped by prefix pruning before row validation and filter evaluation
	// (and before full-row decode on the normal range-seek path). In a
	// fragmented fallback row group, non-matching rows are counted in both
	// RowsPrefixPruned and RowsPrefixFallback, so the two counters must not be
	// summed.
	RowsPrefixPruned int64
	// RowsPrefixFallback is the number of rows within verified durable segments
	// decoded so far (in read batches on early stop) via a full row-group
	// fallback scan when a prefix query could not use key-column range seeking
	// (for example, fragmented matching runs in a disordered row group or a
	// key-column row-count mismatch). Zero when range-seek pruning succeeded or
	// no prefix was active. Do not sum with RowsPrefixPruned.
	RowsPrefixFallback int64
	// SegmentsWalked is the number of durable segments whose row stream was
	// entered. SQLite readers leave segment counters at zero.
	SegmentsWalked int
	// SegmentsVerified is the number of durable segment digests verified before
	// any row from the segment was exposed.
	SegmentsVerified int
	// SegmentsManifestPruned is the number of durable segments skipped using
	// bounds from the already-verified manifest.
	SegmentsManifestPruned int
}

// HeadEnrichmentCandidate is an object row selected for HEAD enrichment.
type HeadEnrichmentCandidate struct {
	RelKey         string
	SizeBytes      int64
	StorageClass   *string
	HeadEnrichedAt *time.Time
}

// QueryObjects queries the objects_current table with the given filters.
//
// Pattern matching uses doublestar semantics (same as crawl).
// Results are returned in rel_key order for deterministic output.
//
// Optimization: when Pattern has a derivable prefix (e.g., "data/2025/**"),
// prefix pushdown is applied via SQL LIKE to use the primary key index.
//
// Timestamp parse failures are handled gracefully: the row is included with
// nil timestamp fields, and the count is tracked in QueryStats. Callers should
// check stats.TimestampParseErrors and warn if non-zero.
func QueryObjects(ctx context.Context, db *sql.DB, params QueryParams) ([]QueryResult, QueryStats, error) {
	var stats QueryStats

	if params.IndexSetID == "" {
		return nil, stats, fmt.Errorf("index_set_id is required")
	}
	if params.SinceRun != nil && params.IncludeDeleted {
		return nil, stats, fmt.Errorf("--include-deleted is not supported with --since-run; deletion deltas are not tracked in this index format")
	}

	// Compile regex if provided
	var keyRe *regexp.Regexp
	if params.KeyRegex != "" {
		var err error
		keyRe, err = regexp.Compile(params.KeyRegex)
		if err != nil {
			return nil, stats, fmt.Errorf("invalid key regex: %w", err)
		}
	}

	// Validate pattern if provided
	if params.Pattern != "" && !doublestar.ValidatePattern(params.Pattern) {
		return nil, stats, fmt.Errorf("invalid glob pattern: %s", params.Pattern)
	}

	// Determine if we need client-side filtering
	needsClientFilter := params.Pattern != "" || keyRe != nil

	// Build SQL query with filters that can be pushed to DB
	query := `SELECT rel_key, size_bytes, last_modified, etag, storage_class,
		       archive_status, restore_state, restore_expiry, content_type, head_enriched_at,
		       first_seen_run_id, first_seen_at, last_changed_run_id, last_changed_at,
		       deleted_at
		FROM objects_current
		WHERE index_set_id = ?`
	args := []interface{}{params.IndexSetID}

	// Deleted filter
	if !params.IncludeDeleted {
		query += ` AND deleted_at IS NULL`
	}

	// OPTIMIZATION A: Prefix pushdown for glob patterns
	// Derive literal prefix from pattern and push to SQL via LIKE
	if params.Pattern != "" {
		prefix := match.DerivePrefix(params.Pattern)
		if prefix != "" {
			// Use LIKE for prefix matching - SQLite can use indexes with LIKE 'prefix%'
			// Escape SQL LIKE wildcards in the prefix to ensure exact matching
			query += ` AND rel_key LIKE ? ESCAPE '\'`
			args = append(args, escapeLikePrefix(prefix)+"%")
		}
	}

	// Size filters (can be pushed to DB)
	if params.MinSize > 0 {
		query += ` AND size_bytes >= ?`
		args = append(args, params.MinSize)
	}
	if params.MaxSize > 0 {
		query += ` AND size_bytes <= ?`
		args = append(args, params.MaxSize)
	}

	// Date filters (can be pushed to DB)
	if !params.ModifiedAfter.IsZero() {
		query += ` AND last_modified >= ?`
		args = append(args, timeString(params.ModifiedAfter))
	}
	if !params.ModifiedBefore.IsZero() {
		query += ` AND last_modified <= ?`
		args = append(args, timeString(params.ModifiedBefore))
	}
	query = appendStorageClassFilterSQL(query, &args, params.StorageClasses)
	if !params.EnrichedAfter.IsZero() {
		query += ` AND head_enriched_at >= ?`
		args = append(args, timeString(params.EnrichedAfter))
	}
	query = appendSinceRunFilterSQL(query, &args, params.SinceRun)

	query += ` ORDER BY rel_key`

	// OPTIMIZATION D: SQL LIMIT when no client-side filtering needed
	if !needsClientFilter && params.Limit > 0 {
		query += ` LIMIT ?`
		args = append(args, params.Limit)
	}

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, stats, fmt.Errorf("query objects: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var results []QueryResult
	for rows.Next() {
		var (
			relKey           string
			sizeBytes        int64
			lastModified     sql.NullString
			etag             sql.NullString
			storageClass     sql.NullString
			archiveStatus    sql.NullString
			restoreState     sql.NullString
			restoreExpiry    sql.NullString
			contentType      sql.NullString
			headEnrichedAt   sql.NullString
			firstSeenRunID   sql.NullString
			firstSeenAt      sql.NullString
			lastChangedRunID sql.NullString
			lastChangedAt    sql.NullString
			deletedAt        sql.NullString
		)

		if err := rows.Scan(&relKey, &sizeBytes, &lastModified, &etag, &storageClass,
			&archiveStatus, &restoreState, &restoreExpiry, &contentType, &headEnrichedAt,
			&firstSeenRunID, &firstSeenAt, &lastChangedRunID, &lastChangedAt, &deletedAt); err != nil {
			return nil, stats, fmt.Errorf("scan row: %w", err)
		}
		stats.Examined++

		// Apply glob pattern filter (client-side, after prefix pushdown)
		if params.Pattern != "" {
			matched, err := doublestar.Match(params.Pattern, relKey)
			if err != nil {
				return nil, stats, fmt.Errorf("match pattern: %w", err)
			}
			if !matched {
				continue
			}
		}

		// Apply regex filter (client-side)
		if keyRe != nil && !keyRe.MatchString(relKey) {
			continue
		}

		result := QueryResult{
			RelKey:    relKey,
			SizeBytes: sizeBytes,
		}

		// Parse timestamps - warn+skip on failure (don't fail the query)
		// This handles varied timestamp formats from different providers gracefully.
		if lastModified.Valid {
			if t, err := parseTimestamp(lastModified.String); err == nil {
				result.LastModified = &t
			} else {
				stats.TimestampParseErrors++
			}
		}

		if etag.Valid {
			result.ETag = etag.String
		}
		result.StorageClass = nullStringPtr(storageClass)
		result.ArchiveStatus = nullStringPtr(archiveStatus)
		result.RestoreState = nullStringPtr(restoreState)
		result.ContentType = nullStringPtr(contentType)
		if restoreExpiry.Valid {
			if t, err := parseTimestamp(restoreExpiry.String); err == nil {
				result.RestoreExpiry = &t
			} else {
				stats.TimestampParseErrors++
			}
		}
		if headEnrichedAt.Valid {
			if t, err := parseTimestamp(headEnrichedAt.String); err == nil {
				result.HeadEnrichedAt = &t
			} else {
				stats.TimestampParseErrors++
			}
		}
		if firstSeenRunID.Valid {
			result.FirstSeenRunID = firstSeenRunID.String
		}
		if firstSeenAt.Valid {
			if t, err := parseTimestamp(firstSeenAt.String); err == nil {
				result.FirstSeenAt = &t
			} else {
				stats.TimestampParseErrors++
			}
		}
		if lastChangedRunID.Valid {
			result.LastChangedRunID = lastChangedRunID.String
		}
		if lastChangedAt.Valid {
			if t, err := parseTimestamp(lastChangedAt.String); err == nil {
				result.LastChangedAt = &t
			} else {
				stats.TimestampParseErrors++
			}
		}
		result.ChangeKind = queryChangeKind(result, params.SinceRun)

		if deletedAt.Valid {
			if t, err := parseTimestamp(deletedAt.String); err == nil {
				result.DeletedAt = &t
			} else {
				stats.TimestampParseErrors++
			}
		}

		results = append(results, result)
		stats.Matched++

		// Apply limit after all client-side filters
		if params.Limit > 0 && len(results) >= params.Limit {
			break
		}
	}

	if err := rows.Err(); err != nil {
		return nil, stats, fmt.Errorf("iterate rows: %w", err)
	}

	return results, stats, nil
}

// QueryHeadEnrichmentCandidates returns post-filter rows that are eligible for
// HEAD enrichment. Storage class, size, deleted, glob, and regex semantics match
// QueryObjects; rows are returned in rel_key order.
func QueryHeadEnrichmentCandidates(ctx context.Context, db *sql.DB, params QueryParams) ([]HeadEnrichmentCandidate, QueryStats, error) {
	var stats QueryStats
	if params.IndexSetID == "" {
		return nil, stats, fmt.Errorf("index_set_id is required")
	}
	if params.SinceRun != nil && params.IncludeDeleted {
		return nil, stats, fmt.Errorf("--include-deleted is not supported with --since-run; deletion deltas are not tracked in this index format")
	}

	var keyRe *regexp.Regexp
	if params.KeyRegex != "" {
		var err error
		keyRe, err = regexp.Compile(params.KeyRegex)
		if err != nil {
			return nil, stats, fmt.Errorf("invalid key regex: %w", err)
		}
	}
	if params.Pattern != "" && !doublestar.ValidatePattern(params.Pattern) {
		return nil, stats, fmt.Errorf("invalid glob pattern: %s", params.Pattern)
	}

	query := `SELECT rel_key, size_bytes, storage_class, head_enriched_at
		FROM objects_current
		WHERE index_set_id = ?`
	args := []interface{}{params.IndexSetID}

	if !params.IncludeDeleted {
		query += ` AND deleted_at IS NULL`
	}
	if params.Pattern != "" {
		prefix := match.DerivePrefix(params.Pattern)
		if prefix != "" {
			query += ` AND rel_key LIKE ? ESCAPE '\'`
			args = append(args, escapeLikePrefix(prefix)+"%")
		}
	}
	if params.MinSize > 0 {
		query += ` AND size_bytes >= ?`
		args = append(args, params.MinSize)
	}
	if params.MaxSize > 0 {
		query += ` AND size_bytes <= ?`
		args = append(args, params.MaxSize)
	}
	query = appendStorageClassFilterSQL(query, &args, params.StorageClasses)
	query = appendSinceRunFilterSQL(query, &args, params.SinceRun)
	query += ` ORDER BY rel_key`

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, stats, fmt.Errorf("query head enrichment candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var candidates []HeadEnrichmentCandidate
	for rows.Next() {
		var (
			relKey         string
			sizeBytes      int64
			storageClass   sql.NullString
			headEnrichedAt sql.NullString
		)
		if err := rows.Scan(&relKey, &sizeBytes, &storageClass, &headEnrichedAt); err != nil {
			return nil, stats, fmt.Errorf("scan candidate: %w", err)
		}
		if params.Pattern != "" {
			matched, err := doublestar.Match(params.Pattern, relKey)
			if err != nil {
				return nil, stats, fmt.Errorf("match pattern: %w", err)
			}
			if !matched {
				continue
			}
		}
		if keyRe != nil && !keyRe.MatchString(relKey) {
			continue
		}
		candidate := HeadEnrichmentCandidate{
			RelKey:       relKey,
			SizeBytes:    sizeBytes,
			StorageClass: nullStringPtr(storageClass),
		}
		if headEnrichedAt.Valid {
			if t, err := parseTimestamp(headEnrichedAt.String); err == nil {
				candidate.HeadEnrichedAt = &t
			} else {
				stats.TimestampParseErrors++
			}
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, stats, fmt.Errorf("iterate candidates: %w", err)
	}
	return candidates, stats, nil
}

// QueryCanonicalObjects returns canonical-by-ETag output over the same filtered
// row set as QueryObjects. Existing filters are applied before ETag grouping.
func QueryCanonicalObjects(ctx context.Context, db *sql.DB, params QueryParams) ([]CanonicalOutputRecord, CanonicalQueryStats, error) {
	rule := params.CanonicalTieBreak
	if rule == "" {
		rule = CanonicalTieBreakMinKey
	}
	if err := validateCanonicalTieBreak(rule); err != nil {
		return nil, CanonicalQueryStats{}, err
	}

	filterParams := params
	filterParams.Limit = 0
	results, queryStats, err := QueryObjects(ctx, db, filterParams)
	if err != nil {
		return nil, CanonicalQueryStats{}, err
	}

	groups := map[string][]QueryResult{}
	outputs := make([]CanonicalOutputRecord, 0, len(results))
	for _, result := range results {
		if strings.TrimSpace(result.ETag) == "" {
			r := result
			outputs = append(outputs, CanonicalOutputRecord{Passthrough: &r})
			continue
		}
		groups[result.ETag] = append(groups[result.ETag], result)
	}

	for etag, members := range groups {
		group := makeCanonicalObjectGroup(etag, members, rule)
		outputs = append(outputs, CanonicalOutputRecord{Group: &group})
	}

	sort.SliceStable(outputs, func(i, j int) bool {
		return canonicalOutputRelKey(outputs[i]) < canonicalOutputRelKey(outputs[j])
	})

	availableRecords := len(outputs)
	availablePassthroughRows := countCanonicalPassthroughs(outputs)
	if params.Limit > 0 && len(outputs) > params.Limit {
		outputs = outputs[:params.Limit]
	}

	stats := CanonicalQueryStats{
		QueryStats:               queryStats,
		CanonicalGroups:          0,
		PassthroughRows:          0,
		TotalRecords:             len(outputs),
		AvailableRecords:         availableRecords,
		AvailablePassthroughRows: availablePassthroughRows,
		Truncated:                len(outputs) < availableRecords,
	}
	for _, output := range outputs {
		if output.Group != nil {
			stats.CanonicalGroups++
		}
		if output.Passthrough != nil {
			stats.PassthroughRows++
		}
	}

	return outputs, stats, nil
}

func countCanonicalPassthroughs(outputs []CanonicalOutputRecord) int {
	count := 0
	for _, output := range outputs {
		if output.Passthrough != nil {
			count++
		}
	}
	return count
}

func validateCanonicalTieBreak(rule CanonicalTieBreak) error {
	switch rule {
	case CanonicalTieBreakMinKey, CanonicalTieBreakMinModified, CanonicalTieBreakMaxModified:
		return nil
	default:
		return fmt.Errorf("canonical_tie_break %q is not supported; available values: %s, %s, %s", rule, CanonicalTieBreakMinKey, CanonicalTieBreakMinModified, CanonicalTieBreakMaxModified)
	}
}

func makeCanonicalObjectGroup(etag string, members []QueryResult, rule CanonicalTieBreak) CanonicalObjectGroup {
	sorted := append([]QueryResult(nil), members...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return compareCanonicalCandidates(sorted[i], sorted[j], rule) < 0
	})

	group := CanonicalObjectGroup{
		ETag:      etag,
		Canonical: sorted[0],
	}
	if len(sorted) > 1 {
		group.Alternates = append(group.Alternates, sorted[1:]...)
		sort.SliceStable(group.Alternates, func(i, j int) bool {
			return group.Alternates[i].RelKey < group.Alternates[j].RelKey
		})
	}
	return group
}

func compareCanonicalCandidates(a QueryResult, b QueryResult, rule CanonicalTieBreak) int {
	switch rule {
	case CanonicalTieBreakMinModified:
		if cmp := compareOptionalTimeAsc(a.LastModified, b.LastModified); cmp != 0 {
			return cmp
		}
	case CanonicalTieBreakMaxModified:
		if cmp := compareOptionalTimeDesc(a.LastModified, b.LastModified); cmp != 0 {
			return cmp
		}
	}
	return strings.Compare(a.RelKey, b.RelKey)
}

func compareOptionalTimeAsc(a *time.Time, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	case a.Before(*b):
		return -1
	case a.After(*b):
		return 1
	default:
		return 0
	}
}

func compareOptionalTimeDesc(a *time.Time, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	case a.After(*b):
		return -1
	case a.Before(*b):
		return 1
	default:
		return 0
	}
}

func canonicalOutputRelKey(output CanonicalOutputRecord) string {
	if output.Group != nil {
		return output.Group.Canonical.RelKey
	}
	if output.Passthrough != nil {
		return output.Passthrough.RelKey
	}
	return ""
}

// ListObjectsForRun returns active objects whose latest observation belongs to
// the requested completed run. Results are ordered by rel_key for deterministic
// post-pass consumers.
func ListObjectsForRun(ctx context.Context, db *sql.DB, indexSetID, runID string) ([]ObjectRow, error) {
	if strings.TrimSpace(indexSetID) == "" {
		return nil, fmt.Errorf("index_set_id is required")
	}
	if strings.TrimSpace(runID) == "" {
		return nil, fmt.Errorf("run_id is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rows, err := db.QueryContext(ctx,
		`SELECT index_set_id, rel_key, size_bytes, last_modified, etag, storage_class,
		        last_seen_run_id, last_seen_at, deleted_at
		 FROM objects_current
		 WHERE index_set_id = ? AND last_seen_run_id = ? AND deleted_at IS NULL
		 ORDER BY rel_key`,
		indexSetID, runID)
	if err != nil {
		return nil, fmt.Errorf("list objects for run: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []ObjectRow
	for rows.Next() {
		var obj ObjectRow
		var lastModifiedRaw any
		var storageClass sql.NullString
		var lastSeenAtRaw any
		var deletedAtRaw any
		if err := rows.Scan(
			&obj.IndexSetID, &obj.RelKey, &obj.SizeBytes, &lastModifiedRaw,
			&obj.ETag, &storageClass, &obj.LastSeenRunID, &lastSeenAtRaw, &deletedAtRaw,
		); err != nil {
			return nil, fmt.Errorf("scan object for run: %w", err)
		}
		lastModified, err := parseOptionalDBTime(lastModifiedRaw)
		if err != nil {
			return nil, fmt.Errorf("parse last_modified: %w", err)
		}
		obj.LastModified = lastModified
		obj.StorageClass = nullStringPtr(storageClass)
		lastSeenAt, err := parseDBTimeValue(lastSeenAtRaw)
		if err != nil {
			return nil, fmt.Errorf("parse last_seen_at: %w", err)
		}
		obj.LastSeenAt = lastSeenAt
		deletedAt, err := parseOptionalDBTime(deletedAtRaw)
		if err != nil {
			return nil, fmt.Errorf("parse deleted_at: %w", err)
		}
		obj.DeletedAt = deletedAt
		out = append(out, obj)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate objects for run: %w", err)
	}
	return out, nil
}

// QueryObjectCount counts objects matching the query without materializing results.
//
// This is optimized for --count scenarios:
// - When no Pattern/KeyRegex: uses COUNT(*) at DB level (fast)
// - Otherwise: streams rows and counts matches (constant memory)
//
// Optimization: prefix pushdown is applied when Pattern has a derivable prefix.
func QueryObjectCount(ctx context.Context, db *sql.DB, params QueryParams) (int64, error) {
	if params.IndexSetID == "" {
		return 0, fmt.Errorf("index_set_id is required")
	}
	if params.SinceRun != nil && params.IncludeDeleted {
		return 0, fmt.Errorf("--include-deleted is not supported with --since-run; deletion deltas are not tracked in this index format")
	}

	// Compile regex if provided
	var keyRe *regexp.Regexp
	if params.KeyRegex != "" {
		var err error
		keyRe, err = regexp.Compile(params.KeyRegex)
		if err != nil {
			return 0, fmt.Errorf("invalid key regex: %w", err)
		}
	}

	// Validate pattern if provided
	if params.Pattern != "" && !doublestar.ValidatePattern(params.Pattern) {
		return 0, fmt.Errorf("invalid glob pattern: %s", params.Pattern)
	}

	// Fast path: no client-side filtering needed, use COUNT(*)
	if params.Pattern == "" && keyRe == nil {
		return queryCountFast(ctx, db, params)
	}

	// Slow path: stream rows and count matches
	return queryCountStreaming(ctx, db, params, keyRe)
}

// queryCountFast uses COUNT(*) when no client-side filtering is needed.
// Note: Limit is ignored for count queries (count returns total matches).
func queryCountFast(ctx context.Context, db *sql.DB, params QueryParams) (int64, error) {
	query := `SELECT COUNT(*) FROM objects_current WHERE index_set_id = ?`
	args := []interface{}{params.IndexSetID}

	if !params.IncludeDeleted {
		query += ` AND deleted_at IS NULL`
	}
	if params.MinSize > 0 {
		query += ` AND size_bytes >= ?`
		args = append(args, params.MinSize)
	}
	if params.MaxSize > 0 {
		query += ` AND size_bytes <= ?`
		args = append(args, params.MaxSize)
	}
	if !params.ModifiedAfter.IsZero() {
		query += ` AND last_modified >= ?`
		args = append(args, timeString(params.ModifiedAfter))
	}
	if !params.ModifiedBefore.IsZero() {
		query += ` AND last_modified <= ?`
		args = append(args, timeString(params.ModifiedBefore))
	}
	query = appendStorageClassFilterSQL(query, &args, params.StorageClasses)
	if !params.EnrichedAfter.IsZero() {
		query += ` AND head_enriched_at >= ?`
		args = append(args, timeString(params.EnrichedAfter))
	}
	query = appendSinceRunFilterSQL(query, &args, params.SinceRun)

	var count int64
	if err := db.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count objects: %w", err)
	}

	return count, nil
}

// queryCountStreaming counts matches by streaming rows (constant memory).
func queryCountStreaming(ctx context.Context, db *sql.DB, params QueryParams, keyRe *regexp.Regexp) (int64, error) {
	// Only select rel_key - we don't need other columns for counting
	query := `SELECT rel_key FROM objects_current WHERE index_set_id = ?`
	args := []interface{}{params.IndexSetID}

	if !params.IncludeDeleted {
		query += ` AND deleted_at IS NULL`
	}

	// Prefix pushdown for glob patterns
	if params.Pattern != "" {
		prefix := match.DerivePrefix(params.Pattern)
		if prefix != "" {
			// Escape SQL LIKE wildcards in the prefix
			query += ` AND rel_key LIKE ? ESCAPE '\'`
			args = append(args, escapeLikePrefix(prefix)+"%")
		}
	}

	if params.MinSize > 0 {
		query += ` AND size_bytes >= ?`
		args = append(args, params.MinSize)
	}
	if params.MaxSize > 0 {
		query += ` AND size_bytes <= ?`
		args = append(args, params.MaxSize)
	}
	if !params.ModifiedAfter.IsZero() {
		query += ` AND last_modified >= ?`
		args = append(args, timeString(params.ModifiedAfter))
	}
	if !params.ModifiedBefore.IsZero() {
		query += ` AND last_modified <= ?`
		args = append(args, timeString(params.ModifiedBefore))
	}
	query = appendStorageClassFilterSQL(query, &args, params.StorageClasses)
	if !params.EnrichedAfter.IsZero() {
		query += ` AND head_enriched_at >= ?`
		args = append(args, timeString(params.EnrichedAfter))
	}
	query = appendSinceRunFilterSQL(query, &args, params.SinceRun)

	// No ORDER BY for counting - unnecessary overhead at scale

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("query objects: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var count int64
	for rows.Next() {
		var relKey string
		if err := rows.Scan(&relKey); err != nil {
			return 0, fmt.Errorf("scan row: %w", err)
		}

		// Apply glob pattern filter
		if params.Pattern != "" {
			matched, err := doublestar.Match(params.Pattern, relKey)
			if err != nil {
				return 0, fmt.Errorf("match pattern: %w", err)
			}
			if !matched {
				continue
			}
		}

		// Apply regex filter
		if keyRe != nil && !keyRe.MatchString(relKey) {
			continue
		}

		count++
		// Note: Limit is ignored for count queries (count returns total matches)
	}

	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate rows: %w", err)
	}

	return count, nil
}

// escapeLikePrefix escapes SQL LIKE wildcard characters in a prefix string.
// This ensures that literal %, _, and \ characters in object keys are matched exactly.
// Uses backslash as the escape character (requires ESCAPE '\' in the LIKE clause).
func escapeLikePrefix(s string) string {
	// Order matters: escape backslash first, then the wildcards
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

func appendStorageClassFilterSQL(query string, args *[]interface{}, values []string) string {
	filterValues := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		filterValues = append(filterValues, value)
	}
	if len(filterValues) == 0 {
		return query
	}

	placeholders := strings.TrimRight(strings.Repeat("?,", len(filterValues)), ",")
	query += ` AND storage_class IN (` + placeholders + `)`
	for _, value := range filterValues {
		*args = append(*args, value)
	}
	return query
}

func appendSinceRunFilterSQL(query string, args *[]interface{}, filter *SinceRunFilter) string {
	if filter == nil {
		return query
	}
	boundary := timeString(filter.StartedAt)
	query += ` AND (
		EXISTS (
			SELECT 1 FROM index_runs first_seen_run
			WHERE first_seen_run.run_id = objects_current.first_seen_run_id
			  AND first_seen_run.index_set_id = objects_current.index_set_id
			  AND first_seen_run.started_at > ?
		)
		OR EXISTS (
			SELECT 1 FROM index_runs last_changed_run
			WHERE last_changed_run.run_id = objects_current.last_changed_run_id
			  AND last_changed_run.index_set_id = objects_current.index_set_id
			  AND last_changed_run.started_at > ?
		)
	)`
	*args = append(*args, boundary, boundary)
	return query
}

func queryChangeKind(result QueryResult, filter *SinceRunFilter) string {
	if filter == nil {
		return ""
	}
	if result.FirstSeenAt != nil && result.FirstSeenAt.After(filter.StartedAt) {
		return QueryChangeKindAdded
	}
	if result.LastChangedAt != nil && result.LastChangedAt.After(filter.StartedAt) {
		return QueryChangeKindChanged
	}
	return ""
}

// ResolveSinceRunFilter validates a --since-run boundary for an index set and
// returns the timestamp-resolved filter used by all query paths.
func ResolveSinceRunFilter(ctx context.Context, db *sql.DB, indexSetID, runID string) (*SinceRunFilter, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	indexSetID = strings.TrimSpace(indexSetID)
	runID = strings.TrimSpace(runID)
	if indexSetID == "" {
		return nil, fmt.Errorf("index_set_id is required")
	}
	if runID == "" {
		return nil, fmt.Errorf("run_id is required")
	}

	run, err := GetIndexRun(ctx, db, runID)
	if err != nil {
		return nil, err
	}
	if run.IndexSetID != indexSetID {
		return nil, fmt.Errorf("run %s belongs to index set %s, not %s", runID, run.IndexSetID, indexSetID)
	}
	if run.Status != RunStatusSuccess {
		return nil, fmt.Errorf("run %s has status %s; --since-run requires a successful boundary run", runID, run.Status)
	}
	baseline, err := GetObjectDeltaBaseline(ctx, db, indexSetID)
	if err != nil {
		return nil, err
	}
	if baseline != nil && run.StartedAt.Before(baseline.BaselineStartedAt) {
		return nil, fmt.Errorf("run %s predates object delta tracking baseline %s; added/changed classification is precise only for runs at or after the baseline", runID, baseline.BaselineRunID)
	}
	return &SinceRunFilter{RunID: run.RunID, StartedAt: run.StartedAt}, nil
}

// GetObjectDeltaBaseline returns the legacy migration baseline for an index set.
// A nil baseline means the index set was created with delta tracking available.
func GetObjectDeltaBaseline(ctx context.Context, db *sql.DB, indexSetID string) (*ObjectDeltaBaseline, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var baseline ObjectDeltaBaseline
	var baselineStartedAtRaw any
	var createdAtRaw any
	err := db.QueryRowContext(ctx, `
		SELECT index_set_id, baseline_run_id, baseline_started_at, created_at
		FROM object_delta_baselines
		WHERE index_set_id = ?`, indexSetID).Scan(
		&baseline.IndexSetID, &baseline.BaselineRunID, &baselineStartedAtRaw, &createdAtRaw,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get object delta baseline: %w", err)
	}
	baselineStartedAt, err := parseDBTimeValue(baselineStartedAtRaw)
	if err != nil {
		return nil, fmt.Errorf("parse baseline_started_at: %w", err)
	}
	createdAt, err := parseDBTimeValue(createdAtRaw)
	if err != nil {
		return nil, fmt.Errorf("parse baseline created_at: %w", err)
	}
	baseline.BaselineStartedAt = baselineStartedAt
	baseline.CreatedAt = createdAt
	return &baseline, nil
}

// parseTimestamp parses a timestamp string with RFC3339Nano fallback.
// Returns error on parse failure to surface data quality issues.
func parseTimestamp(s string) (time.Time, error) {
	parsed, err := parseDBTimeString(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp format: %q", s)
	}
	return parsed, nil
}

// GetIndexSetByBaseURI finds an IndexSet by its base_uri.
//
// If multiple index sets exist for the same base_uri (different build params),
// returns the most recently created one.
// Returns nil if no matching index set is found.
func GetIndexSetByBaseURI(ctx context.Context, db *sql.DB, baseURI string) (*IndexSet, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var is IndexSet
	var (
		storageProvider sql.NullString
		cloudProvider   sql.NullString
		regionKind      sql.NullString
		region          sql.NullString
		endpoint        sql.NullString
		endpointHost    sql.NullString
	)

	var createdAtRaw any
	err := db.QueryRowContext(ctx, `
		SELECT index_set_id, base_uri, provider, storage_provider,
		       cloud_provider, region_kind, region, endpoint, endpoint_host,
		       index_build_hash, created_at
		FROM index_sets
		WHERE base_uri = ?
		ORDER BY created_at DESC
		LIMIT 1
	`, baseURI).Scan(
		&is.IndexSetID, &is.BaseURI, &is.Provider,
		&storageProvider, &cloudProvider, &regionKind,
		&region, &endpoint, &endpointHost,
		&is.IndexBuildHash, &createdAtRaw,
	)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query index set by base_uri: %w", err)
	}

	createdAt, err := parseDBTimeValue(createdAtRaw)
	if err != nil {
		return nil, fmt.Errorf("parse created_at: %w", err)
	}
	is.CreatedAt = createdAt

	// Transfer nullable values
	if storageProvider.Valid {
		is.StorageProvider = storageProvider.String
	}
	if cloudProvider.Valid {
		is.CloudProvider = cloudProvider.String
	}
	if regionKind.Valid {
		is.RegionKind = regionKind.String
	}
	if region.Valid {
		is.Region = region.String
	}
	if endpoint.Valid {
		is.Endpoint = endpoint.String
	}
	if endpointHost.Valid {
		is.EndpointHost = endpointHost.String
	}

	return &is, nil
}

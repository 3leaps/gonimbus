package probe

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func boolPtr(v bool) *bool { return &v }
func intPtr(v int) *int    { return &v }

// runDelimitedStreamLoop mirrors internal/cmd/content_probe.go's until_resolved
// loop for delimited and mixed-extractor tests, passing the prospective
// termination reason at readLimit just like content_probe.go.
func runDelimitedStreamLoop(p *Prober, data []byte, chunkBytes, maxBytes int, initialVars map[string]string) (referenceRunOutcome, streamStats) {
	readLimit := maxBytes
	exhaustsObject := false
	if len(data) == 0 {
		readLimit = 0
		exhaustsObject = true
	} else if len(data) <= readLimit {
		readLimit = len(data)
		exhaustsObject = true
	}

	session := p.NewStreamSession(initialVars)
	defer session.Close()

	var (
		bytesRead    int64
		lastErr      error
		lastProbeRes *Result
		snapshots    []probeSnapshot
	)
	termination := TerminationStreamExhausted

	for start := 0; start < readLimit; {
		end := start + chunkBytes
		if end > readLimit {
			end = readLimit
		}
		chunk := data[start:end]
		if len(chunk) == 0 {
			termination = TerminationStreamExhausted
			break
		}
		bytesRead += int64(len(chunk))
		atReadLimit := int(bytesRead) >= readLimit
		chunkTerm := ""
		if atReadLimit {
			if exhaustsObject {
				chunkTerm = TerminationStreamExhausted
			} else {
				chunkTerm = TerminationMaxBytesReached
			}
		}

		res, err := session.FeedChunk(chunk, bytesRead, chunkTerm, atReadLimit, func(err error) bool {
			return !atReadLimit && isIncompleteTestErr(err)
		})
		if !atReadLimit {
			snapshots = append(snapshots, probeSnapshot{bytesRead: bytesRead, res: cloneResult(res), err: err})
		}
		if err != nil {
			lastErr = err
			if isIncompleteTestErr(err) && atReadLimit && !exhaustsObject {
				termination = TerminationMaxBytesReached
			} else {
				termination = TerminationParseError
			}
			break
		}
		lastProbeRes = res
		if p.RequiredResolvedForTermination(res) {
			res.Audit.TerminationReason = TerminationAllRequiredResolved
			FinalizeAuditForTermination(&res.Audit)
			return referenceRunOutcome{
				snapshots:   snapshots,
				finalRes:    res,
				termination: TerminationAllRequiredResolved,
				bytesRead:   bytesRead,
			}, session.statsSnapshot()
		}
		if atReadLimit {
			if exhaustsObject {
				termination = TerminationStreamExhausted
			} else {
				termination = TerminationMaxBytesReached
			}
			break
		}
		start += len(chunk)
	}

	if termination != TerminationParseError && int(bytesRead) >= maxBytes && !exhaustsObject {
		termination = TerminationMaxBytesReached
	}
	res, err := session.Finalize(bytesRead, termination)
	if err != nil {
		if termination != TerminationMaxBytesReached && termination != TerminationParseError && isIncompleteTestErr(err) {
			termination = TerminationParseError
		}
		if lastProbeRes != nil {
			res = lastProbeRes
			res.Audit.BytesRead = bytesRead
		} else {
			res = p.UnresolvedResult(bytesRead, termination)
		}
		lastErr = err
	}
	res.Audit.TerminationReason = termination
	FinalizeAuditForTermination(&res.Audit)
	return referenceRunOutcome{
		snapshots:   snapshots,
		finalRes:    res,
		finalErr:    lastErr,
		termination: termination,
		bytesRead:   bytesRead,
	}, session.statsSnapshot()
}

func TestDelimitedConfigValidation(t *testing.T) {
	validCases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "default comma with column",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Column: "record_id"}},
			},
		},
		{
			name: "tab alias",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "tab", Column: "record_id"}},
			},
		},
		{
			name: "literal tab",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "\t", Column: "record_id"}},
			},
		},
		{
			name: "pipe delimiter",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "|", Column: "record_id"}},
			},
		},
		{
			name: "space delimiter",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: " ", Column: "record_id"}},
			},
		},
		{
			name: "unicode single rune delimiter",
			cfg: Config{
				Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "§", Column: "record_id"}},
			},
		},
		{
			name: "headerless with column_index and skip_lines",
			cfg: Config{
				Extract: []ExtractorConfig{{
					Name:        "id",
					Type:        "delimited",
					HasHeader:   boolPtr(false),
					SkipLines:   2,
					ColumnIndex: intPtr(0),
				}},
			},
		},
		{
			name: "large skip_lines and data_row uncapped",
			cfg: Config{
				Extract: []ExtractorConfig{{
					Name:        "id",
					Type:        "delimited",
					SkipLines:   5000,
					DataRow:     5000,
					ColumnIndex: intPtr(1),
				}},
			},
		},
		{
			name: "until_resolved mode supported",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "64KB", ChunkBytes: "4KB"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "delimited", Column: "record_id", Required: true}},
			},
		},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			cfg := tc.cfg
			require.NoError(t, cfg.Validate())
			_, err := New(cfg)
			require.NoError(t, err)
		})
	}

	invalidCases := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name:    "csv alias rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "csv", Column: "record_id"}}},
			wantErr: "is not supported",
		},
		{
			name:    "tsv alias rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "tsv", Column: "record_id"}}},
			wantErr: "is not supported",
		},
		{
			name:    "multi-rune delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "||", Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "newline delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "\n", Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "carriage return delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "\r", Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "quote delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: `"`, Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "nul delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "\x00", Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "invalid utf8 delimiter rejected",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Delimiter: "\xff", Column: "record_id"}}},
			wantErr: "delimiter invalid",
		},
		{
			name:    "neither column nor column_index",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited"}}},
			wantErr: "requires column or column_index",
		},
		{
			name:    "both column and column_index",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", Column: "a", ColumnIndex: intPtr(0)}}},
			wantErr: "must set exactly one of column or column_index",
		},
		{
			name:    "column with has_header false",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", HasHeader: boolPtr(false), Column: "a"}}},
			wantErr: "column requires has_header=true",
		},
		{
			name:    "negative column_index",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", ColumnIndex: intPtr(-1)}}},
			wantErr: "column_index must be >= 0",
		},
		{
			name:    "negative skip_lines",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", SkipLines: -1, Column: "a"}}},
			wantErr: "skip_lines must be >= 0",
		},
		{
			name:    "negative data_row",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", DataRow: -1, Column: "a"}}},
			wantErr: "data_row must be >= 0",
		},
		{
			name:    "header_match and skip_lines mutually exclusive",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", SkipLines: 1, HeaderMatch: "^id,", Column: "id"}}},
			wantErr: "cannot set both header_match and skip_lines",
		},
		{
			name:    "header_match invalid regex",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", HeaderMatch: "[unclosed", Column: "id"}}},
			wantErr: "header_match invalid",
		},
		{
			name:    "header_match with has_header false",
			cfg:     Config{Extract: []ExtractorConfig{{Name: "id", Type: "delimited", HasHeader: boolPtr(false), HeaderMatch: "^id,", ColumnIndex: intPtr(0)}}},
			wantErr: "header_match requires has_header=true",
		},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestDelimitedCorpusAndDifferential(t *testing.T) {
	utf8BOM := []byte{0xEF, 0xBB, 0xBF}

	cases := []struct {
		name        string
		cfg         Config
		data        []byte
		chunkBytes  int
		wantVars    map[string]string
		wantTerm    string
		wantParseEr string
	}{
		{
			name: "csv basic LF",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_code", Required: true},
					{Name: "dt", Type: "delimited", Column: "report_date", Required: true},
				},
			},
			data:       []byte("site_code,report_date,amount\nWEST-01,2026-04-10,42.50\nEAST-02,2026-04-11,19.00\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"site": "WEST-01", "dt": "2026-04-10"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "csv CRLF line endings",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "13"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_code", Required: true},
					{Name: "dt", Type: "delimited", Column: "report_date", Required: true},
				},
			},
			data:       []byte("site_code,report_date,amount\r\nNORTH-09,2026-05-01,10.00\r\n"),
			chunkBytes: 13,
			wantVars:   map[string]string{"site": "NORTH-09", "dt": "2026-05-01"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "tsv with tab alias",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "region", Type: "delimited", Delimiter: "tab", Column: "region", Required: true},
					{Name: "batch", Type: "delimited", Delimiter: "tab", Column: "batch_id", Required: true},
				},
			},
			data:       []byte("region\tbatch_id\tcount\nemea\tB-9001\t12\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"region": "emea", "batch": "B-9001"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "tsv with literal tab",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "region", Type: "delimited", Delimiter: "\t", Column: "region", Required: true},
				},
			},
			data:       []byte("region\tbatch_id\napac\tB-9002\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"region": "apac"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "custom pipe delimiter",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "code", Type: "delimited", Delimiter: "|", Column: "code", Required: true},
				},
			},
			data:       []byte("code|label|status\nPX-77|Alpha|ok\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"code": "PX-77"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "custom semicolon delimiter",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "code", Type: "delimited", Delimiter: ";", Column: "code", Required: true},
				},
			},
			data:       []byte("code;label;status\nSC-88;Beta;ok\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"code": "SC-88"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "utf8 BOM stripped on column 0 header",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "2"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "delimited", Column: "site_id", Required: true},
				},
			},
			data:       append(append([]byte(nil), utf8BOM...), []byte("site_id,date\nS-100,2026-06-01\n")...),
			chunkBytes: 2,
			wantVars:   map[string]string{"id": "S-100"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "utf8 BOM stripped on headerless column 0",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "2"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "delimited", HasHeader: boolPtr(false), ColumnIndex: intPtr(0), Required: true},
				},
			},
			data:       append(append([]byte(nil), utf8BOM...), []byte("VAL-0,VAL-1\n")...),
			chunkBytes: 2,
			wantVars:   map[string]string{"id": "VAL-0"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "rfc4180 quoted fields with embedded delimiter escaped quotes and multiline spanning chunks",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "11"},
				Extract: []ExtractorConfig{
					{Name: "desc", Type: "delimited", Column: "description", Required: true},
					{Name: "code", Type: "delimited", Column: "code", Required: true},
				},
			},
			data:       []byte("id,description,code\n1,\"hello, \"\"world\"\"\nline two\",C-42\n"),
			chunkBytes: 11,
			wantVars:   map[string]string{"desc": "hello, \"world\"\nline two", "code": "C-42"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "skip_lines preamble with non-CSV banners",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "12"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", SkipLines: 2, Column: "site_id", Required: true},
				},
			},
			data:       []byte("# Generated export \"unbalanced quote banner\n# Date: 2026-07-01\nsite_id,val\nSITE-7,99\n"),
			chunkBytes: 12,
			wantVars:   map[string]string{"site": "SITE-7"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "header_match preamble discovery",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "10"},
				Extract: []ExtractorConfig{
					{Name: "acct", Type: "delimited", HeaderMatch: `^account_id,`, Column: "account_id", Required: true},
					{Name: "dt", Type: "delimited", HeaderMatch: `^account_id,`, Column: "posted_date", Required: true},
				},
			},
			data:       []byte("Report Title\nGenerated: 2026-08-01\n---\naccount_id,posted_date,total\nACC-55,2026-08-01,100\n"),
			chunkBytes: 10,
			wantVars:   map[string]string{"acct": "ACC-55", "dt": "2026-08-01"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "headerless mode with column_index and data_row",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "8"},
				Extract: []ExtractorConfig{
					{Name: "second_row_col1", Type: "delimited", HasHeader: boolPtr(false), ColumnIndex: intPtr(1), DataRow: 1, Required: true},
				},
			},
			data:       []byte("r0c0,r0c1\nr1c0,r1c1\nr2c0,r2c1\n"),
			chunkBytes: 8,
			wantVars:   map[string]string{"second_row_col1": "r1c1"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "case_insensitive true matches mixed case header",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_id", CaseInsensitive: true, Required: true},
				},
			},
			data:       []byte("Site_ID,Value\nS-202,ok\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"site": "S-202"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "case_sensitive default does not match different case header",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_id", Required: true, OnMissing: OnMissingQuarantine},
				},
			},
			data:       []byte("Site_ID,Value\nS-202,ok\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{},
			wantTerm:   TerminationStreamExhausted,
		},
		{
			name: "duplicate unrequested headers ignored",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_id", Required: true},
				},
			},
			data:       []byte("notes,site_id,notes\na,S-303,b\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"site": "S-303"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "blank lines skipped natively while comma-only record counts as data_row 0",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "row0", Type: "delimited", Column: "site_id", DataRow: 0, Required: false},
					{Name: "row1", Type: "delimited", Column: "site_id", DataRow: 1, Required: true},
				},
			},
			data:       []byte("site_id,val\n\n\r\n,,\nS-404,99\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"row1": "S-404"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "final data row without trailing newline resolves at EOF",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "10"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_id", Required: true},
				},
			},
			data:       []byte("site_id,val\nS-505,42"),
			chunkBytes: 10,
			wantVars:   map[string]string{"site": "S-505"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "multiple extractors sharing stream with derived transform",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "site", Type: "delimited", Column: "site_id", Required: true},
					{Name: "dt", Type: "delimited", Column: "report_date", Required: true},
				},
				Derived: []DerivedConfig{
					{
						Name:      "year",
						From:      "dt",
						Transform: TransformSubstring,
						Args:      map[string]any{"start": 0, "end": 4},
					},
					{
						Name:      "site_lower",
						From:      "site",
						Transform: TransformLowercase,
					},
				},
			},
			data:       []byte("site_id,report_date\nWEST-01,2026-09-15\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"site": "WEST-01", "dt": "2026-09-15", "year": "2026", "site_lower": "west-01"},
			wantTerm:   TerminationAllRequiredResolved,
		},
		{
			name: "ragged short row leaves out-of-bounds column unresolved",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
					{Name: "c", Type: "delimited", Column: "col_c", Required: true, OnMissing: OnMissingQuarantine},
				},
			},
			data:       []byte("col_a,col_b,col_c\nA1\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{"a": "A1"},
			wantTerm:   TerminationStreamExhausted,
		},
		{
			name: "empty file unresolved",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true, OnMissing: OnMissingQuarantine},
				},
			},
			data:       []byte(""),
			chunkBytes: 16,
			wantVars:   map[string]string{},
			wantTerm:   TerminationStreamExhausted,
		},
		{
			name: "header only file unresolved",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true, OnMissing: OnMissingQuarantine},
				},
			},
			data:       []byte("col_a,col_b\n"),
			chunkBytes: 16,
			wantVars:   map[string]string{},
			wantTerm:   TerminationStreamExhausted,
		},
		{
			name: "utf16 LE BOM returns parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
				},
			},
			data:        []byte{0xFF, 0xFE, 'c', 0x00, 'o', 0x00, 'l', 0x00},
			chunkBytes:  16,
			wantTerm:    TerminationParseError,
			wantParseEr: "UTF-16 input is not supported",
		},
		{
			name: "utf16 BE BOM returns parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "2"},
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
				},
			},
			data:        []byte{0xFE, 0xFF, 0x00, 'c', 0x00, 'o', 0x00, 'l'},
			chunkBytes:  2,
			wantTerm:    TerminationParseError,
			wantParseEr: "UTF-16 input is not supported",
		},
		{
			name: "unclosed quote at stream_exhausted returns parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
				},
			},
			data:        []byte("col_a,col_b\n\"unclosed,val"),
			chunkBytes:  16,
			wantTerm:    TerminationParseError,
			wantParseEr: "unclosed quote",
		},
		{
			name: "extraneous quote mid-field returns parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
				},
			},
			data:        []byte("col_a,col_b\n\"bad\"quote,val\n"),
			chunkBytes:  16,
			wantTerm:    TerminationParseError,
			wantParseEr: "quoted-field",
		},
		{
			name: "bare quote in unquoted field returns parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "a", Type: "delimited", Column: "col_a", Required: true},
				},
			},
			data:        []byte("col_a,col_b\nfoo\"bar,val\n"),
			chunkBytes:  16,
			wantTerm:    TerminationParseError,
			wantParseEr: "bare",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			require.NoError(t, cfg.Validate())
			p, err := New(cfg)
			require.NoError(t, err)

			// 1. Streaming until_resolved
			streamOut, _ := runDelimitedStreamLoop(p, tc.data, tc.chunkBytes, 4096, nil)
			require.Equal(t, tc.wantTerm, streamOut.termination)
			if tc.wantParseEr != "" {
				require.Error(t, streamOut.finalErr)
				require.Contains(t, streamOut.finalErr.Error(), tc.wantParseEr)
			} else {
				require.NoError(t, streamOut.finalErr)
				require.Equal(t, tc.wantVars, streamOut.finalRes.Vars)
			}

			// 2. Differential check against fixed_window on the same complete input
			fixedRes, fixedErr := p.ProbeDetailed(tc.data, int64(len(tc.data)), TerminationStreamExhausted)
			if tc.wantParseEr != "" {
				require.Error(t, fixedErr)
				require.Contains(t, fixedErr.Error(), tc.wantParseEr)
			} else {
				require.NoError(t, fixedErr)
				require.Equal(t, streamOut.finalRes.Vars, fixedRes.Vars, "fixed_window and until_resolved must match")
			}
		})
	}
}

func TestDelimitedAmbiguousDuplicateHeader(t *testing.T) {
	tests := []struct {
		name            string
		caseInsensitive bool
		header          string
		onMissing       string
		required        bool
		wantRouting     string
		wantFailed      bool
	}{
		{
			name:        "exact duplicate required fail",
			header:      "site_id,other,site_id\nA,X,B\n",
			onMissing:   OnMissingFail,
			required:    true,
			wantRouting: "normal",
			wantFailed:  true,
		},
		{
			name:        "exact duplicate required quarantine",
			header:      "site_id,other,site_id\nA,X,B\n",
			onMissing:   OnMissingQuarantine,
			required:    true,
			wantRouting: "quarantine",
			wantFailed:  false,
		},
		{
			name:            "case_insensitive duplicate required fail",
			caseInsensitive: true,
			header:          "Site_ID,other,site_id\nA,X,B\n",
			onMissing:       OnMissingFail,
			required:        true,
			wantRouting:     "normal",
			wantFailed:      true,
		},
		{
			name:        "exact duplicate optional unresolved",
			header:      "site_id,other,site_id\nA,X,B\n",
			required:    false,
			wantRouting: "normal",
			wantFailed:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{{
					Name:            "site",
					Type:            "delimited",
					Column:          "site_id",
					CaseInsensitive: tc.caseInsensitive,
					Required:        tc.required,
					OnMissing:       tc.onMissing,
				}},
			}
			require.NoError(t, cfg.Validate())
			p, err := New(cfg)
			require.NoError(t, err)

			// Verify fixed_window
			fixedRes, err := p.ProbeDetailed([]byte(tc.header), int64(len(tc.header)), TerminationStreamExhausted)
			require.NoError(t, err)
			require.Empty(t, fixedRes.Vars["site"])
			require.Len(t, fixedRes.Audit.Extractors, 1)
			require.False(t, fixedRes.Audit.Extractors[0].Resolved)
			require.Contains(t, fixedRes.Audit.Extractors[0].UnresolvedReason, "ambiguous header column")

			routing, failed, failErr := p.ApplyMissingPoliciesDetailed(fixedRes.Vars, &fixedRes.Audit, fixedRes.Failures)
			require.Equal(t, tc.wantRouting, routing)
			require.Equal(t, tc.wantFailed, failed)
			if tc.wantFailed {
				require.Error(t, failErr)
				require.Contains(t, failErr.Error(), "ambiguous header column")
			}

			// Verify streaming until_resolved matches (chunk large enough to include full header row)
			streamOut, _ := runDelimitedStreamLoop(p, []byte(tc.header), 64, 4096, nil)
			require.NoError(t, streamOut.finalErr)
			wantTerm := TerminationStreamExhausted
			if !tc.required {
				wantTerm = TerminationAllRequiredResolved
			}
			require.Equal(t, wantTerm, streamOut.termination)
			require.Len(t, streamOut.finalRes.Audit.Extractors, 1)
			require.False(t, streamOut.finalRes.Audit.Extractors[0].Resolved)
			require.Contains(t, streamOut.finalRes.Audit.Extractors[0].UnresolvedReason, "ambiguous header column")
		})
	}
}

func TestDelimitedTruncationAtMaxBytesVsEOF(t *testing.T) {
	t.Run("truncated mid-quote at max_bytes_reached is incomplete not parse_error", func(t *testing.T) {
		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "24", ChunkBytes: "12"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "note", Type: "delimited", Column: "note", Required: true, OnMissing: OnMissingQuarantine},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		// Full object is valid CSV, but max_bytes=24 cuts right inside the quoted field.
		data := []byte("id,note\n1,\"this quoted value is longer than twenty four bytes\"\n")
		out, _ := runDelimitedStreamLoop(p, data, 12, 24, nil)
		require.NoError(t, out.finalErr)
		require.Equal(t, TerminationMaxBytesReached, out.termination)
		require.Empty(t, out.finalRes.Vars["note"])

		routing, failed, _ := p.ApplyMissingPoliciesDetailed(out.finalRes.Vars, &out.finalRes.Audit, out.finalRes.Failures)
		require.Equal(t, "quarantine", routing)
		require.False(t, failed)
		require.Equal(t, "_unresolved", out.finalRes.Vars["note"])
	})

	t.Run("truncated unquoted final record at max_bytes_reached does not emit partial value", func(t *testing.T) {
		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "12", ChunkBytes: "6"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "id", Type: "delimited", Column: "id", Required: true, OnMissing: OnMissingQuarantine},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		// "id,name\n" is 8 bytes; max_bytes=12 cuts "1234567890" at "1234".
		data := []byte("id,name\n1234567890,alice\n")
		out, _ := runDelimitedStreamLoop(p, data, 6, 12, nil)
		require.NoError(t, out.finalErr)
		require.Equal(t, TerminationMaxBytesReached, out.termination)
		require.Empty(t, out.finalRes.Vars["id"], "must not resolve truncated value")
	})

	t.Run("fixed_window boundary treats truncated final record as incomplete", func(t *testing.T) {
		cfg := Config{
			Extract: []ExtractorConfig{
				{Name: "id", Type: "delimited", Column: "id", Required: true},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		truncated := []byte("id,name\n1234")
		res, err := p.ProbeDetailed(truncated, int64(len(truncated)), TerminationFixedWindow)
		require.NoError(t, err)
		require.Empty(t, res.Vars["id"])

		truncatedQuote := []byte("id,name\n\"1234")
		resQ, err := p.ProbeDetailed(truncatedQuote, int64(len(truncatedQuote)), TerminationFixedWindow)
		require.NoError(t, err)
		require.Empty(t, resQ.Vars["id"])
	})

	t.Run("multibyte delimiter split after closing quote at every byte boundary", func(t *testing.T) {
		delims := []string{"§", "€", "😀"}
		for _, delim := range delims {
			delimBytes := []byte(delim)
			require.Greater(t, len(delimBytes), 1)

			header := "col_a" + delim + "col_b\n"
			row := `"a"` + delim + `"b"` + "\n"
			full := []byte(header + row)

			cfg := Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "256", ChunkBytes: "4"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "b", Type: "delimited", Delimiter: delim, Column: "col_b", Required: true, OnMissing: OnMissingQuarantine},
				},
			}
			require.NoError(t, cfg.Validate())
			p, err := New(cfg)
			require.NoError(t, err)

			// Split after each strict prefix byte 1..len(delimBytes)-1 of the delimiter after `"a"`.
			for splitLen := 1; splitLen < len(delimBytes); splitLen++ {
				cutAt := len(header) + len(`"a"`) + splitLen
				prefix := full[:cutAt]

				// 1. until_resolved with max_bytes == cutAt -> incomplete (max_bytes_reached), NOT parse_error.
				out, _ := runDelimitedStreamLoop(p, full, 4, cutAt, nil)
				require.NoError(t, out.finalErr, "delim=%q split=%d", delim, splitLen)
				require.Equal(t, TerminationMaxBytesReached, out.termination, "delim=%q split=%d", delim, splitLen)
				require.Empty(t, out.finalRes.Vars["b"])

				// 2. fixed_window at truncated boundary -> incomplete, NOT parse_error.
				fwRes, fwErr := p.ProbeDetailed(prefix, int64(len(prefix)), TerminationFixedWindow)
				require.NoError(t, fwErr, "delim=%q split=%d", delim, splitLen)
				require.Empty(t, fwRes.Vars["b"])

				// 3. True EOF (stream_exhausted) on truncated prefix -> parse_error.
				eofOut, _ := runDelimitedStreamLoop(p, prefix, 4, 256, nil)
				require.Error(t, eofOut.finalErr, "delim=%q split=%d", delim, splitLen)
				require.Equal(t, TerminationParseError, eofOut.termination, "delim=%q split=%d", delim, splitLen)
			}

			// Negative control: wrong byte after closing quote is parse_error even at bounded window.
			badPrefix := append([]byte(header+`"a"`), delimBytes[0]^0x01)
			badFull := append(append([]byte(nil), badPrefix...), []byte("tail\n")...)
			badOut, _ := runDelimitedStreamLoop(p, badFull, 4, len(badPrefix), nil)
			require.Error(t, badOut.finalErr, "delim=%q wrong byte", delim)
			require.Equal(t, TerminationParseError, badOut.termination, "delim=%q wrong byte", delim)

			_, badFWErr := p.ProbeDetailed(badPrefix, int64(len(badPrefix)), TerminationFixedWindow)
			require.Error(t, badFWErr, "delim=%q wrong byte fixed_window", delim)
		}
	})

	t.Run("bare CR after closing quote before later unclosed quote stays parse_error at bounded window", func(t *testing.T) {
		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "256", ChunkBytes: "8"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "b", Type: "delimited", Column: "col_b", Required: true, OnMissing: OnMissingQuarantine},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		// "a"\r,"b has a definite syntax error at \r before the unclosed "b at the boundary.
		badPrefix := []byte("col_a,col_b\n\"a\"\r,\"b")
		badFull := append(append([]byte(nil), badPrefix...), []byte("rest\"\n")...)

		// 1. max_bytes_reached must NOT mask the definite syntax error.
		out, _ := runDelimitedStreamLoop(p, badFull, 8, len(badPrefix), nil)
		require.Error(t, out.finalErr)
		require.Equal(t, TerminationParseError, out.termination)

		// 2. fixed_window must NOT mask the definite syntax error.
		_, fwErr := p.ProbeDetailed(badPrefix, int64(len(badPrefix)), TerminationFixedWindow)
		require.Error(t, fwErr)

		// 3. stream_exhausted must also return parse_error.
		eofOut, _ := runDelimitedStreamLoop(p, badPrefix, 8, 256, nil)
		require.Error(t, eofOut.finalErr)
		require.Equal(t, TerminationParseError, eofOut.termination)

		// Positive control: CRLF split right between \r and \n at bounded window is incomplete,
		// while true EOF on trailing \r after closing quote resolves normally per encoding/csv.
		crlfFull := []byte("col_a,col_b\n\"a\",\"b\"\r\n")
		crlfCut := len(crlfFull) - 1 // ends with `"b"\r`
		crlfOut, _ := runDelimitedStreamLoop(p, crlfFull, 8, crlfCut, nil)
		require.NoError(t, crlfOut.finalErr)
		require.Equal(t, TerminationMaxBytesReached, crlfOut.termination)
		require.Empty(t, crlfOut.finalRes.Vars["b"])

		crlfEOFOut, _ := runDelimitedStreamLoop(p, crlfFull[:crlfCut], 8, 256, nil)
		require.NoError(t, crlfEOFOut.finalErr)
		require.Equal(t, TerminationAllRequiredResolved, crlfEOFOut.termination)
		require.Equal(t, "b", crlfEOFOut.finalRes.Vars["b"])
	})
}

func TestDelimitedSharedRunnerGrouping(t *testing.T) {
	cfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "64"},
		Extract: []ExtractorConfig{
			{Name: "a", Type: "delimited", Delimiter: ",", Column: "col_a", Required: true},
			{Name: "b", Type: "delimited", Delimiter: ",", Column: "col_b", Required: true},
			{Name: "c", Type: "delimited", Delimiter: "|", Column: "col_c", Required: false},
		},
	}
	require.NoError(t, cfg.Validate())
	p, err := New(cfg)
	require.NoError(t, err)

	session := p.NewStreamSession(nil)
	defer session.Close()

	// Extractors a and b share one runner; c has a different delimiter so gets a second runner.
	require.Len(t, session.delimitedRunners, 2)
	require.Same(t, session.delimitedByIndex[0], session.delimitedByIndex[1])
	require.NotSame(t, session.delimitedByIndex[0], session.delimitedByIndex[2])
}

func TestStreamSessionDelimitedScalingLinear(t *testing.T) {
	t.Run("stops immediately after target data_row on large CSV", func(t *testing.T) {
		var doc bytes.Buffer
		doc.Grow(2*1024*1024 + 1024)
		doc.WriteString("site_id,report_date,payload\n")
		doc.WriteString("SITE-01,2026-10-01,first-row\n")
		row := []byte("SITE-99,2026-10-02,0123456789abcdef0123456789abcdef\n")
		for doc.Len() < 2*1024*1024 {
			doc.Write(row)
		}
		data := doc.Bytes()

		cfg := Config{
			ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4MB", ChunkBytes: "64KB"},
			Extract: []ExtractorConfig{
				{Name: "site", Type: "delimited", Column: "site_id", Required: true},
				{Name: "dt", Type: "delimited", Column: "report_date", Required: true},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		out, stats := runDelimitedStreamLoop(p, data, 64*1024, 4*1024*1024, nil)
		require.NoError(t, out.finalErr)
		require.Equal(t, TerminationAllRequiredResolved, out.termination)
		require.Equal(t, "SITE-01", out.finalRes.Vars["site"])
		require.Equal(t, "2026-10-01", out.finalRes.Vars["dt"])
		require.Equal(t, int64(64*1024), out.bytesRead)
		require.Equal(t, int64(64*1024), stats.DelimitedBytesFed)
		require.Equal(t, int64(2), stats.DelimitedRowsRead, "must stop immediately after header + data_row 0")
	})

	t.Run("linear scaling when scanning deep data_row", func(t *testing.T) {
		row := []byte("SITE-01,2026-10-01,0123456789abcdef0123456789abcdef\n")
		var doc bytes.Buffer
		doc.Grow(4*1024*1024 + 1024)
		doc.WriteString("site_id,report_date,payload\n")
		for doc.Len() < 4*1024*1024+1024 {
			doc.Write(row)
		}
		data := doc.Bytes()

		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4MB", ChunkBytes: "64KB"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "site", Type: "delimited", Column: "site_id", DataRow: 1000000, Required: true, OnMissing: OnMissingQuarantine},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		sizes := []int{1 * 1024 * 1024, 2 * 1024 * 1024, 4 * 1024 * 1024}
		var fedCounts []int64
		var rowCounts []int64
		for _, maxBytes := range sizes {
			out, stats := runDelimitedStreamLoop(p, data, 64*1024, maxBytes, nil)
			require.Equal(t, TerminationMaxBytesReached, out.termination)
			require.Equal(t, int64(maxBytes), stats.DelimitedBytesFed)
			fedCounts = append(fedCounts, stats.DelimitedBytesFed)
			rowCounts = append(rowCounts, stats.DelimitedRowsRead)
		}
		// Doubling max_bytes doubles rows read linearly (within small rounding tolerance).
		ratio1 := float64(rowCounts[1]) / float64(rowCounts[0])
		ratio2 := float64(rowCounts[2]) / float64(rowCounts[1])
		require.InDelta(t, 2.0, ratio1, 0.05, fmt.Sprintf("rows=%v fed=%v", rowCounts, fedCounts))
		require.InDelta(t, 2.0, ratio2, 0.05, fmt.Sprintf("rows=%v fed=%v", rowCounts, fedCounts))
	})
}

func TestStreamSessionDelimitedNoGoroutineLeak(t *testing.T) {
	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "16"},
		QuarantinePrefix: "_unresolved/",
		Extract: []ExtractorConfig{
			{Name: "site", Type: "delimited", Column: "site_id", Required: true, OnMissing: OnMissingQuarantine},
			{Name: "other", Type: "delimited", Delimiter: "|", Column: "x", Required: false},
		},
	}
	require.NoError(t, cfg.Validate())
	p, err := New(cfg)
	require.NoError(t, err)

	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	before := runtime.NumGoroutine()

	for i := 0; i < 40; i++ {
		// Case 1: closed immediately without feeding
		s1 := p.NewStreamSession(nil)
		s1.Close()

		// Case 2: closed mid-stream with partial quoted field
		s2 := p.NewStreamSession(nil)
		_, _ = s2.FeedChunk([]byte("site_id,val\n\"partial"), 20, "", false, isIncompleteTestErr)
		s2.Close()

		// Case 3: finalized to EOF
		s3 := p.NewStreamSession(nil)
		_, _ = s3.FeedChunk([]byte("site_id,val\nS-1,ok\n"), 19, TerminationStreamExhausted, true, isIncompleteTestErr)
		s3.Close()
		s3.Close() // idempotent
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= before+2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	require.LessOrEqual(t, after, before+2, "delimited stream goroutines leaked (before=%d after=%d)", before, after)
}

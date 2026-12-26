package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Plana-Solutions/cpa-clickhouse-sink/bodystore"
	"github.com/Plana-Solutions/cpa-clickhouse-sink/deriver/extract"
)

// Integration tests run against a real ClickHouse in a scratch database that
// is created from ../schema.sql and dropped afterwards. Enable with:
//
//	DERIVER_INTEGRATION=1 CLICKHOUSE_URL=http://127.0.0.1:8123 CLICKHOUSE_USER=... CLICKHOUSE_PASSWORD=... go test ./...
const testDB = "cliproxy_deriver_test"

func testDeriver(t *testing.T) *deriver {
	t.Helper()
	if os.Getenv("DERIVER_INTEGRATION") != "1" {
		t.Skip("set DERIVER_INTEGRATION=1 to run against ClickHouse")
	}
	ctx := context.Background()
	ch := newClickHouse(env("CLICKHOUSE_URL", "http://127.0.0.1:8123"), os.Getenv("CLICKHOUSE_USER"), os.Getenv("CLICKHOUSE_PASSWORD"))
	if err := ch.exec(ctx, "DROP DATABASE IF EXISTS "+testDB+" SYNC", nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ch.exec(context.Background(), "DROP DATABASE IF EXISTS "+testDB+" SYNC", nil); err != nil {
			t.Logf("drop %s: %v", testDB, err)
		}
	})
	raw, err := os.ReadFile(filepath.Join("..", "schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range strings.Split(strings.ReplaceAll(string(raw), "{db}", testDB), "\n;\n") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if err := ch.exec(ctx, stmt, nil); err != nil {
			t.Fatalf("raw schema: %v: %s", err, err.(*chError).detail())
		}
	}
	d := newDeriver(ch, testDB, slog.New(slog.NewTextHandler(io.Discard, nil)), testRedactor(t))
	if err := d.setup(ctx); err != nil {
		var detail string
		if e, ok := err.(*chError); ok {
			detail = e.detail()
		}
		t.Fatalf("setup: %v %s", err, detail)
	}
	// setup is idempotent
	if err := d.setup(ctx); err != nil {
		t.Fatalf("second setup: %v", err)
	}
	return d
}

type rawRow struct {
	extract.Row
	CompletedAt string `json:"completed_at"`
}

// fixtureRow loads an extract fixture as a raw row with a new ID and ingest time.
func fixtureRow(t *testing.T, name, id string, ingested time.Time) rawRow {
	t.Helper()
	dir := filepath.Join("extract", "testdata", name)
	var r rawRow
	data, err := os.ReadFile(filepath.Join(dir, "row.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &r.Row); err != nil {
		t.Fatal(err)
	}
	req, _ := os.ReadFile(filepath.Join(dir, "request.json"))
	r.RequestBody = string(req)
	if chunks, err := os.ReadFile(filepath.Join(dir, "chunks.sse")); err == nil {
		r.ResponseChunks = strings.Split(strings.TrimRight(string(chunks), "\n"), "\n%%\n")
	}
	if resp, err := os.ReadFile(filepath.Join(dir, "response.json")); err == nil {
		r.ResponseBody = string(resp)
	}
	r.RequestID = id
	r.TraceID = "trace-" + id
	r.StartedAt = ingested.Add(-2 * time.Second).UTC().Format("2006-01-02 15:04:05.000000000")
	r.CompletedAt = ingested.Add(-time.Second).UTC().Format("2006-01-02 15:04:05.000000000")
	r.IngestedAt = ingested.UTC().Format("2006-01-02 15:04:05.000000000")
	return r
}

// rawJSON drops duration_ms (MATERIALIZED, cannot be inserted).
func rawJSON(r rawRow) map[string]any {
	b, _ := json.Marshal(r)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	delete(m, "duration_ms")
	return m
}

func insertRaw(t *testing.T, d *deriver, rows ...rawRow) {
	t.Helper()
	batch := make([]any, len(rows))
	for i, r := range rows {
		batch[i] = rawJSON(r)
	}
	if err := d.ch.insertJSON(context.Background(), d.db+".requests", batch); err != nil {
		t.Fatalf("insert raw: %v", err)
	}
}

func scalar(t *testing.T, d *deriver, q string) string {
	t.Helper()
	rc, err := d.ch.do(context.Background(), q, nil, nil)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rc.Close() }()
	b, _ := io.ReadAll(rc)
	return strings.TrimSpace(string(b))
}

func fixtureSet(t *testing.T, base time.Time) []rawRow {
	names := []string{"chat_stream", "responses_http", "responses_ws", "claude_code_stream", "gemini_stream", "responses_canceled", "codex_memory", "claude_prefill"}
	var rows []rawRow
	for i, n := range names {
		rows = append(rows, fixtureRow(t, n, fmt.Sprintf("req-%02d-%s", i, n), base.Add(time.Duration(i)*time.Second)))
	}
	// A second turn of responses_http's conversation, ingested last.
	rows = append(rows, fixtureRow(t, "responses_http", "req-99-second-turn", base.Add(time.Minute)))
	return rows
}

func TestCrashBetweenPassesReprocessesNothing(t *testing.T) {
	d := testDeriver(t)
	rows := fixtureSet(t, time.Now().Add(-10*time.Minute))
	insertRaw(t, d, rows...)

	// First pass "crashes" after its first batch: the context dies while the
	// second batch is being extracted, so only batch one is committed.
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	d.batchSize = 3
	d.extract = func(r extract.Row, prior bool) extract.Facts {
		calls++
		if calls == 4 {
			cancel()
		}
		return extract.Extract(r, prior)
	}
	if _, err := d.pass(ctx); err == nil {
		t.Fatal("interrupted pass should report an error")
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".request_facts"); got != "3" {
		t.Fatalf("facts after crash = %s, want 3", got)
	}

	// Restart: a fresh process (no in-memory state) finishes the rest.
	d2 := newDeriver(d.ch, testDB, d.log, d.redactor)
	n, err := d2.pass(context.Background())
	if err != nil || n != len(rows)-3 {
		t.Fatalf("resume pass = %d, %v; want %d", n, err, len(rows)-3)
	}
	n, err = newDeriver(d.ch, testDB, d.log, d.redactor).pass(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("idle pass = %d, %v; want 0", n, err)
	}
	if got := scalar(t, d, "SELECT count(), uniqExact(request_id) FROM "+testDB+".request_facts"); got != fmt.Sprintf("%d\t%d", len(rows), len(rows)) {
		t.Fatalf("count, uniq = %s", got)
	}
	// priorSeen crossed the restart: the conversation's first turn was in the DB.
	if got := scalar(t, d, "SELECT prior_seen, length(msg_text) FROM "+testDB+".request_facts WHERE request_id = 'req-99-second-turn'"); got != "true\t6" {
		// Its input has no model item, so the tail rule still emits all 3 input items.
		t.Fatalf("second turn prior_seen, messages = %q, want true and 6", got)
	}
	if got := scalar(t, d, "SELECT countIf(f.ingested_at != r.ingested_at) FROM "+testDB+".request_facts f JOIN "+testDB+".requests r USING request_id"); got != "0" {
		t.Fatalf("ingested_at not copied for %s rows", got)
	}
}

func TestPoisonRowDoesNotBlock(t *testing.T) {
	d := testDeriver(t)
	base := time.Now().Add(-5 * time.Minute)
	good := fixtureRow(t, "chat_stream", "req-good", base)
	poison := fixtureRow(t, "claude_prefill", "req-poison", base.Add(time.Second))
	garbage := fixtureRow(t, "chat_stream", "req-garbage", base.Add(2*time.Second))
	garbage.RequestBody = "{not json"
	garbage.ResponseChunks = []string{"\x00\xff", "data: {broken"}
	missing := fixtureRow(t, "chat_stream", "req-incomplete", base.Add(3*time.Second))
	insertRaw(t, d, good, poison, garbage, missing)
	if err := d.ch.exec(context.Background(), "ALTER TABLE "+testDB+".requests UPDATE request_body='', body_len=1, body_sha256=SHA256('x'), body_refs=[substring(SHA256('x'),1,16)], body_ref_offsets=[0] WHERE request_id='req-incomplete' SETTINGS mutations_sync=1", nil); err != nil {
		t.Fatal(err)
	}

	d.extract = func(r extract.Row, prior bool) extract.Facts {
		if r.RequestID == "req-poison" {
			panic("injected")
		}
		return extract.Extract(r, prior)
	}
	n, err := d.pass(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("pass = %d, %v; want 4", n, err)
	}
	got := scalar(t, d, "SELECT request_id, parse_status FROM "+testDB+".request_facts ORDER BY request_id FORMAT TSV")
	want := "req-garbage\tunparseable\nreq-good\tok\nreq-incomplete\tbody_incomplete\nreq-poison\tunparseable"
	if got != want {
		t.Fatalf("statuses:\n%s\nwant:\n%s", got, want)
	}
	if n, err := d.pass(context.Background()); err != nil || n != 0 {
		t.Fatalf("second pass = %d, %v; poison row must not be retried", n, err)
	}
	before := scalar(t, d, "SELECT count() FROM "+testDB+".request_facts")
	if _, err := d.rebuild(context.Background()); err == nil {
		t.Fatal("rebuild accepted missing blob")
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".request_facts"); got != before {
		t.Fatal("rebuild truncated facts")
	}

}

func TestRebuildIsIdempotent(t *testing.T) {
	d := testDeriver(t)
	rows := fixtureSet(t, time.Now().Add(-3*time.Hour))
	insertRaw(t, d, rows...)
	d.batchSize = 2
	if _, err := d.pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		return scalar(t, d, "SELECT * FROM "+testDB+".request_facts ORDER BY request_id FORMAT JSONEachRow")
	}
	first := snapshot()
	for i := 0; i < 2; i++ {
		n, err := d.rebuild(context.Background())
		if err != nil || n != len(rows) {
			t.Fatalf("rebuild %d = %d, %v", i, n, err)
		}
		if got := snapshot(); got != first {
			t.Fatalf("rebuild %d changed request_facts", i)
		}
	}
}

func TestViewsAndComments(t *testing.T) {
	d := testDeriver(t)
	base := time.Now().Add(-time.Minute)
	r := fixtureRow(t, "claude_code_stream", "req-sum", base)
	insertRaw(t, d, r)
	attempt := func(id, provider string, offset time.Duration, in, out int, failed bool) map[string]any {
		return map[string]any{
			"request_id": id, "trace_id": r.TraceID, "provider": provider, "auth_id": "auth-" + provider,
			"requested_at": base.Add(-2*time.Second + offset).UTC().Format("2006-01-02 15:04:05.000000000"),
			"session_id":   "cpa-session-1", "input_tokens": in, "output_tokens": out, "total_tokens": in + out, "failed": failed,
		}
	}
	if err := d.ch.insertJSON(context.Background(), testDB+".usage", []any{
		attempt("u1", "first", 100*time.Millisecond, 10, 0, true),
		attempt("u2", "second", 200*time.Millisecond, 10, 5, false),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := scalar(t, d, "SELECT attempts, failed_attempts, input_tokens, output_tokens, final_provider, cpa_session_id, conversation_id FROM "+testDB+".request_summary FORMAT TSV")
	if want := "2\t1\t20\t5\tsecond\tcpa-session-1\tclaude:cc-sess-0001"; got != want {
		t.Fatalf("request_summary = %q, want %q", got, want)
	}
	got = scalar(t, d, "SELECT groupArray(concat(direction, ':', role, '/', type)) FROM (SELECT * FROM "+testDB+".messages ORDER BY direction, position)")
	if !strings.Contains(got, "input:tool/tool_result") || !strings.Contains(got, "output:assistant/tool_use") {
		t.Fatalf("messages view = %s", got)
	}
	if got := scalar(t, d, "SELECT count() FROM system.columns WHERE database = '"+testDB+"' AND table = 'request_facts' AND comment = ''"); got != "0" {
		t.Fatalf("%s request_facts columns lack a COMMENT", got)
	}
	if got := scalar(t, d, "SELECT countIf(comment = '') FROM system.tables WHERE database = '"+testDB+"' AND name IN ('request_facts', 'messages', 'request_summary')"); got != "0" {
		t.Fatalf("%s derived tables/views lack a COMMENT", got)
	}
}

func TestErrorMessagesDropRowData(t *testing.T) {
	e := &chError{status: 400, msg: "Code: 27. DB::Exception: Cannot parse input: expected '\"' before: 'secret prompt text': (at row 1) (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 25.8.33.6 (official build))"}
	if got := e.Error(); got != "clickhouse: HTTP 400, code 27 CANNOT_PARSE_INPUT_ASSERTION_FAILED" {
		t.Fatalf("Error() = %q", got)
	}
	if got := chArray([]string{"a'b", `c\d`}); got != `['a\'b','c\\d']` {
		t.Fatalf("chArray = %s", got)
	}
}

func TestBodyBatchLimits(t *testing.T) {
	rows := []candidate{{Bytes: 4}, {Bytes: 6}, {Bytes: 11}, {Bytes: 1}}
	for _, tc := range []struct{ offset, budget, want int }{{0, 10, 2}, {0, 9, 1}, {2, 10, 1}, {3, 10, 1}} {
		if got := len(bodyBatch(rows[tc.offset:], tc.budget)); got != tc.want {
			t.Fatalf("offset %d budget %d: %d, want %d", tc.offset, tc.budget, got, tc.want)
		}
	}
}

func TestFreshRowsDoNotStrandBacklog(t *testing.T) {
	d := testDeriver(t)
	d.maxRows, d.batchSize, d.batchBytes = 4, 3, 1
	base := time.Now().Add(-20 * time.Hour)
	var rows []rawRow
	for i := 0; i < 7; i++ {
		rows = append(rows, fixtureRow(t, "chat_stream", fmt.Sprintf("old-%d", i), base.Add(time.Duration(i)*time.Hour)))
	}
	rows = append(rows, fixtureRow(t, "chat_stream", "live", time.Now().Add(-time.Minute)))
	insertRaw(t, d, rows...)
	var order []string
	d.extract = func(r extract.Row, prior bool) extract.Facts {
		order = append(order, r.RequestID)
		return extract.Extract(r, prior)
	}
	n, err := d.pass(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("first pass %d %v", n, err)
	}
	if strings.Join(order, ",") != "live,old-0,old-1,old-2" {
		t.Fatalf("order %v", order)
	}
	// A process restart must retain the independent backlog checkpoint.
	d2 := newDeriver(d.ch, testDB, d.log, d.redactor)
	d2.maxRows = 4
	n, err = d2.pass(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("restart pass %d %v", n, err)
	}
	if got := scalar(t, d, "SELECT count(),uniqExact(request_id) FROM "+testDB+".request_facts"); got != "8\t8" {
		t.Fatal(got)
	}
	n, err = d2.pass(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("idle %d %v", n, err)
	}
	n, err = d2.rebuild(context.Background())
	if err != nil || n != 8 {
		t.Fatalf("bounded rebuild %d %v", n, err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCommittedButUnacknowledgedBatch(t *testing.T) {
	d := testDeriver(t)
	insertRaw(t, d, fixtureRow(t, "chat_stream", "lost-ack", time.Now().Add(-10*time.Hour)))
	lost := false
	d.ch.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(r)
		if err == nil && !lost && strings.Contains(r.URL.Query().Get("query"), ".request_facts FORMAT") {
			_, err = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				return nil, err
			}
			lost = true
			return nil, errors.New("simulated lost acknowledgement")
		}
		return resp, err
	})
	if _, err := d.pass(context.Background()); err == nil {
		t.Fatal("expected insert error")
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".deriver_progress"); got != "0" {
		t.Fatal("checkpoint advanced", got)
	}
	if n, err := d.pass(context.Background()); err != nil || n != 0 {
		t.Fatalf("retry %d %v", n, err)
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".request_facts"); got != "1" {
		t.Fatal("duplicate", got)
	}
}

func TestTimestampTiesAndPausedBacklog(t *testing.T) {
	d := testDeriver(t)
	d.batchSize, d.maxRows = 2, 4
	paused := time.Now().Add(-15 * time.Minute)
	var rows []rawRow
	for i := 0; i < 11; i++ {
		rows = append(rows, fixtureRow(t, "chat_stream", fmt.Sprintf("tie-%02d", i), paused))
	}
	insertRaw(t, d, rows...)
	for pass := 0; pass < 4; pass++ {
		next := newDeriver(d.ch, d.db, d.log, d.redactor)
		next.batchSize, next.maxRows = 2, 4
		n, err := next.pass(context.Background())
		if err != nil || n > 4 {
			t.Fatalf("pass %d: %d %v", pass, n, err)
		}
	}
	if got := scalar(t, d, "SELECT count(),uniqExact(request_id) FROM "+testDB+".request_facts"); got != "11\t11" {
		t.Fatal(got)
	}
}

func TestDeriverQueriesCarryResourceLimits(t *testing.T) {
	ch := newClickHouse("http://localhost", "", "")
	ch.memoryBytes = 123456
	ch.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if q.Get("max_threads") != "1" || q.Get("max_memory_usage") != "123456" || q.Get("max_execution_time") != "30" || q.Get("use_query_condition_cache") != "0" {
			t.Fatalf("resource settings %v", q)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	if err := ch.exec(context.Background(), "SELECT 1", nil); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateNewSkeleton(t *testing.T) {
	d := testDeriver(t)
	ctx := context.Background()
	r := fixtureRow(t, "chat_stream", "new-migration", time.Now().Add(-15*time.Minute))
	// A large value outside protocol items exercises binary skeleton transport.
	prefix := `{"extra":"` + strings.Repeat("a", 2<<20) + `","messages":[{"role":"user","content":"`
	suffix := `"}]}`
	r.RequestBody = prefix + strings.Repeat("b", (16<<20)-len(prefix)-len(suffix)) + suffix
	other := r
	other.RequestID = "second-migration"
	insertRaw(t, d, r, other)
	if _, err := d.rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	d.ch.memoryBytes = 128 << 20
	prepareMigrationMemory(t, d)
	dry, err := d.migrate(ctx, true)
	if err != nil || dry.Rows != 2 {
		t.Fatal(dry, err)
	}
	report, err := d.migrate(ctx, false)
	if err != nil {
		if e, ok := err.(*chError); ok {
			t.Log(e.detail())
		}
		t.Fatal(report, err)
	}
	if dry.ProjectedBytes != report.ProjectedBytes {
		t.Fatal("dry run missed cross-row dedup", dry, report)
	}
	b, err := d.bodyReader().Read(ctx, r.RequestID)
	if err != nil || string(b) != r.RequestBody {
		t.Fatal("reconstruction", err)
	}
	if got := scalar(t, d, "SELECT count(),countIf(request_body!='') FROM "+testDB+".requests"); got != "2\t0" {
		t.Fatal(got)
	}
	report, err = d.migrate(ctx, false)
	if err != nil || report.Rows != 0 {
		t.Fatal(report, err)
	}
}

func TestRestoreKeepsSkeletonOnIncompleteBody(t *testing.T) {
	d := testDeriver(t)
	ctx := context.Background()
	r := fixtureRow(t, "chat_stream", "restore-missing", time.Now().Add(-time.Hour))
	insertRaw(t, d, r)
	if err := d.ch.exec(ctx, "ALTER TABLE "+testDB+".requests UPDATE request_body='',body_len=1,body_sha256=SHA256('x'),body_refs=[substring(SHA256('x'),1,16)],body_ref_offsets=[0] WHERE 1 SETTINGS mutations_sync=1", nil); err != nil {
		t.Fatal(err)
	}
	prepareMigrationMemory(t, d)
	if _, err := d.restoreBodies(ctx, false); !errors.Is(err, bodystore.ErrIncomplete) {
		t.Fatalf("expected missing blob, got %v", err)
	}
	if got := scalar(t, d, "SELECT countIf(body_len=1),countIf(request_body!='') FROM "+testDB+".requests"); got != "1\t0" {
		t.Fatal("incomplete row changed", got)
	}
}

// The shared integration server retains allocator pages from preceding test suites.
func prepareMigrationMemory(t *testing.T, d *deriver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.ch.exec(ctx, "SYSTEM JEMALLOC PURGE", nil); err != nil {
		t.Fatal(err)
	}
	if err := d.migrationMemory(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFetchIncompleteSkeletonFallsBackInline(t *testing.T) {
	d := testDeriver(t)
	r := fixtureRow(t, "chat_stream", "fallback", time.Now())
	insertRaw(t, d, r)
	if err := d.ch.exec(context.Background(), `INSERT INTO `+testDB+`.requests SELECT * EXCEPT(duration_ms) REPLACE('' AS request_body,length(req.request_body) AS body_len,SHA256(req.request_body) AS body_sha256,[repeat('x',16)] AS body_refs,[toUInt32(0)] AS body_ref_offsets) FROM `+testDB+`.requests AS req WHERE request_id='fallback'`, nil); err != nil {
		t.Fatal(err)
	}
	called := false
	err := d.fetch(context.Background(), []string{"fallback"}, func(row extract.Row) error {
		called = true
		if row.BodyIncomplete || row.RequestBody != r.RequestBody {
			t.Fatal("inline recovery failed")
		}
		return nil
	})
	if err != nil || !called {
		t.Fatal(err, called)
	}
}

func TestMigrationVerificationRejectsInlineFallback(t *testing.T) {
	d := testDeriver(t)
	r := fixtureRow(t, "chat_stream", "missing-blob", time.Now())
	insertRaw(t, d, r)
	err := d.ch.exec(context.Background(), `INSERT INTO `+testDB+`.requests SELECT * EXCEPT(duration_ms) REPLACE('' AS request_body,length(req.request_body) AS body_len,SHA256(req.request_body) AS body_sha256,[repeat('x',16)] AS body_refs,[toUInt32(0)] AS body_ref_offsets) FROM `+testDB+`.requests AS req WHERE request_id='missing-blob'`, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][32]byte{"missing-blob": sha256.Sum256([]byte(r.RequestBody))}
	if err := d.verifyMigrationBatch(context.Background(), []string{"missing-blob"}, want, false); !errors.Is(err, bodystore.ErrIncomplete) {
		t.Fatalf("migration accepted a missing blob while an inline copy was present: %v", err)
	}
	if got := scalar(t, d, "SELECT countIf(length(request_body)>0) FROM "+testDB+".requests"); got != "1" {
		t.Fatal("inline recovery source changed", got)
	}
}

func TestBacklogCheckpointAdvancesOverDerivedRows(t *testing.T) {
	d := testDeriver(t)
	at := time.Now().Add(-time.Minute)
	insertRaw(t, d, fixtureRow(t, "chat_stream", "fresh-a", at), fixtureRow(t, "chat_stream", "fresh-b", at.Add(time.Second)))
	// The fresh window derives both rows and must not touch the checkpoint.
	if n, err := d.pass(context.Background()); err != nil || n != 2 {
		t.Fatalf("pass %d %v", n, err)
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".deriver_progress"); got != "0" {
		t.Fatal("fresh work advanced checkpoint", got)
	}
	// A backlog scan that finds only derived rows still commits its cursor,
	// so later passes do not rescan the same range forever.
	if n, err := d.runWindow(context.Background(), epoch, "2100-01-01 00:00:00.000000000", d.maxRows, true); err != nil || n != 0 {
		t.Fatalf("backlog %d %v", n, err)
	}
	want := scalar(t, d, "SELECT max(ingested_at) FROM "+testDB+".requests")
	if got := scalar(t, d, "SELECT max(ingested_at) FROM "+testDB+".deriver_progress"); got != want {
		t.Fatalf("checkpoint %q, want %q", got, want)
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".request_facts"); got != "2" {
		t.Fatal("rederived", got)
	}
	// An idle rescan of the same range must not append another checkpoint row.
	rows := scalar(t, d, "SELECT count() FROM "+testDB+".deriver_progress")
	if _, err := d.runWindow(context.Background(), epoch, "2100-01-01 00:00:00.000000000", d.maxRows, true); err != nil {
		t.Fatal(err)
	}
	if got := scalar(t, d, "SELECT count() FROM "+testDB+".deriver_progress"); got != rows {
		t.Fatalf("idle pass wrote a checkpoint: %s rows, want %s", got, rows)
	}
}

func TestIsMemoryLimitError(t *testing.T) {
	if !isMemoryLimitError(&chError{status: 500, msg: "Code: 241. DB::Exception: Query memory limit exceeded (MEMORY_LIMIT_EXCEEDED) (version 25.8)"}) {
		t.Fatal("missed HTTP 500 code 241")
	}
	if !isMemoryLimitError(&bodystore.StreamError{Code: 241}) {
		t.Fatal("missed stream code 241")
	}
	if isMemoryLimitError(&chError{status: 500, msg: "Code: 159. Timeout"}) {
		t.Fatal("misclassified code 159")
	}
	if isMemoryLimitError(errors.New("other")) {
		t.Fatal("misclassified generic error")
	}
}

func TestStartedAtBoundsAndOversizedBodyFallback(t *testing.T) {
	tsBig := "2026-12-01 17:39:21.000000000"
	ingBig := "2026-12-01 17:40:47.000000000"
	tsOOM := "2026-12-01 17:40:10.000000000"
	ingOOM := "2026-12-01 17:41:45.000000000"
	tsOK := "2026-12-01 17:41:00.000000000"
	ingOK := "2026-12-01 17:42:00.000000000"

	var insertedFacts []factsRow
	var insertedProgress []string
	var blobQueries []string
	var sawFactsBound, sawSizesBound, sawFetchBound bool
	var servedCandidates bool

	ch := newClickHouse("http://localhost", "", "")
	ch.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		bodyBytes, _ := io.ReadAll(r.Body)
		sql := string(bodyBytes)
		if q := r.URL.Query().Get("query"); q != "" {
			if strings.Contains(q, "INSERT INTO cliproxy.request_facts") {
				dec := json.NewDecoder(strings.NewReader(sql))
				for {
					var f factsRow
					if err := dec.Decode(&f); err == io.EOF {
						break
					} else if err != nil {
						t.Fatalf("decode inserted fact: %v", err)
					}
					insertedFacts = append(insertedFacts, f)
				}
			} else if strings.Contains(q, "INSERT INTO cliproxy.deriver_progress") {
				var p struct {
					IngestedAt string `json:"ingested_at"`
				}
				_ = json.Unmarshal(bodyBytes, &p)
				insertedProgress = append(insertedProgress, p.IngestedAt)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
		}

		switch {
		case strings.Contains(sql, "SELECT DISTINCT request_id, started_at, ingested_at"):
			if servedCandidates {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
			}
			servedCandidates = true
			out := fmt.Sprintf(
				`{"request_id":"req-big","started_at":%q,"ingested_at":%q}`+"\n"+
					`{"request_id":"req-oom","started_at":%q,"ingested_at":%q}`+"\n"+
					`{"request_id":"req-ok","started_at":%q,"ingested_at":%q}`+"\n",
				tsBig, ingBig, tsOOM, ingOOM, tsOK, ingOK,
			)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(out))}, nil
		case strings.Contains(sql, "FROM cliproxy.request_facts WHERE"):
			if strings.Contains(sql, "started_at >= {min_ts:") && strings.Contains(sql, "started_at <= {max_ts:") {
				sawFactsBound = true
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
		case strings.Contains(sql, "AS bytes FROM cliproxy.requests"):
			if strings.Contains(sql, "started_at >= {min_ts:") && strings.Contains(sql, "started_at <= {max_ts:") {
				sawSizesBound = true
			}
			out := `{"request_id":"req-big","bytes":75000000}` + "\n" +
				`{"request_id":"req-oom","bytes":2000}` + "\n" +
				`{"request_id":"req-ok","bytes":1000}` + "\n"
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(out))}, nil
		case strings.Contains(sql, "FROM cliproxy.body_blobs"):
			ids := r.URL.Query().Get("param_ids")
			blobQueries = append(blobQueries, ids)
			if strings.Contains(ids, "req-big") {
				t.Fatalf("oversized req-big should never query body_blobs: %s", ids)
			}
			if strings.Contains(ids, "req-oom") {
				return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("Code: 241. DB::Exception: Query memory limit exceeded (MEMORY_LIMIT_EXCEEDED) (version 25.8.33.6 (official build))"))}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
		case strings.Contains(sql, "PREWHERE started_at = {ts:") && strings.Contains(sql, "request_id = {id:String}"):
			id := r.URL.Query().Get("param_id")
			ts := tsBig
			ing := ingBig
			if id == "req-oom" {
				ts, ing = tsOOM, ingOOM
			}
			out := fmt.Sprintf(`{"request_id":%q,"started_at":%q,"ingested_at":%q,"model":"claude-opus-5-5","path":"/v1/messages","source_format":"claude","outcome":"succeeded","status_code":200,"request_headers":{"user-agent":"claude-cli/1.0"}}`+"\n", id, ts, ing)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(out))}, nil
		case strings.Contains(sql, "base64Encode(request_body) AS body_inline"):
			if strings.Contains(sql, "started_at >= {min_ts:") && strings.Contains(sql, "started_at <= {max_ts:") {
				sawFetchBound = true
			}
			out := fmt.Sprintf(`{"request_id":"req-ok","started_at":%q,"ingested_at":%q,"model":"claude-opus-5-5","path":"/v1/messages","source_format":"claude","outcome":"succeeded","status_code":200,"body_inline":"","body_sha":%q}`+"\n", tsOK, ingOK, strings.Repeat("0", 64))
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(out))}, nil
		default:
			t.Fatalf("unexpected query: %s", sql)
			return nil, nil
		}
	})

	d := newDeriver(ch, "cliproxy", slog.New(slog.NewTextHandler(io.Discard, nil)), testRedactor(t))
	n, err := d.runWindow(context.Background(), epoch, "2026-12-26 00:00:00.000000000", 16, true)
	if err != nil || n != 3 {
		t.Fatalf("runWindow = %d, %v; want 3, nil", n, err)
	}
	if !sawFactsBound || !sawSizesBound || !sawFetchBound {
		t.Fatalf("missing started_at bounds: facts=%v sizes=%v fetch=%v", sawFactsBound, sawSizesBound, sawFetchBound)
	}
	gotStatus := map[string]string{}
	for _, f := range insertedFacts {
		gotStatus[f.RequestID] = f.ParseStatus
	}
	if gotStatus["req-big"] != "body_too_large" || gotStatus["req-oom"] != "body_too_large" || gotStatus["req-ok"] != "empty" {
		t.Fatalf("unexpected parse_status map: %v (blobQueries=%v)", gotStatus, blobQueries)
	}
	if len(insertedProgress) == 0 || insertedProgress[len(insertedProgress)-1] != ingOK {
		t.Fatalf("checkpoint did not advance to %s: %v", ingOK, insertedProgress)
	}
}

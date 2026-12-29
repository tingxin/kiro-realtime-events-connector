package main

// 单元测试不需要数据库。带数据库的测试需要 TEST_DSN, 例如:
//   TEST_DSN='kiro_writer:xxx@tcp(host:3306)/kiro_test?tls=rds' DB_CA_FILE=... go test ./...
// 测试库里的两张表会被清空, 不要指向正式库。

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const acct = "123456789012"

func kvs(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}
func kvi(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

func chatRec(id string) *logspb.LogRecord {
	return &logspb.LogRecord{TimeUnixNano: uint64(time.Now().UnixNano()), Attributes: []*commonpb.KeyValue{
		kvs("kiro.event.name", evChat), kvs("kiro.message.id", id), kvs("kiro.user.id", "u1"),
		kvs("kiro.user.email", "a@example.com"), kvs("kiro.model.name", "auto"),
		kvs("kiro.tool_calls", `{"read_file":1}`), kvi("kiro.tool_call_count", 1),
	}}
}

func toolRec(id, msg, name, server string) *logspb.LogRecord {
	a := []*commonpb.KeyValue{
		kvs("kiro.event.name", evTool), kvs("kiro.tool.use.id", id), kvs("kiro.message.id", msg),
		kvs("kiro.user.id", "u1"), kvs("kiro.tool.name", name), kvs("kiro.tool.kind", "BUILTIN"),
		kvs("kiro.tool.outcome", "COMPLETED"), kvi("kiro.tool.duration_ms", 12),
	}
	if server != "" {
		a = append(a, kvs("kiro.mcp.server", server))
	}
	return &logspb.LogRecord{TimeUnixNano: uint64(time.Now().UnixNano()), Attributes: a}
}

func request(account string, recs ...*logspb.LogRecord) *collogspb.ExportLogsServiceRequest {
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kvs("kiro.account.id", account), kvs("kiro.profile.id", "P1")}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: recs}},
	}}}
}

// ---------- 过滤器 ----------

func TestFilter(t *testing.T) {
	evs := flatten(request(acct,
		chatRec("m1"),
		toolRec("t1", "m1", "read_file", ""),
		toolRec("t2", "m1", "mcp_jira_search", "jira"),
		&logspb.LogRecord{Attributes: []*commonpb.KeyValue{kvs("kiro.event.name", "kiro.test.connection")}},
	))
	cases := []struct {
		types, words, fields string
		want                 []bool // m1, t1, t2, test
	}{
		{"chat,tool", "", "", []bool{true, true, true, false}},
		{"tool", "", "", []bool{false, true, true, false}},
		{"chat", "", "", []bool{true, false, false, false}},
		// 不区分大小写
		{"chat,tool", "JIRA", "", []bool{false, false, true, false}},
		// chat 的 tool_calls 里也有 read_file
		{"chat,tool", "read_file", "", []bool{true, true, false, false}},
		// 只查指定字段
		{"chat,tool", "read_file", "kiro.tool.name", []bool{false, true, false, false}},
		{"chat,tool", "nomatch, jira", "kiro.mcp.server", []bool{false, false, true, false}},
	}
	for _, c := range cases {
		f := newFilter(c.types, c.words, c.fields)
		for i := range evs {
			if got := f.keep(&evs[i]); got != c.want[i] {
				t.Errorf("types=%q words=%q fields=%q event %d: got %v want %v", c.types, c.words, c.fields, i, got, c.want[i])
			}
		}
	}
}

// ---------- 暂存区和上传 ----------

type fakePutter struct {
	mu   sync.Mutex
	objs map[string][]byte
	fail bool
}

func (p *fakePutter) put(_ context.Context, key string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return fmt.Errorf("s3 down")
	}
	if p.objs == nil {
		p.objs = map[string][]byte{}
	}
	p.objs[key] = append([]byte(nil), body...)
	return nil
}

func gunzipLines(t *testing.T, b []byte) int {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(zr)
	return bytes.Count(raw, []byte{'\n'})
}

func TestSpoolBatchAndUpload(t *testing.T) {
	dir := t.TempDir()
	sp, err := newSpool(dir, 1000, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var lines [][]byte
	for i := 0; i < 2500; i++ {
		lines = append(lines, []byte(fmt.Sprintf(`{"n":%d}`, i)))
	}
	// 一次请求跨过 1000 条
	if err := sp.append(lines[:1700]); err != nil {
		t.Fatal(err)
	}
	if err := sp.append(lines[1700:]); err != nil {
		t.Fatal(err)
	}
	if n := sp.backlog(); n != 2 {
		t.Fatalf("ready files = %d, want 2", n)
	}

	p := &fakePutter{fail: true}
	if _, err := sp.uploadReady(context.Background(), p, "kiro-events", "h1"); err == nil {
		t.Fatal("want error when S3 is down")
	}
	if n := sp.backlog(); n != 2 {
		t.Fatalf("files must stay when upload fails, got %d", n)
	}

	p.fail = false
	if n, err := sp.uploadReady(context.Background(), p, "kiro-events", "h1"); err != nil || n != 2 {
		t.Fatalf("upload n=%d err=%v", n, err)
	}
	if sp.backlog() != 0 || len(p.objs) != 2 {
		t.Fatalf("backlog=%d objects=%d", sp.backlog(), len(p.objs))
	}
	for k, v := range p.objs {
		if !strings.HasPrefix(k, "kiro-events/dt=") || !strings.Contains(k, "/hour=") || !strings.HasSuffix(k, ".jsonl.gz") || !strings.Contains(k, "/h1-") {
			t.Errorf("bad key %s", k)
		}
		if n := gunzipLines(t, v); n != 1000 {
			t.Errorf("%s has %d lines, want 1000", k, n)
		}
	}

	// 剩下 500 条: 时间到了才切换
	sp.maxWait = 0
	sp.mu.Lock()
	if sp.count != 500 {
		t.Fatalf("current count %d", sp.count)
	}
	sp.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	go sp.timerLoop(ctx)
	deadline := time.Now().Add(15 * time.Second)
	for sp.backlog() == 0 && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	if sp.backlog() != 1 {
		t.Fatal("timer did not rotate the partial file")
	}
}

func TestSpoolRecoversAfterRestart(t *testing.T) {
	dir := t.TempDir()
	sp, _ := newSpool(dir, 1000, time.Minute)
	_ = sp.append([][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)})
	// 不关闭, 直接重启
	sp2, err := newSpool(dir, 1000, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if sp2.backlog() != 1 {
		t.Fatalf("leftover current.jsonl should become one ready file, backlog=%d", sp2.backlog())
	}
}

// ---------- HTTP ----------

func post(t *testing.T, s *server, token string, req *collogspb.ExportLogsServiceRequest) int {
	pb, _ := proto.Marshal(req)
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(pb)
	_ = w.Close()
	r := httptest.NewRequest(http.MethodPost, "/v1/logs", &gz)
	r.Header.Set("Content-Encoding", "gzip")
	r.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	s.handleLogs(rec, r)
	return rec.Code
}

// ---------- 数据库 ----------

func testDB(t *testing.T) *sql.DB {
	dsn := os.Getenv("TEST_DSN")
	if dsn == "" {
		t.Skip("TEST_DSN not set")
	}
	os.Setenv("DATABASE_DSN", dsn)
	db, err := openDB()
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range []string{"kiro_tool_call", "kiro_chat_message"} {
		if _, err := db.Exec("DELETE FROM " + tb); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func count(t *testing.T, db *sql.DB, q string) int {
	var n int
	if err := db.QueryRow(q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEndToEnd(t *testing.T) {
	db := testDB(t)
	tok := strings.Repeat("a", 40)
	sp, _ := newSpool(t.TempDir(), 1000, time.Minute)
	s := &server{tokens: [][]byte{[]byte(tok)}, account: acct, filter: newFilter("chat,tool", "", ""), db: db, spool: sp}

	if c := post(t, s, "wrong", request(acct, chatRec("x"))); c != 401 {
		t.Fatalf("want 401 got %d", c)
	}

	// 1200 条 chat: 超过一条 INSERT 的 500 行上限, 走分段
	var recs []*logspb.LogRecord
	for i := 0; i < 1200; i++ {
		recs = append(recs, chatRec(fmt.Sprintf("m%04d", i)))
	}
	recs = append(recs, toolRec("t1", "m0000", "read_file", ""), toolRec("t2", "m0001", "mcp_jira_search", "jira"))
	req := request(acct, recs...)
	req.ResourceLogs = append(req.ResourceLogs, request("999999999999", chatRec("evil")).ResourceLogs...)

	if c := post(t, s, tok, req); c != 200 {
		t.Fatalf("want 200 got %d", c)
	}
	// 重复投递
	if c := post(t, s, tok, req); c != 200 {
		t.Fatalf("dup want 200 got %d", c)
	}
	if n := count(t, db, "SELECT COUNT(*) FROM kiro_chat_message"); n != 1200 {
		t.Fatalf("chat rows %d", n)
	}
	if n := count(t, db, "SELECT COUNT(*) FROM kiro_tool_call"); n != 2 {
		t.Fatalf("tool rows %d", n)
	}
	if n := count(t, db, "SELECT COUNT(*) FROM kiro_chat_message WHERE message_id='evil'"); n != 0 {
		t.Fatal("other account stored")
	}
	if n := count(t, db, "SELECT COUNT(*) FROM kiro_tool_call t JOIN kiro_chat_message m USING (message_id)"); n != 2 {
		t.Fatalf("join %d", n)
	}
	// 暂存区: 两次各 1202 条本账号事件 = 2404 条, 别的账号的不进 S3
	if n := sp.backlog(); n != 2 {
		t.Fatalf("ready files %d", n)
	}
	sp.mu.Lock()
	cur := sp.count
	sp.mu.Unlock()
	if cur != 404 {
		t.Fatalf("current count %d", cur)
	}

	// 只要 jira 的工具调用
	for _, tb := range []string{"kiro_tool_call", "kiro_chat_message"} {
		_, _ = db.Exec("DELETE FROM " + tb)
	}
	s.filter = newFilter("tool", "jira", "kiro.mcp.server")
	if c := post(t, s, tok, req); c != 200 {
		t.Fatal(c)
	}
	if count(t, db, "SELECT COUNT(*) FROM kiro_chat_message") != 0 || count(t, db, "SELECT COUNT(*) FROM kiro_tool_call WHERE tool_use_id='t2'") != 1 ||
		count(t, db, "SELECT COUNT(*) FROM kiro_tool_call") != 1 {
		t.Fatal("filter not applied")
	}
}

func TestReplayFromS3FileAndOldFormat(t *testing.T) {
	db := testDB(t)
	f := newFilter("chat,tool", "", "")
	dir := t.TempDir()

	// S3 格式: 由暂存区 + 上传器产生
	sp, _ := newSpool(filepath.Join(dir, "spool"), 3, time.Minute)
	evs := flatten(request(acct, chatRec("r1"), toolRec("rt1", "r1", "read_file", ""), chatRec("r2")))
	var lines [][]byte
	for i := range evs {
		b, _ := json.Marshal(&evs[i])
		lines = append(lines, b)
	}
	_ = sp.append(lines)
	p := &fakePutter{}
	if _, err := sp.uploadReady(context.Background(), p, "p", "h"); err != nil {
		t.Fatal(err)
	}
	var gzPath string
	for _, v := range p.objs {
		gzPath = filepath.Join(dir, "x.jsonl.gz")
		_ = os.WriteFile(gzPath, v, 0o600)
	}
	if err := replay(context.Background(), db, gzPath, acct, f); err != nil {
		t.Fatal(err)
	}
	if count(t, db, "SELECT COUNT(*) FROM kiro_chat_message") != 2 || count(t, db, "SELECT COUNT(*) FROM kiro_tool_call") != 1 {
		t.Fatal("replay from S3 file")
	}
	// 数字字段补回来也对
	if count(t, db, "SELECT tool_ms FROM kiro_tool_call WHERE tool_use_id='rt1'") != 12 {
		t.Fatal("tool_ms lost on replay")
	}

	// 旧格式: 旧版本写在本地的整条 OTLP 请求
	old, _ := protojson.Marshal(request(acct, chatRec("old1")))
	oldPath := filepath.Join(dir, "old.jsonl")
	_ = os.WriteFile(oldPath, append(old, '\n'), 0o600)
	if err := replay(context.Background(), db, oldPath, acct, f); err != nil {
		t.Fatal(err)
	}
	if count(t, db, "SELECT COUNT(*) FROM kiro_chat_message WHERE message_id='old1'") != 1 {
		t.Fatal("replay old format")
	}
}

func TestPurge(t *testing.T) {
	db := testDB(t)
	evs := flatten(request(acct, chatRec("p1"), chatRec("p2"), toolRec("pt1", "p1", "read_file", "")))
	if _, err := store(context.Background(), db, evs, acct, newFilter("chat,tool", "", "")); err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec("UPDATE kiro_chat_message SET ingested_at = UTC_TIMESTAMP(6) - INTERVAL 100 DAY WHERE message_id='p1'")
	_, _ = db.Exec("UPDATE kiro_tool_call SET ingested_at = UTC_TIMESTAMP(6) - INTERVAL 100 DAY")
	cutoff := time.Now().UTC().AddDate(0, 0, -90)
	n1, err := purgeTable(context.Background(), db, "kiro_chat_message", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	n2, _ := purgeTable(context.Background(), db, "kiro_tool_call", cutoff)
	if n1 != 1 || n2 != 1 || count(t, db, "SELECT COUNT(*) FROM kiro_chat_message WHERE message_id='p2'") != 1 {
		t.Fatalf("purge chat=%d tool=%d", n1, n2)
	}
}

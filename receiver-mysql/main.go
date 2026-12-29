// kiro-receiver (MySQL 版): 接收 Kiro 实时事件(OTLP logs, HTTP/protobuf, gzip)。
//
//   - 本账号的全部事件: 写本地暂存区, 每满 BATCH_SIZE 条(或 BATCH_MAX_WAIT)压缩成一个文件上传到 S3
//   - 经过过滤的事件: 拍平写入 MySQL(不存原始数据)
//   - 每小时删除 MySQL 里入库超过 RETENTION_DAYS 天的行
//
// 运行:   kiro-receiver
// 补数据: kiro-receiver -replay <文件>   (S3 下载的 .jsonl.gz, 或旧版本的本地 .jsonl)
//
// 环境变量:
//
//	LISTEN_ADDR         监听地址, 默认 :8080
//	AUTH_TOKEN          Kiro 密钥里 Bearer 后面的 token (必填, 至少 32 位)
//	AUTH_TOKEN_NEXT     换 token 时临时填新 token, 两个都接受 (可选)
//	EXPECTED_ACCOUNT_ID 只接收这个 AWS 账号(Kiro profile 所在账号)的数据, 12 位数字 (必填)
//	DATABASE_DSN        user:pass@tcp(host:3306)/db?tls=rds (必填)
//	DB_CA_FILE          RDS 根证书文件, 设了就注册名为 rds 的 TLS 配置 (DSN 里用 tls=rds)
//	AWS_REGION          S3 桶所在区域 (必填)
//	S3_BUCKET           存原始事件的 S3 桶 (必填)
//	S3_PREFIX           S3 里的目录前缀, 默认 kiro-events
//	SPOOL_DIR           本地暂存目录, 默认 /data/kiro-spool
//	BATCH_SIZE          每个 S3 文件最多几条事件, 默认 1000
//	BATCH_MAX_WAIT      没写满也最多等多久就上传, 默认 5m
//	EVENT_TYPES         写进 MySQL 的事件类型: chat、tool, 逗号分隔, 默认 chat,tool
//	FILTER_KEYWORDS     只把包含任一关键字的事件写进 MySQL, 逗号分隔, 不区分大小写; 空 = 不过滤
//	FILTER_FIELDS       关键字只在这些字段里找, 例如 kiro.tool.name,kiro.mcp.server; 空 = 所有字符串字段
//	RETENTION_DAYS      MySQL 保留多少天, 默认 90; 0 = 不删除
package main

import (
	"compress/gzip"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxBodyBytes     = 32 << 20  // 压缩后最大 32 MB
	maxInflatedBytes = 256 << 20 // 解压后最大 256 MB
)

type server struct {
	tokens  [][]byte
	account string
	filter  *filter
	db      *sql.DB
	spool   *spool
}

func (s *server) authorized(r *http.Request) bool {
	got := []byte(r.Header.Get("Authorization"))
	ok := 0
	for _, t := range s.tokens {
		ok |= subtle.ConstantTimeCompare(got, append([]byte("Bearer "), t...))
	}
	return ok == 1
}

func readBody(r *http.Request, w http.ResponseWriter) ([]byte, error) {
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var rd io.Reader = body
	if r.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(body)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		rd = gz
	}
	data, err := io.ReadAll(io.LimitReader(rd, maxInflatedBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxInflatedBytes {
		return nil, errors.New("inflated body too large")
	}
	return data, nil
}

func (s *server) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	data, err := readBody(r, w)
	if err != nil {
		log.Printf("read body: %v", err)
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	req := &collogspb.ExportLogsServiceRequest{}
	if err := proto.Unmarshal(data, req); err != nil {
		log.Printf("decode protobuf: %v", err)
		http.Error(w, "bad protobuf", http.StatusBadRequest)
		return
	}
	evs := flatten(req)

	// 1. 本账号的全部事件写进暂存区(之后上传 S3)。失败回 503, 让 Kiro 重试。
	var lines [][]byte
	rejected := 0
	for i := range evs {
		if evs[i].account() != s.account {
			rejected++
			continue
		}
		b, _ := json.Marshal(&evs[i])
		lines = append(lines, b)
	}
	if err := s.spool.append(lines); err != nil {
		log.Printf("SPOOL WRITE FAILED: %v", err)
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	if rejected > 0 {
		log.Printf("WARNING: %d records from another account were dropped (client %s)",
			rejected, r.Header.Get("X-Forwarded-For"))
	}

	// 2. 过滤后写库。失败只记日志, 照样回 200, 之后用 -replay 从 S3 文件补。
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	c, err := store(ctx, s.db, evs, s.account, s.filter)
	if err != nil {
		log.Printf("DB WRITE FAILED (replay from S3 files of %s UTC): %v", time.Now().UTC().Format("2006-01-02 15h"), err)
	} else {
		log.Printf("ok chat=%d tool=%d filtered=%d skipped=%d rejected=%d spooled=%d",
			c.chat, c.tool, c.filtered, c.skipped, c.rejected, len(lines))
	}

	resp, _ := proto.Marshal(&collogspb.ExportLogsServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(resp)
}

// replay 把一个文件重新写进 MySQL。过滤规则和正常接收时一样。
func replay(ctx context.Context, db *sql.DB, path, account string, f *filter) error {
	var total counts
	lines := 0
	err := readLines(path, func(line []byte) error {
		lines++
		evs, err := parseLine(line)
		if err != nil {
			return err
		}
		c, err := store(ctx, db, evs, account, f)
		total.chat += c.chat
		total.tool += c.tool
		total.filtered += c.filtered
		total.skipped += c.skipped
		total.rejected += c.rejected
		return err
	})
	if err != nil {
		return err
	}
	log.Printf("replay done: lines=%d chat=%d tool=%d filtered=%d skipped=%d rejected=%d (已存在的行由主键跳过)",
		lines, total.chat, total.tool, total.filtered, total.skipped, total.rejected)
	return nil
}

// ---------- 配置 ----------

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getint(k string, def int) int {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		log.Fatalf("%s must be a non-negative integer, got %q", k, v)
	}
	return n
}

func openDB() (*sql.DB, error) {
	dsn := os.Getenv("DATABASE_DSN")
	if dsn == "" {
		return nil, errors.New("DATABASE_DSN is required")
	}
	if ca := os.Getenv("DB_CA_FILE"); ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("DB_CA_FILE: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("DB_CA_FILE: no certificates found")
		}
		if err := mysql.RegisterTLSConfig("rds", &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}); err != nil {
			return nil, err
		}
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("DATABASE_DSN: %w", err)
	}
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	cfg.Params["time_zone"] = "'+00:00'"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	return db, nil
}

func main() {
	replayFile := flag.String("replay", "", "把一个文件(.jsonl 或 .jsonl.gz)重新写入数据库")
	flag.Parse()

	account := os.Getenv("EXPECTED_ACCOUNT_ID")
	if len(account) != 12 {
		log.Fatal("EXPECTED_ACCOUNT_ID is required (12-digit AWS account ID)")
	}
	f := newFilter(getenv("EVENT_TYPES", "chat,tool"), os.Getenv("FILTER_KEYWORDS"), os.Getenv("FILTER_FIELDS"))
	if len(f.types) == 0 {
		log.Fatal("EVENT_TYPES must contain chat, tool, or both")
	}
	db, err := openDB()
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	if *replayFile != "" {
		if err := replay(ctx, db, *replayFile, account, f); err != nil {
			log.Fatalf("replay: %v", err)
		}
		return
	}

	var tokens [][]byte
	for _, k := range []string{"AUTH_TOKEN", "AUTH_TOKEN_NEXT"} {
		t := os.Getenv(k)
		if t == "" {
			continue
		}
		if len(t) < 32 {
			log.Fatalf("%s must be at least 32 chars", k)
		}
		tokens = append(tokens, []byte(t))
	}
	if os.Getenv("AUTH_TOKEN") == "" {
		log.Fatal("AUTH_TOKEN is required (at least 32 chars)")
	}
	bucket, region := os.Getenv("S3_BUCKET"), os.Getenv("AWS_REGION")
	if bucket == "" || region == "" {
		log.Fatal("S3_BUCKET and AWS_REGION are required")
	}
	batch := getint("BATCH_SIZE", 1000)
	if batch < 1 {
		log.Fatal("BATCH_SIZE must be at least 1")
	}
	maxWait, err := time.ParseDuration(getenv("BATCH_MAX_WAIT", "5m"))
	if err != nil || maxWait < 10*time.Second {
		log.Fatal("BATCH_MAX_WAIT must be a duration of at least 10s, e.g. 5m")
	}
	sp, err := newSpool(getenv("SPOOL_DIR", "/data/kiro-spool"), batch, maxWait)
	if err != nil {
		log.Fatalf("spool: %v", err)
	}
	put, err := newS3Putter(ctx, region, bucket)
	if err != nil {
		log.Fatalf("s3: %v", err)
	}
	host, _ := os.Hostname()
	prefix := getenv("S3_PREFIX", "kiro-events")
	go sp.timerLoop(ctx)
	go sp.uploadLoop(ctx, put, prefix, host)
	if days := getint("RETENTION_DAYS", 90); days > 0 {
		go purgeLoop(ctx, db, days)
	}

	s := &server{tokens: tokens, account: account, filter: f, db: db, spool: sp}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/logs", s.handleLogs)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/statusz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, "s3_backlog_files=%d\n", sp.backlog())
	})

	addr := getenv("LISTEN_ADDR", ":8080")
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      60 * time.Second,
	}
	log.Printf("listening on %s; s3://%s/%s batch=%d maxWait=%s; mysql filter: %s; retention=%dd",
		addr, bucket, prefix, batch, maxWait, f, getint("RETENTION_DAYS", 90))
	log.Fatal(srv.ListenAndServe())
}

package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// spool 是本地暂存区: 事件先追加到 current.jsonl, 满 batchSize 条或满 maxWait,
// 就把文件移到 ready/, 由上传器压缩后传到 S3, 上传成功再删掉。
// 程序重启或 S3 暂时不可用时, 数据都还在本地, 不会丢。
type spool struct {
	mu        sync.Mutex
	dir       string
	batchSize int
	maxWait   time.Duration
	cur       *os.File
	count     int
	opened    time.Time
	seq       int
	ready     chan struct{}
}

func newSpool(dir string, batchSize int, maxWait time.Duration) (*spool, error) {
	if err := os.MkdirAll(filepath.Join(dir, "ready"), 0o750); err != nil {
		return nil, err
	}
	s := &spool{dir: dir, batchSize: batchSize, maxWait: maxWait, ready: make(chan struct{}, 1)}
	// 上次退出时没写满的文件, 直接当成一个批次上传
	if fi, err := os.Stat(s.curPath()); err == nil && fi.Size() > 0 {
		s.mu.Lock()
		err := s.rotateLocked()
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *spool) curPath() string { return filepath.Join(s.dir, "current.jsonl") }

// append 写入若干行(每行一条事件)。写满一批就切换文件。返回后数据已经落盘。
func (s *spool) append(lines [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(lines) > 0 {
		if s.cur == nil {
			f, err := os.OpenFile(s.curPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
			if err != nil {
				return err
			}
			s.cur, s.count, s.opened = f, 0, time.Now()
		}
		n := min(len(lines), s.batchSize-s.count)
		var buf bytes.Buffer
		for _, l := range lines[:n] {
			buf.Write(l)
			buf.WriteByte('\n')
		}
		if _, err := s.cur.Write(buf.Bytes()); err != nil {
			return err
		}
		if err := s.cur.Sync(); err != nil {
			return err
		}
		s.count += n
		lines = lines[n:]
		if s.count >= s.batchSize {
			if err := s.rotateLocked(); err != nil {
				return err
			}
		}
	}
	return nil
}

// rotateLocked 把 current.jsonl 移到 ready/<纳秒时间>-<序号>.jsonl。调用前要持有锁。
func (s *spool) rotateLocked() error {
	if s.cur != nil {
		if err := s.cur.Close(); err != nil {
			return err
		}
		s.cur = nil
	}
	s.seq++
	name := fmt.Sprintf("%d-%06d.jsonl", time.Now().UnixNano(), s.seq)
	if err := os.Rename(s.curPath(), filepath.Join(s.dir, "ready", name)); err != nil && !os.IsNotExist(err) {
		return err
	}
	s.count = 0
	select {
	case s.ready <- struct{}{}:
	default:
	}
	return nil
}

// timerLoop 每 10 秒看一次: 当前文件有数据且已经开了 maxWait, 就切换。
func (s *spool) timerLoop(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.mu.Lock()
		if s.cur != nil && s.count > 0 && time.Since(s.opened) >= s.maxWait {
			if err := s.rotateLocked(); err != nil {
				log.Printf("SPOOL ROTATE FAILED: %v", err)
			}
		}
		s.mu.Unlock()
	}
}

// ---------- 上传到 S3 ----------

type putter interface {
	put(ctx context.Context, key string, body []byte) error
}

type s3Putter struct {
	client *s3.Client
	bucket string
}

func newS3Putter(ctx context.Context, region, bucket string) (*s3Putter, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		return nil, err
	}
	return &s3Putter{client: s3.NewFromConfig(cfg), bucket: bucket}, nil
}

func (p *s3Putter) put(ctx context.Context, key string, body []byte) error {
	_, err := p.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(p.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String("application/gzip"),
	})
	return err
}

// s3Key: <prefix>/dt=2026-12-29/hour=01/<主机名>-<纳秒时间>-<序号>.jsonl.gz
// 日期和小时取文件切换的时间(UTC)。
func s3Key(prefix, host, file string) string {
	base := strings.TrimSuffix(file, ".jsonl")
	t := time.Now().UTC()
	if ns, err := strconv.ParseInt(strings.SplitN(base, "-", 2)[0], 10, 64); err == nil {
		t = time.Unix(0, ns).UTC()
	}
	return fmt.Sprintf("%s/dt=%s/hour=%02d/%s-%s.jsonl.gz",
		strings.Trim(prefix, "/"), t.Format("2006-01-02"), t.Hour(), host, base)
}

// uploadLoop 把 ready/ 里的文件按顺序压缩上传, 成功就删除。失败就等一会儿再试。
func (s *spool) uploadLoop(ctx context.Context, p putter, prefix, host string) {
	backoff := 5 * time.Second
	for {
		n, err := s.uploadReady(ctx, p, prefix, host)
		if err != nil {
			log.Printf("S3 UPLOAD FAILED (will retry in %s): %v", backoff, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 5*time.Minute)
			continue
		}
		backoff = 5 * time.Second
		if n > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.ready:
		case <-time.After(30 * time.Second):
		}
	}
}

func (s *spool) uploadReady(ctx context.Context, p putter, prefix, host string) (int, error) {
	files, err := filepath.Glob(filepath.Join(s.dir, "ready", "*.jsonl"))
	if err != nil {
		return 0, err
	}
	sort.Strings(files)
	for i, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return i, err
		}
		var gz bytes.Buffer
		w := gzip.NewWriter(&gz)
		if _, err := w.Write(raw); err != nil {
			return i, err
		}
		if err := w.Close(); err != nil {
			return i, err
		}
		key := s3Key(prefix, host, filepath.Base(f))
		ctx2, cancel := context.WithTimeout(ctx, 60*time.Second)
		err = p.put(ctx2, key, gz.Bytes())
		cancel()
		if err != nil {
			return i, fmt.Errorf("%s: %w", key, err)
		}
		if err := os.Remove(f); err != nil {
			return i, err
		}
		log.Printf("s3 uploaded %s (%d events, %d KB)", key, bytes.Count(raw, []byte{'\n'}), gz.Len()/1024)
	}
	return len(files), nil
}

// backlog 返回还没上传的文件数, 给 /healthz 和日志用。
func (s *spool) backlog() int {
	files, _ := filepath.Glob(filepath.Join(s.dir, "ready", "*.jsonl"))
	return len(files)
}

// readLines 读一个补数据文件(.jsonl 或 .jsonl.gz)的每一行。
func readLines(path string, fn func(line []byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var sc *bufio.Scanner
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return err
		}
		defer gz.Close()
		sc = bufio.NewScanner(gz)
	} else {
		sc = bufio.NewScanner(f)
	}
	sc.Buffer(make([]byte, 1<<20), 512<<20)
	n := 0
	for sc.Scan() {
		n++
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		if err := fn(sc.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
	}
	return sc.Err()
}

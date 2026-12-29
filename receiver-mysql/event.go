package main

import (
	"encoding/json"
	"strings"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	evChat = "kiro.chat.message"
	evTool = "kiro.tool.call"
)

// event 是一条拍平后的事件。S3 里每行存一条, 补数据时也读回这个格式。
type event struct {
	Time       time.Time      `json:"time"`
	Resource   map[string]any `json:"resource"`
	Attributes map[string]any `json:"attributes"`
}

func (e *event) name() string { s, _ := e.Attributes["kiro.event.name"].(string); return s }

func (e *event) account() string { s, _ := e.Resource["kiro.account.id"].(string); return s }

// flatten 把 OTLP 请求拍平成事件列表。
func flatten(req *collogspb.ExportLogsServiceRequest) []event {
	var out []event
	for _, rl := range req.GetResourceLogs() {
		res := toMap(rl.GetResource().GetAttributes())
		for _, sl := range rl.GetScopeLogs() {
			for _, lr := range sl.GetLogRecords() {
				ts := lr.GetTimeUnixNano()
				if ts == 0 {
					ts = lr.GetObservedTimeUnixNano()
				}
				t := time.Now().UTC()
				if ts != 0 {
					t = time.Unix(0, int64(ts)).UTC()
				}
				out = append(out, event{Time: t, Resource: res, Attributes: toMap(lr.GetAttributes())})
			}
		}
	}
	return out
}

func toMap(kvs []*commonpb.KeyValue) map[string]any {
	m := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		m[kv.GetKey()] = anyValue(kv.GetValue())
	}
	return m
}

func anyValue(v *commonpb.AnyValue) any {
	if v == nil {
		return nil
	}
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	default:
		b, _ := protojson.Marshal(v)
		return string(b)
	}
}

// parseLine 读一行补数据的输入。支持两种格式:
// 本程序写进 S3 的拍平事件, 以及旧版本写在本地的整条 OTLP 请求(带 resourceLogs)。
func parseLine(line []byte) ([]event, error) {
	if strings.Contains(string(line[:min(len(line), 64)]), "resourceLogs") {
		req := &collogspb.ExportLogsServiceRequest{}
		if err := protojson.Unmarshal(line, req); err != nil {
			return nil, err
		}
		return flatten(req), nil
	}
	var e event
	if err := json.Unmarshal(line, &e); err != nil {
		return nil, err
	}
	return []event{e}, nil
}

// ---------- 过滤 ----------

// filter 决定哪些事件写进 MySQL。S3 不经过它, 存全部事件。
type filter struct {
	types  map[string]bool // 要采集的事件类型
	words  []string        // 小写关键字; 空 = 不按关键字过滤
	fields map[string]bool // 关键字只在这些字段里找; nil = 所有字符串字段
}

func newFilter(types, words, fields string) *filter {
	f := &filter{types: map[string]bool{}}
	for _, t := range splitList(types) {
		switch t {
		case "chat":
			f.types[evChat] = true
		case "tool":
			f.types[evTool] = true
		}
	}
	for _, w := range splitList(words) {
		f.words = append(f.words, strings.ToLower(w))
	}
	if fl := splitList(fields); len(fl) > 0 {
		f.fields = map[string]bool{}
		for _, k := range fl {
			f.fields[k] = true
		}
	}
	return f
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// keep 返回 true 表示这条事件要写进 MySQL。
func (f *filter) keep(e *event) bool {
	if !f.types[e.name()] {
		return false
	}
	if len(f.words) == 0 {
		return true
	}
	for k, v := range e.Attributes {
		if f.fields != nil && !f.fields[k] {
			continue
		}
		s, ok := v.(string)
		if !ok {
			continue
		}
		s = strings.ToLower(s)
		for _, w := range f.words {
			if strings.Contains(s, w) {
				return true
			}
		}
	}
	return false
}

func (f *filter) String() string {
	var ts []string
	for t := range f.types {
		ts = append(ts, t)
	}
	return "types=" + strings.Join(ts, ",") + " keywords=" + strings.Join(f.words, ",")
}

// ---------- 取属性值 ----------
// 没有值时返回 nil, 写库时就是 NULL。补数据时数字会是 float64, 这里都能处理。

type attrs map[string]any

func (a attrs) str(k string) any {
	if s, ok := a[k].(string); ok {
		return s
	}
	return nil
}

func (a attrs) i64(k string) any {
	switch v := a[k].(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return nil
}

func (a attrs) f64(k string) any {
	switch v := a[k].(type) {
	case float64:
		return v
	case int64:
		return float64(v)
	}
	return nil
}

func (a attrs) boolean(k string) any {
	if b, ok := a[k].(bool); ok {
		return b
	}
	return nil
}

func (a attrs) jsonText(k string) any {
	s, ok := a[k].(string)
	if !ok || !json.Valid([]byte(s)) {
		return nil
	}
	return s
}

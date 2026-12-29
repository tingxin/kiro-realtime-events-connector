package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"
)

var chatCols = []string{
	"message_id", "event_time", "profile_id", "user_id", "user_email", "client_type", "client_version",
	"model_name", "conversation_id", "root_conversation_id", "agent_mode", "credits_used",
	"credits_overage", "tool_call_count", "tool_calls", "is_subagent", "answer_cut_off",
	"response_ms", "subscription_tier", "usage_limit",
}

var toolCols = []string{
	"tool_use_id", "message_id", "event_time", "profile_id", "user_id", "conversation_id", "client_type",
	"tool_name", "tool_kind", "tool_outcome", "tool_ms", "agent_mode", "error_type", "mcp_server", "skill_name",
}

// 一条 INSERT 最多带多少行。MySQL 每条语句最多 65535 个参数, 500 x 20 列远低于这个数。
const insertChunk = 500

type counts struct{ chat, tool, filtered, skipped, rejected int }

// buildRows 把事件分成两张表的行。不属于本账号的事件计入 rejected, 被过滤器去掉的计入 filtered。
func buildRows(evs []event, account string, f *filter) (chat, tool [][]any, c counts) {
	for i := range evs {
		e := &evs[i]
		if e.account() != account {
			c.rejected++
			continue
		}
		name := e.name()
		if name != evChat && name != evTool {
			c.skipped++ // 控制台的测试记录, 或以后新增的事件类型
			continue
		}
		if !f.keep(e) {
			c.filtered++
			continue
		}
		a := attrs(e.Attributes)
		profile := attrs(e.Resource).str("kiro.profile.id")
		if name == evChat {
			if a.str("kiro.message.id") == nil || a.str("kiro.user.id") == nil {
				c.skipped++
				continue
			}
			chat = append(chat, []any{
				a.str("kiro.message.id"), e.Time, profile, a.str("kiro.user.id"), a.str("kiro.user.email"),
				a.str("kiro.client.type"), a.str("kiro.client.version"), a.str("kiro.model.name"),
				a.str("kiro.conversation.id"), a.str("kiro.root_conversation_id"), a.str("kiro.agent_mode"),
				a.f64("kiro.credits.used"), a.f64("kiro.credits.overage"), a.i64("kiro.tool_call_count"),
				a.jsonText("kiro.tool_calls"), a.boolean("kiro.request.subagent"), a.boolean("kiro.answer.cut_off"),
				a.i64("kiro.response.duration_ms"), a.str("kiro.subscription.tier"), a.i64("kiro.usage.limit"),
			})
			c.chat++
			continue
		}
		if a.str("kiro.tool.use.id") == nil || a.str("kiro.message.id") == nil || a.str("kiro.user.id") == nil {
			c.skipped++
			continue
		}
		tool = append(tool, []any{
			a.str("kiro.tool.use.id"), a.str("kiro.message.id"), e.Time, profile, a.str("kiro.user.id"),
			a.str("kiro.conversation.id"), a.str("kiro.client.type"), a.str("kiro.tool.name"),
			a.str("kiro.tool.kind"), a.str("kiro.tool.outcome"), a.i64("kiro.tool.duration_ms"),
			a.str("kiro.tool.agent_mode"), a.str("kiro.error.type"), a.str("kiro.mcp.server"), a.str("kiro.skill.name"),
		})
		c.tool++
	}
	return chat, tool, c
}

// store 把事件写进 MySQL, 一个事务里用多行 INSERT。重复的行由主键跳过。
func store(ctx context.Context, db *sql.DB, evs []event, account string, f *filter) (counts, error) {
	chat, tool, c := buildRows(evs, account, f)
	if len(chat)+len(tool) == 0 {
		return c, nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return c, err
	}
	if err := insertRows(ctx, tx, "kiro_chat_message", chatCols, chat); err != nil {
		_ = tx.Rollback()
		return c, err
	}
	if err := insertRows(ctx, tx, "kiro_tool_call", toolCols, tool); err != nil {
		_ = tx.Rollback()
		return c, err
	}
	return c, tx.Commit()
}

func insertRows(ctx context.Context, tx *sql.Tx, table string, cols []string, rows [][]any) error {
	ph := "(" + strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",") + ")"
	for start := 0; start < len(rows); start += insertChunk {
		part := rows[start:min(start+insertChunk, len(rows))]
		q := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s ON DUPLICATE KEY UPDATE %s = %s",
			table, strings.Join(cols, ","), strings.TrimSuffix(strings.Repeat(ph+",", len(part)), ","), cols[0], cols[0])
		args := make([]any, 0, len(part)*len(cols))
		for _, r := range part {
			args = append(args, r...)
		}
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

// ---------- 定期删除旧数据 ----------

const purgeBatch = 5000

// purgeLoop 每小时删除一次入库超过 days 天的行。每批 5000 行, 批与批之间稍停, 不拖慢写入。
func purgeLoop(ctx context.Context, db *sql.DB, days int) {
	t := time.NewTimer(time.Minute)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cutoff := time.Now().UTC().AddDate(0, 0, -days)
		for _, table := range []string{"kiro_chat_message", "kiro_tool_call"} {
			n, err := purgeTable(ctx, db, table, cutoff)
			if err != nil {
				log.Printf("PURGE FAILED %s: %v", table, err)
			} else if n > 0 {
				log.Printf("purge %s: deleted %d rows older than %s", table, n, cutoff.Format(time.RFC3339))
			}
		}
		t.Reset(time.Hour)
	}
}

func purgeTable(ctx context.Context, db *sql.DB, table string, cutoff time.Time) (int64, error) {
	var total int64
	for {
		res, err := db.ExecContext(ctx,
			"DELETE FROM "+table+" WHERE ingested_at < ? ORDER BY ingested_at LIMIT ?", cutoff, purgeBatch)
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < purgeBatch {
			return total, nil
		}
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

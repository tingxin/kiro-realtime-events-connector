-- Kiro 实时事件入库表 (MySQL 8.0+)
-- 用法: mysql -h <RDS_HOST> -u <管理账号> -p <库名> < schema.sql
-- 账号和密码不在这里建, 见部署脚本 deploy/ec2-2-receiver.sh
-- 原始事件不存在数据库里, 完整数据在 S3 (见 S3_BUCKET)

CREATE TABLE IF NOT EXISTS kiro_chat_message (
  message_id           VARCHAR(191) NOT NULL,
  event_time           DATETIME(6)  NOT NULL,
  ingested_at          DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  profile_id           VARCHAR(191) NULL,
  user_id              VARCHAR(191) NOT NULL,
  user_email           VARCHAR(320) NULL,
  client_type          VARCHAR(64)  NULL,
  client_version       VARCHAR(128) NULL,
  model_name           VARCHAR(191) NULL,
  conversation_id      VARCHAR(191) NULL,
  root_conversation_id VARCHAR(191) NULL,
  agent_mode           VARCHAR(64)  NULL,
  credits_used         DOUBLE       NULL,
  credits_overage      DOUBLE       NULL,
  tool_call_count      BIGINT       NULL,
  tool_calls           JSON         NULL,
  is_subagent          BOOLEAN      NULL,
  answer_cut_off       BOOLEAN      NULL,
  response_ms          BIGINT       NULL,
  subscription_tier    VARCHAR(64)  NULL,
  usage_limit          BIGINT       NULL,
  PRIMARY KEY (message_id),
  KEY idx_chat_ingested (ingested_at),
  KEY idx_chat_user_time (user_id, event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS kiro_tool_call (
  tool_use_id     VARCHAR(191) NOT NULL,
  message_id      VARCHAR(191) NOT NULL,
  event_time      DATETIME(6)  NOT NULL,
  ingested_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  profile_id      VARCHAR(191) NULL,
  user_id         VARCHAR(191) NOT NULL,
  conversation_id VARCHAR(191) NULL,
  client_type     VARCHAR(64)  NULL,
  tool_name       VARCHAR(512) NULL,
  tool_kind       VARCHAR(32)  NULL,
  tool_outcome    VARCHAR(32)  NULL,
  tool_ms         BIGINT       NULL,
  agent_mode      VARCHAR(64)  NULL,
  error_type      VARCHAR(191) NULL,
  mcp_server      VARCHAR(191) NULL,
  skill_name      VARCHAR(191) NULL,
  PRIMARY KEY (tool_use_id),
  KEY idx_tool_ingested (ingested_at),
  KEY idx_tool_kind_time (tool_kind, tool_outcome, event_time),
  KEY idx_tool_message (message_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

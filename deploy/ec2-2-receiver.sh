#!/bin/bash
# 在 EC2-2 上用 root 执行(由 ssmrun.sh 发过来)。可以重复执行。
# 做的事: 装软件 -> 编译接收程序 -> 建表和账号 -> 写配置 -> 启动服务 -> 本机测试
# 需要的变量(由 ssmrun.sh 的 SSM_VARS 传入):
#   REGION ACCOUNT RDS_HOST RDS_DB RDS_ADMIN_SECRET_ARN
#   EVENTS_SECRET_ARN WRITER_SECRET_ARN READER_SECRET_ARN S3_BUCKET SRC_B64
# 可选变量(不传就用默认值):
#   S3_PREFIX(kiro-events) BATCH_SIZE(1000) BATCH_MAX_WAIT(5m)
#   EVENT_TYPES(chat,tool) FILTER_KEYWORDS(空) FILTER_FIELDS(空) RETENTION_DAYS(90)
set -euo pipefail
for v in REGION ACCOUNT RDS_HOST RDS_DB RDS_ADMIN_SECRET_ARN EVENTS_SECRET_ARN WRITER_SECRET_ARN READER_SECRET_ARN S3_BUCKET SRC_B64; do
  [ -n "${!v:-}" ] || { echo "缺少变量 $v"; exit 1; }
done
S3_PREFIX=${S3_PREFIX:-kiro-events}
BATCH_SIZE=${BATCH_SIZE:-1000}
BATCH_MAX_WAIT=${BATCH_MAX_WAIT:-5m}
EVENT_TYPES=${EVENT_TYPES:-chat,tool}
FILTER_KEYWORDS=${FILTER_KEYWORDS:-}
FILTER_FIELDS=${FILTER_FIELDS:-}
RETENTION_DAYS=${RETENTION_DAYS:-90}
export AWS_DEFAULT_REGION=$REGION HOME=/root
secret() { aws secretsmanager get-secret-value --secret-id "$1" --query SecretString --output text; }
jget()   { python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
CA=/etc/kiro-receiver/rds-global-bundle.pem

echo "== 1/6 安装软件"
# AL2023 没有 mysql 客户端包, 用 mariadb105。connector-c 提供 MySQL 8 默认的 caching_sha2_password 登录插件
dnf install -y -q golang mariadb105 >/dev/null
dnf install -y -q mariadb-connector-c >/dev/null 2>&1 || true
go version; mysql --version

echo "== 2/6 编译接收程序"
mkdir -p /opt/kiro-receiver/src /etc/kiro-receiver
rm -rf /opt/kiro-receiver/src/*
echo "$SRC_B64" | base64 -d | tar -C /opt/kiro-receiver/src -xzf -
# go.mod 要求 Go 1.26; 系统的 Go 更旧时, GOTOOLCHAIN=auto 会自动下载(需要能上网)
( cd /opt/kiro-receiver/src && GOPATH=/root/go GOCACHE=/root/.cache/go-build GOTOOLCHAIN=auto \
    CGO_ENABLED=0 go build -o /usr/local/bin/kiro-receiver.new . )
install -m 0755 /usr/local/bin/kiro-receiver.new /usr/local/bin/kiro-receiver
rm -f /usr/local/bin/kiro-receiver.new

echo "== 3/6 下载 RDS 根证书(连 RDS 用 TLS)"
curl -sSf -o $CA https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
chmod 644 $CA

echo "== 4/6 建表和账号"
umask 077
ADMIN_JSON=$(secret "$RDS_ADMIN_SECRET_ARN")
WRITER_PW=$(secret "$WRITER_SECRET_ARN" | jget password)
READER_PW=$(secret "$READER_SECRET_ARN" | jget password)
trap 'rm -f /root/.kiro-admin.cnf /root/.kiro-writer.cnf' EXIT
# 管理密码由 RDS 生成, 可能带特殊字符, 用 python 写 option 文件并转义
mkcnf() {  # mkcnf <文件> <user> <password>
  python3 - "$1" "$2" "$3" "$RDS_HOST" "$CA" <<'PY'
import sys
f, user, pw, host, ca = sys.argv[1:]
esc = lambda s: s.replace('\\', '\\\\').replace('"', '\\"')
open(f, 'w').write(f'[client]\nhost="{host}"\nuser="{esc(user)}"\npassword="{esc(pw)}"\nssl-ca="{ca}"\nssl-verify-server-cert\n')
PY
}
mkcnf /root/.kiro-admin.cnf "$(echo "$ADMIN_JSON" | jget username)" "$(echo "$ADMIN_JSON" | jget password)"
mysql --defaults-file=/root/.kiro-admin.cnf "$RDS_DB" < /opt/kiro-receiver/src/schema.sql
# 旧版本的表里有 raw 列。原始数据现在只存 S3, 把这一列删掉
for t in kiro_chat_message kiro_tool_call; do
  has=$(mysql --defaults-file=/root/.kiro-admin.cnf -N -e "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='$RDS_DB' AND TABLE_NAME='$t' AND COLUMN_NAME='raw'")
  if [ "$has" = 1 ]; then
    echo "  删除 $t.raw 列"
    mysql --defaults-file=/root/.kiro-admin.cnf "$RDS_DB" -e "ALTER TABLE $t DROP COLUMN raw"
  fi
done
# 写入和只读两个密码都是 hex, 可以直接放进 SQL
# INSERT ... ON DUPLICATE KEY UPDATE 需要 UPDATE 权限; 定期删除旧数据需要 DELETE 权限
mysql --defaults-file=/root/.kiro-admin.cnf <<SQL
CREATE USER IF NOT EXISTS 'kiro_writer'@'%' IDENTIFIED BY '$WRITER_PW' REQUIRE SSL;
ALTER USER 'kiro_writer'@'%' IDENTIFIED BY '$WRITER_PW' REQUIRE SSL;
CREATE USER IF NOT EXISTS 'kiro_reader'@'%' IDENTIFIED BY '$READER_PW' REQUIRE SSL;
ALTER USER 'kiro_reader'@'%' IDENTIFIED BY '$READER_PW' REQUIRE SSL;
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$RDS_DB\`.kiro_chat_message TO 'kiro_writer'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$RDS_DB\`.kiro_tool_call    TO 'kiro_writer'@'%';
GRANT SELECT ON \`$RDS_DB\`.* TO 'kiro_reader'@'%';
SQL
mkcnf /root/.kiro-writer.cnf kiro_writer "$WRITER_PW"
mysql --defaults-file=/root/.kiro-writer.cnf "$RDS_DB" -N -e 'SELECT CONCAT("writer ok, rows=", COUNT(*)) FROM kiro_chat_message'

echo "== 5/6 写配置, 启动服务"
TOKEN=$(secret "$EVENTS_SECRET_ARN" | jget OTEL_EXPORTER_OTLP_HEADERS | sed 's/^Authorization=Bearer //')
[ ${#TOKEN} -ge 32 ] || { echo "密钥里的 token 不对"; exit 1; }
id kiro >/dev/null 2>&1 || useradd --system --no-create-home --shell /sbin/nologin kiro
mkdir -p /data/kiro-spool; chown kiro:kiro /data/kiro-spool; chmod 750 /data/kiro-spool
# 关键字和字段名用逗号分隔, 不要加引号
cat > /etc/kiro-receiver/receiver.env <<EOF
LISTEN_ADDR=0.0.0.0:8080
AUTH_TOKEN=$TOKEN
EXPECTED_ACCOUNT_ID=$ACCOUNT
DATABASE_DSN=kiro_writer:$WRITER_PW@tcp($RDS_HOST:3306)/$RDS_DB?tls=rds
DB_CA_FILE=$CA
AWS_REGION=$REGION
S3_BUCKET=$S3_BUCKET
S3_PREFIX=$S3_PREFIX
SPOOL_DIR=/data/kiro-spool
BATCH_SIZE=$BATCH_SIZE
BATCH_MAX_WAIT=$BATCH_MAX_WAIT
EVENT_TYPES=$EVENT_TYPES
FILTER_KEYWORDS=$FILTER_KEYWORDS
FILTER_FIELDS=$FILTER_FIELDS
RETENTION_DAYS=$RETENTION_DAYS
EOF
chmod 600 /etc/kiro-receiver/receiver.env
cat > /etc/systemd/system/kiro-receiver.service <<'EOF'
[Unit]
Description=Kiro real-time events receiver
After=network-online.target
Wants=network-online.target

[Service]
User=kiro
Group=kiro
EnvironmentFile=/etc/kiro-receiver/receiver.env
ExecStart=/usr/local/bin/kiro-receiver
Restart=always
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/data/kiro-spool

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable kiro-receiver >/dev/null 2>&1
systemctl restart kiro-receiver
sleep 2
systemctl is-active kiro-receiver

echo "== 6/6 本机测试"
echo "healthz:     $(curl -s localhost:8080/healthz)                    (期望 ok)"
echo "错误 token:  $(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Authorization: Bearer wrong' localhost:8080/v1/logs)  (期望 401)"
echo "正确 token:  $(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/x-protobuf' --data-binary '' localhost:8080/v1/logs)  (期望 200)"
echo "S3 待上传:   $(curl -s localhost:8080/statusz)"
echo "测试能否写 S3:"
echo ok | aws s3 cp - "s3://$S3_BUCKET/$S3_PREFIX/_deploy-check.txt" && echo "  S3 可写" || echo "  S3 不可写: 检查桶名和 EC2 角色的 s3:PutObject 权限"
journalctl -u kiro-receiver -n 5 --no-pager

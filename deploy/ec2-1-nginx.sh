#!/bin/bash
# 在 EC2-1 上用 root 执行(由 ssmrun.sh 发过来)。可以重复执行。
# 做的事: 装 Nginx 和 certbot -> 80 端口只放验证文件 -> 检查 DNS -> 申请 Let's Encrypt 证书
#         -> 443 端口校验 token 后转发到 EC2-2 -> 本机测试
# 需要的变量: REGION HOST EIP RECV_IP EVENTS_SECRET_ARN
# 可选变量:   EMAIL(证书到期提醒发到这里; 不设也能申请)
set -euo pipefail
for v in REGION HOST EIP RECV_IP EVENTS_SECRET_ARN; do
  [ -n "${!v:-}" ] || { echo "缺少变量 $v"; exit 1; }
done
export AWS_DEFAULT_REGION=$REGION HOME=/root

echo "== 1/6 安装 Nginx 和 certbot"
dnf install -y -q nginx certbot >/dev/null
nginx -v; certbot --version

echo "== 2/6 80 端口: 只用于 Let's Encrypt 验证"
mkdir -p /var/www/acme
# 删掉旧版本脚本留下的配置, 否则会报 duplicate default server
rm -f /etc/nginx/conf.d/kiro-otel.conf
# AL2023 自带的 nginx.conf 里有一个 80 端口的默认站点, 先把它注释掉
sed -i '/^    server {/,/^    }/ s/^/#/' /etc/nginx/nginx.conf
grep -q 'server_tokens off' /etc/nginx/nginx.conf || sed -i 's/^http {/http {\n    server_tokens off;/' /etc/nginx/nginx.conf
cat > /etc/nginx/conf.d/kiro-otel-80.conf <<'EOF'
server {
    listen 80 default_server;
    server_name _;
    location ^~ /.well-known/acme-challenge/ { root /var/www/acme; }
    location / { return 403; }
}
EOF
# 上次失败留下的 443 配置可能有错; 测试不过就先移走, 第 5 步会重新生成
nginx -t 2>/dev/null || { echo "  移走旧的 443 配置"; rm -f /etc/nginx/conf.d/kiro-otel-443.conf; nginx -t; }
systemctl enable nginx >/dev/null 2>&1
systemctl restart nginx

echo "== 3/6 检查 DNS: $HOST 要指向 $EIP"
for i in $(seq 1 40); do
  GOT=$(getent ahostsv4 "$HOST" | awk '{print $1; exit}' || true)
  [ "$GOT" = "$EIP" ] && break
  echo "  现在解析到 '${GOT:-无}', 15 秒后再查 ($i/40)"; sleep 15
done
[ "$GOT" = "$EIP" ] || { echo "DNS 还没生效: 请在域名的 DNS 控制台加 A 记录 $HOST -> $EIP"; exit 1; }

echo "== 4/6 申请证书"
if [ ! -f /etc/letsencrypt/live/$HOST/fullchain.pem ]; then
  if [ -n "${EMAIL:-}" ]; then ACC=(-m "$EMAIL"); else ACC=(--register-unsafely-without-email); fi
  certbot certonly --webroot -w /var/www/acme -d "$HOST" "${ACC[@]}" --agree-tos -n \
    --deploy-hook "systemctl reload nginx"
fi
systemctl enable --now certbot-renew.timer >/dev/null 2>&1 || echo "  注意: 没找到 certbot-renew.timer, 请按文档手动加续期任务"
certbot certificates -d "$HOST" 2>/dev/null | grep -E 'Expiry|Domains' || true

echo "== 5/6 443 端口: 校验 token, 转发到 EC2-2"
TOKEN=$(aws secretsmanager get-secret-value --secret-id "$EVENTS_SECRET_ARN" --query SecretString --output text \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["OTEL_EXPORTER_OTLP_HEADERS"].split("Bearer ",1)[1])')
[ ${#TOKEN} -ge 32 ] || { echo "密钥里的 token 不对"; exit 1; }
umask 077
# token 单独放一个文件, 只有 root 能读。换 token 时在这里加一行新的
printf '"Bearer %s" 1;\n' "$TOKEN" > /etc/nginx/kiro-token.map
umask 022
cat > /etc/nginx/conf.d/kiro-otel-443.conf <<'EOF'
# "Bearer " + 64 位 token 有 71 个字符, 超过默认的 64, 要调大
map_hash_bucket_size 128;
map $http_authorization $kiro_auth_ok {
    default 0;
    include /etc/nginx/kiro-token.map;
}
limit_req_zone $binary_remote_addr zone=kiro:10m rate=20r/s;

server {
    listen 443 ssl;
    server_name __HOST__;

    ssl_certificate     /etc/letsencrypt/live/__HOST__/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/__HOST__/privkey.pem;
    ssl_protocols       TLSv1.2 TLSv1.3;
    ssl_session_cache   shared:SSL:10m;

    client_max_body_size 32m;

    # 只放行带正确 token 的 POST /v1/logs
    location = /v1/logs {
        limit_except POST { deny all; }
        if ($kiro_auth_ok = 0) { return 403; }
        limit_req zone=kiro burst=100 nodelay;
        proxy_pass http://__RECV_IP__:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_set_header X-Forwarded-Proto https;
        proxy_read_timeout 60s;
    }
    location / { return 403; }
}
EOF
sed -i -e "s/__HOST__/$HOST/g" -e "s/__RECV_IP__/$RECV_IP/g" /etc/nginx/conf.d/kiro-otel-443.conf
nginx -t
systemctl reload nginx
sleep 3   # 等 reload 完成, 否则下面的测试可能连不上 443

echo "== 6/6 本机测试(走真实证书)"
R=(--resolve "$HOST:443:127.0.0.1")
echo "GET /:            $(curl -s "${R[@]}" -o /dev/null -w '%{http_code}' https://$HOST/)  (期望 403)"
echo "POST 不带 token:  $(curl -s "${R[@]}" -o /dev/null -w '%{http_code}' -X POST https://$HOST/v1/logs)  (期望 403)"
echo "POST 带 token:    $(curl -s "${R[@]}" -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/x-protobuf' --data-binary '' https://$HOST/v1/logs)  (期望 200; 502 表示 EC2-2 不通)"

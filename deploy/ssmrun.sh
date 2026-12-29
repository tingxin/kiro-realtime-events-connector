#!/bin/bash
# 在 CloudShell 里, 通过 Session Manager 把一个脚本发到 EC2 上用 root 执行, 等它跑完, 打印输出。
#
# 用法: SSM_VARS="VAR1 VAR2" ./ssmrun.sh <instance-id> <脚本文件> [超时秒数]
#   SSM_VARS 里列出的变量, 会带着当前值, 在脚本开头 export。
#   不要把密码或 token 放进 SSM_VARS: 实例会自己去 Secrets Manager 读。
set -euo pipefail
: "${REGION:?先 source ~/kiro-deploy.env}"
IID=$1; SCRIPT=$2; TIMEOUT=${3:-900}

PREFIX=""
for v in ${SSM_VARS:-}; do
  [ -n "${!v:-}" ] || { echo "变量 $v 是空的, 请检查 ~/kiro-deploy.env" >&2; exit 1; }
  PREFIX+="export $v=$(printf '%q' "${!v}")"$'\n'
done
B64=$(printf '%s%s' "$PREFIX" "$(cat "$SCRIPT")" | base64 -w0)

PARAMS=$(python3 -c 'import json,sys; print(json.dumps({"commands":["echo %s | base64 -d > /root/ssm-step.sh && bash /root/ssm-step.sh; rc=$?; rm -f /root/ssm-step.sh; exit $rc" % sys.argv[1]],"executionTimeout":[sys.argv[2]]}))' "$B64" "$TIMEOUT")
CID=$(aws ssm send-command --region "$REGION" --instance-ids "$IID" --document-name AWS-RunShellScript \
  --parameters "$PARAMS" --query Command.CommandId --output text)
echo "command $CID 已发送到 $IID, 等待完成..."

end=$((SECONDS + TIMEOUT + 60))
while :; do
  sleep 5
  ST=$(aws ssm get-command-invocation --region "$REGION" --command-id "$CID" --instance-id "$IID" \
        --query Status --output text 2>/dev/null || echo Pending)
  case $ST in
    Pending|InProgress|Delayed) [ $SECONDS -gt $end ] && { echo "TIMEOUT"; exit 1; }; continue;;
  esac
  break
done
aws ssm get-command-invocation --region "$REGION" --command-id "$CID" --instance-id "$IID" \
  --query '[StandardOutputContent,StandardErrorContent]' --output text | tail -80
echo "STATUS=$ST"
[ "$ST" = Success ]

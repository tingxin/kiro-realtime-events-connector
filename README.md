# kiro-realtime-events-connector

把 **Kiro Enterprise 的实时事件**接进你自己的 AWS 账号:存进 MySQL 给业务系统查,完整的原始数据存进 S3 长期保存。

## 这个项目做什么

Kiro Enterprise 可以把用户的每一次模型请求、每一次工具调用,以 OpenTelemetry(OTLP)事件的形式实时推送出来。Kiro 只负责推送,接收和保存要你自己来做。

这个项目就是那个接收端。它在你的账号里部署一套接收服务,把事件拆成字段写进数据库,业务系统用 SQL 就能查。

```
Kiro 服务 ──实时推送──▶ 本项目(Nginx + Go 接收程序) ──▶ RDS MySQL(给业务系统查)
                                                      └──▶ S3(全部原始事件,长期保存)
```

## 能拿到哪些数据

| 事件 | 每条代表 | 主要字段 |
|---|---|---|
| `kiro.chat.message` | 一次模型请求 | 用户、邮箱、客户端和版本、模型、会话 ID、消耗的 credits、响应耗时、模型要求调用的工具 |
| `kiro.tool.call` | 一次工具调用 | 工具名、类型(内置 / MCP / Skill)、结果(成功 / 出错 / 被拒绝)、耗时、错误类型、MCP 服务器名 |

两种事件用 `message_id` 关联,可以查出某一次模型请求调用了哪些工具。

事件里**没有**提示词、模型回答、代码或文件内容。要这些内容,请用 Kiro 的 prompt logging 功能。

## 适合用来做什么

- 统计每个用户、每个模型用了多少 credits,做成本分摊。
- 找出快用完额度的用户。
- 看哪些工具、MCP 服务器用得最多,哪些经常失败、哪些很慢。
- 统计 Kiro 在团队里的使用情况,例如活跃用户数、会话数。
- 找出客户端版本太旧的用户。
- 把数据接进你自己的 BI 报表或告警系统。

## 主要功能

| 功能 | 说明 |
|---|---|
| 实时接收 | 模型请求事件几秒内入库;工具调用事件由客户端上报,会晚一些 |
| 写 MySQL | 拆成两张表,业务系统用只读账号直接查;每小时自动删除超过保留天数的数据 |
| 写 S3 | 每满 1000 条或满 5 分钟打包成一个 gzip 文件;可以用 Athena 查询 |
| 采集过滤 | 用环境变量选择写进 MySQL 的事件类型和关键字;S3 始终保存全部事件 |
| 不丢数据 | 先落本地暂存再回复 Kiro;数据库或 S3 暂时不可用时自动重试,可以从 S3 补回 MySQL |
| 安全 | HTTPS 加 token 校验;只接收你自己账号的数据;数据库强制 TLS;密码放在 Secrets Manager |
| 可迁移 | 账号、域名、区域、机型都写在一个配置文件里,换账号部署只改这个文件 |

## 怎么用

1. 先看 [第 1 节 前提条件](#1-前提条件),准备好域名、权限等。
2. 按第 2 到第 9 节在 AWS CloudShell 里部署,大约 1 到 2 小时。
3. 按第 10 节验证,再按第 11 节让业务系统接入。

账号 ID、域名、区域都不写死。它们都在第 2 步的配置文件 `~/kiro-deploy.env` 里设置,后面的命令都从这里读取。

所有命令都在 **AWS CloudShell** 里执行。EC2 上的操作也从 CloudShell 发出(通过 Session Manager),不用登录 EC2,也不用开 22 端口。

参考:[Kiro 实时事件文档](https://kiro.dev/docs/enterprise/monitor-and-track/user-activity/real-time-events/)

---

# 实施文档

## 0. 架构

### 整体架构图

```mermaid
flowchart LR
  subgraph Users["开发者电脑"]
    IDE["Kiro IDE ≥ 1.7.76"]
    CLI["Kiro CLI ≥ 3.8.0"]
  end

  subgraph KiroSvc["Kiro 服务(AWS 托管)"]
    KS["Kiro 服务<br/>实时事件导出"]
  end

  subgraph Acct["你的 AWS 账号"]
    subgraph Sec["密钥"]
      SM["Secrets Manager<br/>kiro/biz-events<br/>kiro/biz-db-writer / reader"]
      KMS["KMS key<br/>alias/kiro-biz-export"]
    end

    subgraph VPC["VPC"]
      subgraph EC21["EC2-1 · SG_NGINX(80/443 对公网)"]
        NG["Nginx<br/>TLS 1.2/1.3<br/>校验 token、只放行 POST /v1/logs"]
        CB["certbot<br/>自动续期"]
      end
      subgraph EC22["EC2-2 · SG_RECV(8080 只放行 EC2-1)"]
        RCV["kiro-receiver(Go)"]
        SP[("暂存区<br/>/data/kiro-spool")]
        FLT{{"过滤器<br/>EVENT_TYPES<br/>FILTER_KEYWORDS"}}
      end
      RDS[("RDS MySQL 8.4 · SG_RDS<br/>kiro_chat_message<br/>kiro_tool_call<br/>保留 RETENTION_DAYS 天")]
    end

    S3[("S3 桶<br/>kiro-events/dt=/hour=/<br/>*.jsonl.gz · 全部事件")]
    ATH["Athena"]
    BIZ["业务系统<br/>只读账号 kiro_reader"]
    OPS["CloudShell<br/>部署和运维"]
  end

  LE["Let's Encrypt"]
  DNS["域名 DNS<br/>A 记录 → 弹性 IP"]

  IDE -- "工具调用事件" --> KS
  CLI -- "工具调用事件" --> KS
  IDE -. "模型请求" .-> KS
  CLI -. "模型请求" .-> KS
  KS -- "读地址和 token" --> SM
  KMS -. "加密" .- SM
  KS -- "OTLP/HTTPS + Bearer token" --> DNS --> NG
  LE -- "80 端口验证域名" --> NG
  CB -. "申请/续期证书" .-> LE
  NG -- "HTTP 8080(内网)" --> RCV
  RCV -- "1 全部事件" --> SP
  SP -- "满 1000 条或 5 分钟<br/>gzip 上传" --> S3
  RCV -- "2 过滤后" --> FLT
  FLT -- "批量写入(TLS)<br/>每小时删旧数据" --> RDS
  S3 -. "补数据 -replay" .-> RCV
  RCV -- "读 token、库密码" --> SM
  NG -- "读 token" --> SM
  BIZ -- "SQL(TLS)" --> RDS
  ATH -- "按 dt 查询" --> S3
  OPS -. "Session Manager<br/>ssmrun.sh" .-> EC21
  OPS -. "Session Manager<br/>ssmrun.sh" .-> EC22
```

| 链路 | 协议和认证 | 说明 |
|---|---|---|
| Kiro 客户端 → Kiro 服务 | Kiro 自己的通道 | 模型请求由 Kiro 服务记录;工具调用由客户端上报 |
| Kiro 服务 → EC2-1 | OTLP logs over HTTPS,`Authorization: Bearer <token>` | 地址和 token 从 `kiro/biz-events` 读取 |
| EC2-1 → EC2-2 | HTTP 8080,VPC 内网 | 只有 EC2-1 的安全组能访问 |
| EC2-2 → S3 | HTTPS,EC2 角色 | 只能读写 `S3_PREFIX/` 前缀,不能删除 |
| EC2-2 → RDS | MySQL over TLS,账号 `kiro_writer` | 只能操作两张表 |
| 业务系统 → RDS | MySQL over TLS,账号 `kiro_reader` | 只读 |
| CloudShell → EC2 | Session Manager | 不开 22 端口 |

### 数据流细节

```
Kiro 服务
  │  HTTPS + Bearer token
  ▼
EC2-1  Nginx(弹性 IP,开放 80 / 443)
  │  443:Let's Encrypt 证书;token、路径、方法不对 → 403
  │  80:只用于证书验证,其他请求 → 403
  ▼  HTTP:8080(VPC 内网)
EC2-2  kiro-receiver(Go)
  │  再校验一次 token;只接收你账号的数据
  ├─ 1. 全部事件 → 本地暂存区 /data/kiro-spool
  │       满 1000 条或满 5 分钟 → 压缩成一个文件 → S3(上传成功后删掉本地文件)
  └─ 2. 按类型和关键字过滤 → 拍平写入 RDS(TLS 连接,不存原始数据)
          每小时删除超过保留天数的行
  ▼                                   ▼
RDS MySQL 8.4                        S3:kiro-events/dt=日期/hour=小时/*.jsonl.gz
kiro_chat_message、kiro_tool_call     (全部原始事件,可用 Athena 查)
  ▲
业务系统(只读账号 kiro_reader 直接查)
```

| 组件 | 规格 | 作用 |
|---|---|---|
| EC2-1 | `$EC2_NGINX_TYPE`(默认 `t4g.micro`),Amazon Linux 2023 | Nginx 做 HTTPS 和 token 校验,certbot 自动续期证书 |
| EC2-2 | `$EC2_RECV_TYPE`(默认 `t4g.small`),Amazon Linux 2023 | 接收程序:写 S3、写 MySQL、删旧数据 |
| RDS | MySQL 8.4,`$RDS_CLASS`(默认 `db.t4g.small`) | 存两张表,只保留最近 `RETENTION_DAYS` 天 |
| S3 | 1 个桶 | 存全部原始事件,长期保存 |
| Secrets Manager | 3 个密钥 | token 和两个数据库密码,不落在任何文件里 |

| 数据 | 存在哪里 | 经过过滤器吗 | 保存多久 |
|---|---|---|---|
| 全部原始事件(本账号) | S3 | 不经过 | 长期,可用 S3 生命周期规则设置 |
| 拆好字段的事件 | MySQL | 经过(`EVENT_TYPES`、`FILTER_KEYWORDS`) | `RETENTION_DAYS` 天,默认 90 |

机型、磁盘大小、CPU 架构都在配置文件里设置,见 2.1 节。

### 安全措施

| 措施 | 在哪里 |
|---|---|
| HTTPS,只允许 TLS 1.2 / 1.3 | EC2-1 Nginx |
| 只放行带正确 token 的 `POST /v1/logs`,其他一律 403 | EC2-1 Nginx |
| 每个 IP 每秒最多 20 个请求 | EC2-1 Nginx |
| 再校验一次 token | EC2-2 程序 |
| 只入库 `kiro.account.id` 等于你账号的数据 | EC2-2 程序 |
| EC2-2 的 8080 只放行 EC2-1;RDS 的 3306 只放行 EC2-2 | 安全组 |
| RDS 不开公网,连接强制 TLS(`REQUIRE SSL`) | RDS |
| 程序只能读写两张表,业务系统只能读 | MySQL 账号 |
| S3 桶阻止公开访问,默认加密;EC2 只能往指定前缀写入 | S3、IAM |
| token、密码存在 Secrets Manager,用专用 KMS key 加密 | Secrets Manager |
| EC2 不开 22 端口,用 Session Manager;只允许 IMDSv2 | EC2 |

Kiro 没有公布出口 IP,所以 443 只能对 `0.0.0.0/0` 开放,安全主要靠 token。

### 文件

| 文件 | 用途 |
|---|---|
| `receiver-mysql/*.go`、`go.mod`、`go.sum` | 接收程序:`main.go` 接收,`event.go` 拍平和过滤,`store.go` 写库和删旧数据,`spool.go` 暂存和上传 S3 |
| `receiver-mysql/receiver_test.go` | 测试 |
| `receiver-mysql/schema.sql` | 建表 |
| `deploy/deployer-policy.json` | 部署人员需要的 IAM 策略(见 1.1) |
| `deploy/ssmrun.sh` | 从 CloudShell 把脚本发到 EC2 执行 |
| `deploy/ec2-2-receiver.sh` | EC2-2:装软件、编译、建表建账号、启动服务、自测 |
| `deploy/ec2-1-nginx.sh` | EC2-1:装 Nginx、申请证书、配置 token 校验、自测 |

## 1. 前提条件

开始部署前,先把下面这些准备好。**部署人员或 AI 代理开工前,先逐项确认这张清单**;缺了任何一项,对应的步骤会卡住。

### 1.0 准备清单

**Kiro 这一侧**

| 准备什么 | 要求 | 在哪一步用到 | 谁来准备 |
|---|---|---|---|
| Kiro Enterprise 订阅 | Kiro profile 在 **us-east-1** 或 **eu-central-1**。实时事件只在这两个区域提供 | 第 9 步 | Kiro 管理员 |
| Kiro 控制台管理员权限 | 能打开用户活动导出页面,修改 **OpenTelemetry real-time events** 页签并发布 | 第 9 步 | Kiro 管理员 |
| "Collect metrics per user" 开关 | 已打开 | 第 9 步 | Kiro 管理员 |
| Profile 所在的 AWS 账号 ID | 12 位数字,填进 `ACCOUNT` | 第 2 步 | Kiro 管理员 |
| Kiro 客户端版本 | IDE 1.7.76 以上、CLI 3.8.0 以上,否则没有工具调用事件(见 1.3) | 第 10 步 | 每个用户 |

**AWS 这一侧**

| 准备什么 | 要求 | 在哪一步用到 | 谁来准备 |
|---|---|---|---|
| AWS 账号 | 和 Kiro profile **同一个账号、同一个区域**。Secrets Manager 密钥必须建在这里 | 全部 | 账号管理员 |
| 部署人员的 IAM 身份 | 能打开 CloudShell,并挂上本项目的部署策略(见 1.1)。没有会挡住策略的权限边界 | 全部 | 账号管理员 |
| VPC | 至少 **2 个公有子网**,在不同可用区。公有子网指路由表有一条指向互联网网关(`igw-`)的默认路由。默认 VPC 就满足 | 第 2、5 步 | 账号管理员 |
| 公网 IPv4 | 能申请 1 个弹性 IP;EC2-2 也需要一个公网 IP 才能上网装软件 | 第 5 步 | 无,检查配额即可 |
| 服务配额 | 能再开 2 台 EC2、1 个 RDS 实例、1 个弹性 IP、1 个 S3 桶 | 第 4、5 步 | 账号管理员 |
| 业务系统的安全组(可选) | 业务系统要直接查 MySQL 时,提供它的安全组 ID,填进 `BIZ_SG` | 第 3 步 | 业务系统负责人 |

**域名和网络**

| 准备什么 | 要求 | 在哪一步用到 | 谁来准备 |
|---|---|---|---|
| 一个域名 | 你自己的域名,在哪家注册都行,例如 `example.com`。接收端会用它的子域名,例如 `kiro-otel.example.com`,不能用 IP 地址 | 第 2、6、8 步 | 域名管理员 |
| 修改 DNS 的权限 | 能在该域名的 DNS 控制台加一条 **A 记录** | 第 6 步 | 域名管理员 |
| CAA 记录(如果有) | 域名设了 CAA 记录时,要允许 `letsencrypt.org` 签发证书 | 第 6 步 | 域名管理员 |
| 不经过代理 | 用 Cloudflare 这类代理时,这条记录要设成"仅 DNS",不走代理 | 第 6 步 | 域名管理员 |
| 公网 80 和 443 端口 | EC2-1 的这两个端口要能从公网访问。80 用于 Let's Encrypt 验证和续期,443 给 Kiro 发数据 | 第 3、8 步 | 网络 / 安全负责人 |
| 出网访问 | 两台 EC2 能访问公网:装软件、下载 Go 依赖、访问 Let's Encrypt、S3 和 Secrets Manager | 第 7、8 步 | 网络 / 安全负责人 |
| 证书到期提醒邮箱(可选) | 填进 `EMAIL`,Let's Encrypt 会往这里发提醒 | 第 8 步 | 部署人员 |

**数据和合规**

| 准备什么 | 要求 | 谁来确认 |
|---|---|---|
| 数据保留期 | MySQL 保留多少天(`RETENTION_DAYS`,默认 90);S3 保存多久(`S3_EXPIRE_DAYS`,默认一直保存) | 数据负责人 |
| 采集范围 | 写进 MySQL 的事件类型和关键字(`EVENT_TYPES`、`FILTER_KEYWORDS`)。S3 总是存全部事件 | 业务负责人 |
| 个人信息 | 事件里有用户邮箱和 ID,工具名、MCP 服务器名可能透露内部系统名。确认可以存进 MySQL 和 S3,并决定谁能读 | 安全 / 合规负责人 |
| 用户规模 | 估计活跃用户数,用来选机型(见 2.1) | 部署人员 |

**部署人员的工具**

| 准备什么 | 说明 |
|---|---|
| AWS CloudShell | 所有命令都在这里执行。自带 AWS CLI、`git`、`python3`、`dig`、`openssl` |
| 本仓库代码 | 在 CloudShell 里 `git clone`,见第 2 步 |

### 1.0.1 交给 AI 代理部署时

由 Kiro Crew 这类 AI 代理执行部署时,有几件事代理通常做不了,要人来做:

| 事情 | 原因 |
|---|---|
| 第 3 步加安全组入站规则 | 代理的安全策略通常会拦下"开放端口"这类操作 |
| 第 4.3 步设置 S3 桶的公开访问阻止和加密 | 同上,修改桶配置的命令会被拦下 |
| 第 6 步在 DNS 控制台加记录 | 代理一般没有域名服务商的账号 |
| 第 9 步在 Kiro 控制台填密钥 ARN 并发布 | 要 Kiro 管理员登录控制台 |
| 授予和收回部署权限 | 部署结束后,记得把代理身份上的部署策略摘掉 |

开工前把上面的清单和这张表一起交给代理,让它在每一步卡住时停下来提示你。

### 1.1 权限

执行部署的身份(你在 CloudShell 里用的用户或角色),需要两份权限:

| 权限 | 用途 |
|---|---|
| AWS 托管策略 `AWSCloudShellFullAccess` | 能打开 CloudShell |
| 本项目的部署策略 `deploy/deployer-policy.json` | 文档里的所有部署和运维命令 |

不需要 `AdministratorAccess`。

#### 部署策略允许做什么

| 服务 | 允许 | 限制在哪些资源上 |
|---|---|---|
| EC2 | 建安全组、启动实例、申请弹性 IP;查询 | 任何资源(新建时还没有标签) |
| EC2 | 加安全组规则、停止 / 启动 / 改机型、扩磁盘 | 只限带 `project=kiro-otel` 标签的资源 |
| EC2 | 打标签 | 只能在创建资源的同时打 |
| IAM | 建角色和实例配置文件、写内联策略 | 只限 `kiro-otel-ec2` |
| IAM | 给角色挂托管策略 | 只能挂 `AmazonSSMManagedInstanceCore` |
| IAM | 把角色交给 EC2(PassRole) | 只能把 `kiro-otel-ec2` 交给 EC2 |
| IAM | 建 RDS 的服务关联角色 | 只限 RDS;账号里第一次建 RDS 时会用到 |
| KMS | 建 key、建别名、通过 Secrets Manager 使用 key | 别名只能是 `alias/kiro-biz-export` |
| Secrets Manager | 建 / 读 / 改密钥、设资源策略 | 只限 `kiro/biz-*`,以及 RDS 自动生成的 `rds!*` |
| RDS | 建实例和子网组 | 任何资源 |
| RDS | 改规格、启动、停止、删除、删除前留快照 | 只限名字以 `kiro-otel-` 开头的实例和快照 |
| SSM | 在 EC2 上跑脚本(`ssmrun.sh` 用) | 只限带 `project=kiro-otel` 标签的实例,只能用 `AWS-RunShellScript` |
| SSM | 读 Amazon Linux 的 AMI 参数 | 只限 `/aws/service/ami-amazon-linux-latest/*` |
| S3 | 建桶、设阻止公开访问、默认加密、生命周期规则;查看对象 | 只限名字以 `kiro-otel-` 开头的桶 |
| CloudWatch | 读指标(12.5 节用) | 任何资源 |

文档里的资源名字(`kiro-otel-ec2`、`kiro/biz-*`、`kiro-otel-mysql` 等)和策略是配套的。改了名字,策略里对应的地方也要一起改。

#### 由管理员创建并挂上策略

由账号管理员在 CloudShell 执行。`REGION` 和 `ACCOUNT` 换成要部署的区域和账号:

```bash
REGION=us-east-1; ACCOUNT=123456789012
DEPLOYER_ROLE=my-deployer-role             # 换成部署人员用的角色名; 是 IAM 用户时, 最后两条改用 attach-user-policy
cd ~/kiro-realtime-events-connector
sed -e "s/__ACCOUNT__/$ACCOUNT/g" -e "s/__REGION__/$REGION/g" deploy/deployer-policy.json > /tmp/kiro-deployer.json
aws accessanalyzer validate-policy --region $REGION --policy-type IDENTITY_POLICY \
  --policy-document file:///tmp/kiro-deployer.json --query 'findings' --output text      # 没有输出就是没问题
POLICY_ARN=$(aws iam create-policy --policy-name kiro-otel-deployer \
  --policy-document file:///tmp/kiro-deployer.json --query Policy.Arn --output text)
aws iam attach-role-policy --role-name $DEPLOYER_ROLE --policy-arn $POLICY_ARN
aws iam attach-role-policy --role-name $DEPLOYER_ROLE --policy-arn arn:aws:iam::aws:policy/AWSCloudShellFullAccess
```

部署和验收都做完后,可以把 `kiro-otel-deployer` 从部署人员身上摘掉。以后要做运维(换 token、换机型),再挂上。

#### 检查

```bash
aws sts get-caller-identity
aws ec2 describe-vpcs --query 'Vpcs[].VpcId' --output text
aws rds describe-db-instances --query 'DBInstances[].DBInstanceIdentifier' --output text
```

三条都有输出、没有报错,就可以开始部署。

报错里出现 `because no permissions boundary allows ...`:这个身份有**权限边界**。权限边界是权限的上限,挂多少策略都超不过它。要么让管理员在边界里放行上表的服务,要么换一个没有边界的身份。只挂 `AdministratorAccess` 解决不了这个问题。

### 1.2 部署过程中需要手动做的事

| 事情 | 什么时候 |
|---|---|
| 在域名的 DNS 控制台加一条 A 记录 | 第 6 步 |
| 在 Kiro 控制台填密钥 ARN 并发布 | 第 9 步 |
| 通知用户把 Kiro 客户端升到最低版本 | 第 9 步发布前后 |
| 摘掉部署人员身上的部署策略 | 验收完成后 |

### 1.3 Kiro 客户端版本

工具调用事件由用户电脑上的 Kiro 客户端上报。客户端太旧,就只有聊天事件,`kiro_tool_call` 表会一直是空的。

| 客户端 | 最低版本 |
|---|---|
| Kiro IDE | 1.7.76 |
| Kiro CLI | 3.8.0 |

更新后要关掉所有 IDE 窗口和 `kiro-cli` 进程,再重新打开。

上线后,可以用这条 SQL 找出版本太旧的用户:

```sql
SELECT user_email, client_type, client_version, MAX(event_time) AS last_seen
FROM kiro_chat_message
WHERE (client_type = 'KIRO_IDE' AND INET_ATON(CONCAT(client_version, '.0')) < INET_ATON('1.7.76.0'))
   OR (client_type = 'KIRO_CLI' AND INET_ATON(CONCAT(client_version, '.0')) < INET_ATON('3.8.0.0'))
GROUP BY user_email, client_type, client_version
ORDER BY last_seen DESC;
```

## 2. 配置文件

在 CloudShell 里取得代码,放在 `~/kiro-realtime-events-connector`:`git clone https://github.com/tingxin/kiro-realtime-events-connector.git ~/kiro-realtime-events-connector`(私有仓库也可以下载 zip,用 Actions → Upload file 上传后解压)。

建配置文件,填你自己的值。**只改这一个文件。**

```bash
cat > ~/kiro-deploy.env <<'EOF'
# ===== 必填 =====
export REGION=us-east-1                 # Kiro profile 所在区域: us-east-1 或 eu-central-1
export ACCOUNT=123456789012             # Kiro profile 所在的 AWS 账号 ID
export DOMAIN=example.com               # 你的域名
export SUBDOMAIN=kiro-otel              # 接收端子域名前缀
export EMAIL=                           # 证书到期提醒邮箱, 可以留空

export VPC_ID=vpc-xxxxxxxx              # 用哪个 VPC
export SUB_A=subnet-aaaaaaaa            # 公有子网 1: 两台 EC2 放这里
export SUB_B=subnet-bbbbbbbb            # 公有子网 2: 另一个可用区, RDS 子网组用
export SUB_C=subnet-cccccccc            # 公有子网 3: 再一个可用区, RDS 子网组用(可选)
export BIZ_SG=                          # 业务系统的安全组, 可以留空以后再加

# ===== 机型和磁盘: 按数据量调整, 见下面的选型表 =====
export ARCH=arm64                       # arm64(t4g/m7g/c7g 等) 或 x86_64(t3/m7i 等), 要和下面的机型配套
export EC2_NGINX_TYPE=t4g.micro         # EC2-1: Nginx
export EC2_NGINX_DISK=20                # EC2-1 系统盘, GB
export EC2_RECV_TYPE=t4g.small          # EC2-2: 接收程序
export EC2_RECV_DISK=30                 # EC2-2 系统盘, GB; 暂存区也在这里, 上传 S3 后就删
export RDS_CLASS=db.t4g.small           # RDS 实例规格
export RDS_STORAGE=50                   # RDS 磁盘, GB
export RDS_MAX_STORAGE=200              # RDS 磁盘自动扩容的上限, GB

# ===== S3: 存全部原始事件 =====
export S3_BUCKET=kiro-otel-events-$ACCOUNT-$REGION   # 桶名全球唯一; 要以 kiro-otel- 开头, 和部署策略配套
export S3_PREFIX=kiro-events            # 桶里的目录前缀
export S3_EXPIRE_DAYS=0                 # S3 里的文件保存多少天后自动删除; 0 = 一直保存
export BATCH_SIZE=1000                  # 每个 S3 文件最多几条事件
export BATCH_MAX_WAIT=5m                # 没写满也最多等多久就上传

# ===== 写进 MySQL 的事件: 过滤和保留(S3 不受影响) =====
export EVENT_TYPES=chat,tool            # chat、tool, 或两个都要
export FILTER_KEYWORDS=                 # 只保留包含任一关键字的事件, 逗号分隔, 不区分大小写; 留空 = 不过滤
export FILTER_FIELDS=                   # 关键字只在这些字段里找, 例如 kiro.tool.name,kiro.mcp.server; 留空 = 所有文字字段
export RETENTION_DAYS=90                # MySQL 保留多少天; 0 = 不删除

# ===== 自动算出 =====
export HOST=$SUBDOMAIN.$DOMAIN
export AWS_REGION=$REGION
cd ~/kiro-realtime-events-connector 2>/dev/null || true # 后面的 deploy/... 命令都在这个目录里执行
save() { for v in "$@"; do sed -i "/^export $v=/d" ~/kiro-deploy.env; echo "export $v=${!v}" >> ~/kiro-deploy.env; done; }

# ===== 以下由 save 自动追加 =====
EOF
chmod 600 ~/kiro-deploy.env
source ~/kiro-deploy.env
```

查子网,挑公有子网(`MapPublicIpOnLaunch` 为 True,路由表指向 igw-):

```bash
aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC_ID \
  --query 'Subnets[].[SubnetId,AvailabilityZone,CidrBlock,MapPublicIpOnLaunch]' --output table
```

检查:

```bash
[ "$(aws sts get-caller-identity --query Account --output text)" = "$ACCOUNT" ] && echo "ACCOUNT ok"
echo "HOST=$HOST"
```

**每次打开新的 CloudShell 窗口,先执行 `source ~/kiro-deploy.env`。**

### 2.1 选机型

默认值适合几十到一两百个 Kiro 用户。用户多、对话多时,按下表往上调:

| 规模(活跃用户) | `EC2_NGINX_TYPE` | `EC2_RECV_TYPE` | `EC2_RECV_DISK` | `RDS_CLASS` | `RDS_STORAGE` |
|---|---|---|---|---|---|
| 200 以下 | `t4g.micro` | `t4g.small` | 30 | `db.t4g.small` | 20 |
| 200 到 1000 | `t4g.small` | `t4g.medium` | 30 | `db.t4g.medium` | 50 |
| 1000 到 3000 | `t4g.medium` | `m7g.large` | 50 | `db.m7g.large` | 100 |

这张表是估算,不是测出来的。上线后按 12.5 节看实际负载,再调整。估算时假设每个用户每个工作日约 750 条事件,MySQL 保留 90 天。

| 2000 个用户时 | 大约 |
|---|---|
| 事件数 | 每天 150 万条;高峰约 350 条/秒 |
| MySQL | 每月新增约 20 GB;保留 90 天,稳定在约 60 GB |
| S3 | 压缩后每月约 3 到 4 GB,每天约 1500 个文件 |
| EC2-2 暂存区 | 正常时不到 1 MB;S3 连不上时每小时增加约 125 MB |

保留天数改长,`RDS_STORAGE` 要跟着加大。

- `t` 开头的机型是突发型,长期 CPU 偏高会被限速。CPU 一直偏高,就换成 `m7g` 这类固定性能的机型。
- `ARCH` 要和机型配套:`t4g`、`m7g`、`c7g` 是 `arm64`;`t3`、`m7i`、`c7i` 是 `x86_64`。

检查机型的架构和 RDS 规格在这个区域能不能用:

```bash
source ~/kiro-deploy.env
for t in $EC2_NGINX_TYPE $EC2_RECV_TYPE; do
  a=$(aws ec2 describe-instance-types --instance-types $t \
      --query 'InstanceTypes[0].ProcessorInfo.SupportedArchitectures' --output text)
  [[ " $a " == *" $ARCH "* ]] && echo "$t ok ($a)" || echo "$t 不对: 它是 $a, 但 ARCH=$ARCH"
done
n=$(aws rds describe-orderable-db-instance-options --engine mysql --db-instance-class $RDS_CLASS \
    --query 'length(OrderableDBInstanceOptions)' --output text)
[ "$n" -gt 0 ] && echo "$RDS_CLASS ok" || echo "$RDS_CLASS 在 $REGION 不能用于 MySQL"
```

## 3. 安全组

| 安全组 | 入站 | 来源 |
|---|---|---|
| `SG_NGINX`(EC2-1) | TCP 443、TCP 80 | `0.0.0.0/0` |
| `SG_RECV`(EC2-2) | TCP 8080 | `SG_NGINX` |
| `SG_RDS` | TCP 3306 | `SG_RECV`,以及 `BIZ_SG`(如果填了) |

```bash
source ~/kiro-deploy.env
mk() { aws ec2 create-security-group --vpc-id $VPC_ID --group-name "$1" --description "$1" \
  --tag-specifications "ResourceType=security-group,Tags=[{Key=Name,Value=$1},{Key=project,Value=kiro-otel}]" \
  --query GroupId --output text; }
SG_NGINX=$(mk kiro-otel-nginx); SG_RECV=$(mk kiro-otel-receiver); SG_RDS=$(mk kiro-otel-rds)
save SG_NGINX SG_RECV SG_RDS

aws ec2 authorize-security-group-ingress --group-id $SG_NGINX --ip-permissions \
  'IpProtocol=tcp,FromPort=443,ToPort=443,IpRanges=[{CidrIp=0.0.0.0/0,Description=Kiro HTTPS}]' \
  'IpProtocol=tcp,FromPort=80,ToPort=80,IpRanges=[{CidrIp=0.0.0.0/0,Description=LetsEncrypt}]'
aws ec2 authorize-security-group-ingress --group-id $SG_RECV --ip-permissions \
  "IpProtocol=tcp,FromPort=8080,ToPort=8080,UserIdGroupPairs=[{GroupId=$SG_NGINX}]"
aws ec2 authorize-security-group-ingress --group-id $SG_RDS --ip-permissions \
  "IpProtocol=tcp,FromPort=3306,ToPort=3306,UserIdGroupPairs=[{GroupId=$SG_RECV}]"
[ -n "$BIZ_SG" ] && aws ec2 authorize-security-group-ingress --group-id $SG_RDS --ip-permissions \
  "IpProtocol=tcp,FromPort=3306,ToPort=3306,UserIdGroupPairs=[{GroupId=$BIZ_SG}]"
```

80 端口要开:Let's Encrypt 通过它验证域名,证书续期也要用。Nginx 在 80 端口只返回验证文件,其他请求都是 403。

## 4. 密钥和 IAM 角色

### 4.1 KMS key 和 3 个密钥

```bash
source ~/kiro-deploy.env
KEY_ID=$(aws kms create-key --description "Kiro OTel to business receiver" --tags TagKey=project,TagValue=kiro-otel \
  --policy '{"Version":"2012-10-17","Statement":[
    {"Sid":"EnableRoot","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::'$ACCOUNT':root"},"Action":"kms:*","Resource":"*"},
    {"Sid":"AllowKiroDecryptViaSecretsManager","Effect":"Allow","Principal":{"Service":"q.amazonaws.com"},"Action":["kms:Decrypt","kms:DescribeKey"],"Resource":"*","Condition":{"StringEquals":{"kms:ViaService":"secretsmanager.'$REGION'.amazonaws.com"}}}]}' \
  --query KeyMetadata.KeyId --output text)
aws kms create-alias --alias-name alias/kiro-biz-export --target-key-id $KEY_ID
save KEY_ID

umask 077; F=$(mktemp)
# Kiro 读这个: 接收端地址 + token
printf '{"OTEL_EXPORTER_OTLP_ENDPOINT":"https://%s","OTEL_EXPORTER_OTLP_HEADERS":"Authorization=Bearer %s"}' \
  "$HOST" "$(openssl rand -hex 32)" > $F
EVENTS_SECRET_ARN=$(aws secretsmanager create-secret --name kiro/biz-events --kms-key-id $KEY_ID \
  --secret-string file://$F --query ARN --output text)
# 两个数据库账号的密码。用 hex: 放进连接串不会出错
printf '{"password":"%s"}' "$(openssl rand -hex 24)" > $F
WRITER_SECRET_ARN=$(aws secretsmanager create-secret --name kiro/biz-db-writer --kms-key-id $KEY_ID \
  --secret-string file://$F --query ARN --output text)
printf '{"password":"%s"}' "$(openssl rand -hex 24)" > $F
READER_SECRET_ARN=$(aws secretsmanager create-secret --name kiro/biz-db-reader --kms-key-id $KEY_ID \
  --secret-string file://$F --query ARN --output text)
rm -f $F; umask 022
save EVENTS_SECRET_ARN WRITER_SECRET_ARN READER_SECRET_ARN

# 只让 Kiro 读 kiro/biz-events
aws secretsmanager put-resource-policy --secret-id kiro/biz-events --resource-policy \
  '{"Version":"2012-10-17","Statement":[{"Sid":"AllowKiroGetSecretValue","Effect":"Allow","Principal":{"Service":"q.amazonaws.com"},"Action":"secretsmanager:GetSecretValue","Resource":"*"}]}'
```

token 不会出现在 CloudShell 的屏幕和命令历史里。两台 EC2 启动服务时自己去读。

### 4.2 EC2 的 IAM 角色

```bash
source ~/kiro-deploy.env
ROLE=kiro-otel-ec2; save ROLE
aws iam create-role --role-name $ROLE --tags Key=project,Value=kiro-otel --assume-role-policy-document \
  '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam attach-role-policy --role-name $ROLE --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam create-instance-profile --instance-profile-name $ROLE
aws iam add-role-to-instance-profile --instance-profile-name $ROLE --role-name $ROLE

# 只能读本项目的 3 个密钥, 以及 RDS 自动生成的管理密码
cat > /tmp/kiro-pol.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":"secretsmanager:GetSecretValue",
  "Resource":["$EVENTS_SECRET_ARN","$WRITER_SECRET_ARN","$READER_SECRET_ARN","arn:aws:secretsmanager:$REGION:$ACCOUNT:secret:rds!db-*"]},
 {"Effect":"Allow","Action":"kms:Decrypt","Resource":"arn:aws:kms:$REGION:$ACCOUNT:key/$KEY_ID",
  "Condition":{"StringEquals":{"kms:ViaService":"secretsmanager.$REGION.amazonaws.com"}}}]}
EOF
aws iam put-role-policy --role-name $ROLE --policy-name kiro-otel-secrets --policy-document file:///tmp/kiro-pol.json

# 只能读写 S3 桶的指定前缀, 不能删。读是补数据(12.1)时用的
cat > /tmp/kiro-pol.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:PutObject","s3:GetObject"],"Resource":"arn:aws:s3:::$S3_BUCKET/$S3_PREFIX/*"},
 {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::$S3_BUCKET",
  "Condition":{"StringLike":{"s3:prefix":["$S3_PREFIX/*"]}}}]}
EOF
aws iam put-role-policy --role-name $ROLE --policy-name kiro-otel-s3 --policy-document file:///tmp/kiro-pol.json
rm /tmp/kiro-pol.json
```

### 4.3 S3 桶

```bash
source ~/kiro-deploy.env
if [ "$REGION" = us-east-1 ]; then
  aws s3api create-bucket --bucket $S3_BUCKET
else
  aws s3api create-bucket --bucket $S3_BUCKET --create-bucket-configuration LocationConstraint=$REGION
fi
aws s3api put-public-access-block --bucket $S3_BUCKET --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket $S3_BUCKET --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
aws s3api put-bucket-tagging --bucket $S3_BUCKET --tagging 'TagSet=[{Key=project,Value=kiro-otel}]'

# 可选: 文件保存 S3_EXPIRE_DAYS 天后自动删除
if [ "${S3_EXPIRE_DAYS:-0}" -gt 0 ]; then
  aws s3api put-bucket-lifecycle-configuration --bucket $S3_BUCKET --lifecycle-configuration \
    "{\"Rules\":[{\"ID\":\"expire-kiro-events\",\"Status\":\"Enabled\",\"Filter\":{\"Prefix\":\"$S3_PREFIX/\"},\"Expiration\":{\"Days\":$S3_EXPIRE_DAYS}}]}"
fi
aws s3api get-public-access-block --bucket $S3_BUCKET --query 'PublicAccessBlockConfiguration' --output text   # 4 个 True
```

桶名全球唯一。报 `BucketAlreadyExists` 时,在 `~/kiro-deploy.env` 里换一个 `S3_BUCKET`,名字仍要以 `kiro-otel-` 开头,然后重跑 4.2 节最后一段和这一节。

## 5. RDS MySQL 和两台 EC2

### 5.1 准备 RDS MySQL

需要一个 RDS MySQL(8.0 或 8.4)实例。没有的话,按 [附录 A](#附录-a创建和启动-rds-mysql) 创建,它要 10 到 20 分钟,可以先建着,接着做 5.2。

它要满足:

| 要求 | 说明 |
|---|---|
| 和 EC2 在同一个 VPC | |
| 不公开访问 | Publicly accessible = No |
| 安全组 | 加上 `SG_RDS` |
| 有一个数据库 | 例如 `kiro` |
| 管理密码由 RDS 管理 | 存在 Secrets Manager 里,名字以 `rds!db-` 开头 |

用现成实例时,把它的信息存进配置文件(按附录 A 新建的已经存好,跳过):

```bash
RDS_ID=my-mysql; RDS_DB=kiro          # 换成你的实例名和数据库名
RDS_HOST=$(aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].Endpoint.Address' --output text)
RDS_ADMIN_SECRET_ARN=$(aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].MasterUserSecret.SecretArn' --output text)
save RDS_ID RDS_DB RDS_HOST RDS_ADMIN_SECRET_ARN
```

现成实例的管理密码不是 RDS 管理的,可以在控制台改成"在 Secrets Manager 中管理"。

### 5.2 启动两台 EC2,给 EC2-1 一个弹性 IP

```bash
source ~/kiro-deploy.env
AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-$ARCH \
  --query Parameter.Value --output text)
run() { aws ec2 run-instances --image-id $AMI --instance-type $1 --subnet-id $SUB_A --security-group-ids $2 \
  --associate-public-ip-address --iam-instance-profile Name=$ROLE \
  --metadata-options HttpTokens=required,HttpEndpoint=enabled,HttpPutResponseHopLimit=1 \
  --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=$3,VolumeType=gp3,Encrypted=true}" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$4},{Key=project,Value=kiro-otel}]" \
                       "ResourceType=volume,Tags=[{Key=Name,Value=$4},{Key=project,Value=kiro-otel}]" \
  --query 'Instances[0].InstanceId' --output text; }
EC2_NGINX=$(run $EC2_NGINX_TYPE $SG_NGINX $EC2_NGINX_DISK kiro-otel-ec2-1-nginx)
EC2_RECV=$(run $EC2_RECV_TYPE $SG_RECV $EC2_RECV_DISK kiro-otel-ec2-2-receiver)
aws ec2 wait instance-running --instance-ids $EC2_NGINX $EC2_RECV

EIP_ALLOC=$(aws ec2 allocate-address --domain vpc \
  --tag-specifications 'ResourceType=elastic-ip,Tags=[{Key=Name,Value=kiro-otel-nginx},{Key=project,Value=kiro-otel}]' \
  --query AllocationId --output text)
aws ec2 associate-address --allocation-id $EIP_ALLOC --instance-id $EC2_NGINX
EIP=$(aws ec2 describe-addresses --allocation-ids $EIP_ALLOC --query 'Addresses[0].PublicIp' --output text)
RECV_IP=$(aws ec2 describe-instances --instance-ids $EC2_RECV --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
save AMI EC2_NGINX EC2_RECV EIP_ALLOC EIP RECV_IP
echo "EC2-1 $EC2_NGINX 公网 $EIP"; echo "EC2-2 $EC2_RECV 内网 $RECV_IP"
```

等两台都在 Session Manager 里上线(一般 1 到 3 分钟):

```bash
aws ssm describe-instance-information --filters Key=InstanceIds,Values=$EC2_NGINX,$EC2_RECV \
  --query 'InstanceInformationList[].[InstanceId,PingStatus]' --output table      # 都是 Online
```

## 6. 加 DNS 记录(手动)

```bash
source ~/kiro-deploy.env
echo "记录类型: A"; echo "主机记录: $SUBDOMAIN"; echo "记录值:   $EIP"
dig +short CAA $DOMAIN
```

1. 登录 `$DOMAIN` 所在的 DNS 控制台(例如阿里云云解析),按上面的输出加一条 **A** 记录,TTL 600。
2. 如果 `dig +short CAA` 有输出,再加一条 CAA 记录:主机记录 `@`,值 `0 issue "letsencrypt.org"`。没输出就不用加。
3. 用 Cloudflare 的话,这条记录要设成 DNS only(灰色云),否则证书验证和 Kiro 的 TLS 都会出问题。

检查(几分钟内生效):

```bash
dig +short A $HOST        # 应返回 $EIP
```

不用等 DNS 生效,可以先做第 7 步。第 8 步的脚本会等 DNS。

## 7. 部署 EC2-2(接收程序)

等 RDS 状态为 `available`,然后执行:

```bash
source ~/kiro-deploy.env
cd ~/kiro-realtime-events-connector
aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].DBInstanceStatus' --output text  # available

chmod +x deploy/ssmrun.sh
export SRC_B64=$(tar -C receiver-mysql -czf - $(cd receiver-mysql && ls *.go) go.mod go.sum schema.sql | base64 -w0)
# 必填的变量, 加上配置文件里填了值的可选变量
OPT=$(for v in S3_PREFIX BATCH_SIZE BATCH_MAX_WAIT EVENT_TYPES FILTER_KEYWORDS FILTER_FIELDS RETENTION_DAYS; do [ -n "${!v}" ] && echo $v; done)
SSM_VARS="REGION ACCOUNT RDS_HOST RDS_DB RDS_ADMIN_SECRET_ARN EVENTS_SECRET_ARN WRITER_SECRET_ARN READER_SECRET_ARN S3_BUCKET SRC_B64 $OPT" \
  deploy/ssmrun.sh $EC2_RECV deploy/ec2-2-receiver.sh 1200
```

脚本分 6 步,最后打印本机测试结果。期望:

```
writer ok, rows=0
active
healthz:     ok                    (期望 ok)
错误 token:  401  (期望 401)
正确 token:  200  (期望 200)
S3 待上传:   s3_backlog_files=0
测试能否写 S3:
  S3 可写
STATUS=Success
```

它做的事:

1. 装 `golang`、`mariadb105`。
2. 在 EC2-2 上编译接收程序。在机器上编译,所以 arm64 和 x86_64 都能用。
3. 下载 RDS 根证书。
4. 用管理账号建表,建 `kiro_writer`(读写和删除两张表的数据)和 `kiro_reader`(只读),都要求 TLS。表里如果还有旧版本的 `raw` 列,会删掉它。
5. 从密钥读 token 和写入密码,写 `/etc/kiro-receiver/receiver.env`(权限 600),启动 systemd 服务 `kiro-receiver`。
6. 本机测试,并往 S3 写一个 `$S3_PREFIX/_deploy-check.txt` 检查权限。

脚本可以重复执行。改了代码或配置,重新执行就会重新编译、重写配置并重启。

**只改采集设置时**(`EVENT_TYPES`、`FILTER_KEYWORDS`、`FILTER_FIELDS`、`RETENTION_DAYS`、`BATCH_*`):改完 `~/kiro-deploy.env`,重跑上面这段命令即可。新设置只影响之后收到的事件;已经在 MySQL 里的数据不会变。要按新设置补回以前的数据,见 12.1。

## 8. 部署 EC2-1(Nginx 和证书)

```bash
source ~/kiro-deploy.env
cd ~/kiro-realtime-events-connector
SSM_VARS="REGION HOST EIP RECV_IP EVENTS_SECRET_ARN $( [ -n "$EMAIL" ] && echo EMAIL )" \
  deploy/ssmrun.sh $EC2_NGINX deploy/ec2-1-nginx.sh 1200
```

期望最后几行:

```
GET /:            403  (期望 403)
POST 不带 token:  403  (期望 403)
POST 带 token:    200  (期望 200; 502 表示 EC2-2 不通)
STATUS=Success
```

它做的事:

1. 装 `nginx`、`certbot`。
2. 80 端口只放 `/.well-known/acme-challenge/`,其他 403。注释掉 `nginx.conf` 自带的默认站点。
3. 等 `$HOST` 解析到 `$EIP`,最多等 10 分钟。
4. 用 webroot 方式申请 Let's Encrypt 证书。打开 `certbot-renew.timer` 自动续期,续期后自动 reload Nginx。
5. 从密钥读 token,写进 `/etc/nginx/kiro-token.map`(只有 root 能读)。配置 443:token 对才转发到 `RECV_IP:8080`。
6. 用真实证书做本机测试。

## 9. 公网测试和 Kiro 控制台(手动)

### 9.1 从 CloudShell 测

```bash
source ~/kiro-deploy.env
TOKEN=$(aws secretsmanager get-secret-value --secret-id $EVENTS_SECRET_ARN --query SecretString --output text \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["OTEL_EXPORTER_OTLP_HEADERS"].split("Bearer ",1)[1])')
curl -s -o /dev/null -w '%{http_code}\n' https://$HOST/                           # 403
curl -s -o /dev/null -w '%{http_code}\n' -X POST https://$HOST/v1/logs            # 403
curl -s -o /dev/null -w '%{http_code}\n' -X POST -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/x-protobuf" --data-binary '' https://$HOST/v1/logs  # 200
unset TOKEN
echo "密钥 ARN: $EVENTS_SECRET_ARN"
```

证书报错:DNS 还没生效,或者第 8 步没成功。

### 9.2 在 Kiro 控制台打开实时事件

1. 打开 Kiro 控制台的用户活动导出页面,选 **OpenTelemetry real-time events** 页签。
2. 打开导出。
3. OpenTelemetry credentials:填上面打印的密钥 ARN。
4. Connectivity type:**Public internet**。
5. 点 **Test**。成功时,EC2-2 日志(见 10.2)里会多一行 `ok chat=0 tool=0 filtered=0 skipped=1 rejected=0 spooled=1`。测试记录不会写进数据库,但会存进 S3。
6. 发布(Publish),约 5 分钟后生效。

**不要填错页签。** 本方案只接实时事件(`/v1/logs`),不接每日指标(OpenTelemetry metrics,`/v1/metrics`)。

| 怎么分辨 | 实时事件页签 | 每日指标页签 |
|---|---|---|
| 有没有 protocol、temporality 选项 | 没有 | 有 |
| Test 填了本方案的密钥 | 成功 | 失败,提示 "Kiro sent the test datapoint, but the collector did not accept it" |

每日指标页签原来如果有配置,保持原样;不需要就关掉。

## 10. 验证

### 10.1 产生一些数据

在 Kiro IDE 或 Kiro CLI 里发一条需要用工具的消息,例如:`读一下 README.md,告诉我第一行写了什么`。Kiro 问是否允许运行工具时,点允许。

| 数据 | 什么时候到 |
|---|---|
| 聊天事件 `kiro.chat.message` | 几秒内 |
| 工具调用事件 `kiro.tool.call` | 晚一些,最多 45 分钟 |

客户端版本要求:

| 客户端 | 最低版本 | 低于这个版本会怎样 |
|---|---|---|
| Kiro IDE | 1.7.76 | 只有聊天事件,没有工具调用事件(1.7.25 实测不上报) |
| Kiro CLI | 3.8.0 | 3.8.0 实测正常;更旧的版本没有验证过 |

版本号可以在 `kiro_chat_message` 表的 `client_version` 列查到。更新后要关掉所有 IDE 窗口和 `kiro-cli` 进程,再重新打开,否则旧进程会继续按旧版本运行。

### 10.2 看日志

接收程序的日志:

```bash
source ~/kiro-deploy.env
cat > /tmp/logs.sh <<'EOF'
journalctl -u kiro-receiver -n 30 --no-pager
EOF
deploy/ssmrun.sh $EC2_RECV /tmp/logs.sh 60
```

每收到一批事件,日志里有一行,例如 `ok chat=1 tool=0 filtered=0 skipped=0 rejected=0 spooled=1`:

| 字段 | 意思 |
|---|---|
| `chat`、`tool` | 写进 MySQL 的聊天事件和工具调用事件 |
| `filtered` | 被 `EVENT_TYPES` 或关键字过滤掉、没写进 MySQL 的(S3 里仍然有) |
| `skipped` | 不是这两种事件,例如控制台的 Test 记录 |
| `rejected` | 不是你账号的数据,丢弃 |
| `spooled` | 存进暂存区、等着上传 S3 的 |

每上传一个 S3 文件,日志里有一行 `s3 uploaded kiro-events/dt=.../hour=.../....jsonl.gz (1000 events, ... KB)`。没写满 1000 条时,最多 `BATCH_MAX_WAIT`(默认 5 分钟)后也会上传。

查看 S3 里的文件:

```bash
source ~/kiro-deploy.env
aws s3 ls s3://$S3_BUCKET/$S3_PREFIX/ --recursive | tail -5
```

Nginx 的访问日志(只看 Kiro 发来的请求):

```bash
source ~/kiro-deploy.env
cat > /tmp/nginx-logs.sh <<'EOF'
grep 'OTel-OTLP-Exporter' /var/log/nginx/access.log | tail -20
EOF
deploy/ssmrun.sh $EC2_NGINX /tmp/nginx-logs.sh 60
```

正常时都是 `POST /v1/logs ... 200`。日志里还会有陌生 IP 访问 `/` 等路径,返回 403。这是公网上常见的扫描,不用处理。

### 10.3 查库

在 EC2-2 上,用写入账号查:

```bash
source ~/kiro-deploy.env
cat > /tmp/q.sh <<'EOF'
set -e
umask 077
python3 - <<'PY'
import re
env = dict(l.split('=', 1) for l in open('/etc/kiro-receiver/receiver.env').read().splitlines() if '=' in l)
m = re.match(r'(.+?):(.+)@tcp\((.+):3306\)/(\w+)', env['DATABASE_DSN'])
open('/root/.kiro-q.cnf', 'w').write(
    f'[client]\nuser={m[1]}\npassword={m[2]}\nhost={m[3]}\ndatabase={m[4]}\n'
    f'ssl-ca={env["DB_CA_FILE"]}\nssl-verify-server-cert\n')
PY
trap 'rm -f /root/.kiro-q.cnf' EXIT
mysql --defaults-file=/root/.kiro-q.cnf -t -e "
SELECT event_time, user_email, model_name, credits_used, tool_calls FROM kiro_chat_message ORDER BY event_time DESC LIMIT 5;
SELECT event_time, tool_name, tool_kind, tool_outcome, tool_ms FROM kiro_tool_call ORDER BY event_time DESC LIMIT 5;"
EOF
deploy/ssmrun.sh $EC2_RECV /tmp/q.sh 60
```

`tool_calls` 列是模型要求调用的工具,例如 `{"read_file": 1}`。工具真正执行后,`kiro_tool_call` 表里才会有对应的行。

## 11. 业务系统怎么查

业务系统的安全组要在 `SG_RDS` 里放行(第 3 步的 `BIZ_SG`)。只读账号 `kiro_reader`,密码在 `kiro/biz-db-reader` 密钥里,连接要开 TLS。

**增量拉取用 `ingested_at` 做游标,不要用 `event_time`。** 工具调用事件最多会晚到 45 分钟。时间都是 UTC。

```sql
-- 增量拉取: 只要 MCP 工具的失败调用
SELECT * FROM kiro_tool_call
WHERE ingested_at > ?                 -- 上次拉到的最大 ingested_at
  AND tool_kind = 'MCP'
  AND tool_outcome IN ('ERROR','FAULT')
ORDER BY ingested_at
LIMIT 1000;

-- 每个用户今天(UTC)用了多少 credits
SELECT user_email, SUM(credits_used) AS credits
FROM kiro_chat_message
WHERE event_time >= UTC_DATE()
GROUP BY user_email ORDER BY credits DESC;

-- 每个技能加载了多少次
SELECT skill_name, COUNT(*) FROM kiro_tool_call WHERE tool_kind = 'SKILL' GROUP BY skill_name;

```

表里没有的字段,以及被过滤掉的事件,都在 S3 里。见 11.1。

### 11.1 用 Athena 查 S3 里的原始事件

S3 里每个文件是 gzip 压缩的 JSON,每行一条事件:

```json
{"time":"2026-12-29T01:18:19.296Z","resource":{"kiro.account.id":"...","kiro.profile.id":"..."},"attributes":{"kiro.event.name":"kiro.tool.call","kiro.tool.name":"read_file", "...": "..."}}
```

在 Athena 里建表。`<S3_BUCKET>` 和 `<S3_PREFIX>` 换成配置文件里的值:

```sql
CREATE EXTERNAL TABLE kiro_events_raw (
  `time`     string,
  resource   map<string,string>,
  attributes map<string,string>
)
PARTITIONED BY (dt string, hour string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://<S3_BUCKET>/<S3_PREFIX>/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.dt.type'='date', 'projection.dt.format'='yyyy-MM-dd', 'projection.dt.range'='2026-01-01,NOW',
  'projection.hour.type'='integer', 'projection.hour.range'='0,23', 'projection.hour.digits'='2',
  'storage.location.template'='s3://<S3_BUCKET>/<S3_PREFIX>/dt=${dt}/hour=${hour}/'
);
```

查询时带上 `dt` 条件,只扫需要的日期,更快也更省钱:

```sql
SELECT attributes['kiro.mcp.server'] AS server, COUNT(*) AS calls
FROM kiro_events_raw
WHERE dt BETWEEN '2026-12-01' AND '2026-12-31'
  AND attributes['kiro.event.name'] = 'kiro.tool.call'
GROUP BY 1 ORDER BY 2 DESC;
```

用了分区投影(partition projection),新的日期目录不用手动加分区。数字和布尔字段在这张表里都是字符串,需要时用 `CAST` 转换。

## 12. 日常运维

### 12.1 从 S3 补数据到 MySQL

S3 里有全部原始事件,可以从它补回 MySQL。用得到的情况:

- 日志里有 `DB WRITE FAILED`:数据库出过问题,修好后补那段时间。
- 改了 `EVENT_TYPES` 或关键字,想按新设置补回以前的数据。

补数据用的是 EC2-2 上**当前的**过滤设置。已经在库里的行会被主键跳过,重复执行没关系。超过 `RETENTION_DAYS` 的数据补进去后,下一次清理时又会被删掉。

```bash
source ~/kiro-deploy.env
DAY=2026-12-28          # 补哪一天(UTC)
HOUR=                   # 只补某个小时就填两位数, 例如 01; 留空 = 补一整天
cat > /tmp/replay.sh <<EOF
set -euo pipefail
export AWS_DEFAULT_REGION=$REGION
D=\$(mktemp -d /data/kiro-spool/replay.XXXX); trap 'rm -rf \$D' EXIT
aws s3 cp --recursive --quiet "s3://$S3_BUCKET/$S3_PREFIX/dt=$DAY/${HOUR:+hour=$HOUR/}" \$D/
chown -R kiro:kiro \$D
echo "files: \$(find \$D -name '*.jsonl.gz' | wc -l)"
set -a; . /etc/kiro-receiver/receiver.env; set +a
find \$D -name '*.jsonl.gz' | sort | while read -r f; do
  runuser -u kiro -- /usr/local/bin/kiro-receiver -replay "\$f" 2>&1 | tail -1
done
EOF
deploy/ssmrun.sh $EC2_RECV /tmp/replay.sh 3600
```

### 12.2 本地暂存区

- 在 EC2-2 的 `/data/kiro-spool/`。`current.jsonl` 是正在写的文件,`ready/` 里是等着上传的文件。
- 正常时上传很快,`ready/` 基本是空的。查看还有多少没上传:

```bash
source ~/kiro-deploy.env
printf 'curl -s localhost:8080/statusz; ls /data/kiro-spool/ready | wc -l\n' > /tmp/sp.sh
deploy/ssmrun.sh $EC2_RECV /tmp/sp.sh 60
```

- S3 连不上时,文件会留在本地,程序每隔一段时间自动重试,最长 5 分钟一次。恢复后会按顺序全部传完,不用手动处理。
- 程序重启后,没写满的 `current.jsonl` 会马上当作一个文件上传。
- 不要手动删除 `ready/` 里的文件,它们还没传到 S3。

### 12.3 证书

`certbot-renew.timer` 每天检查两次,到期前 30 天自动续期并 reload Nginx。检查:

```bash
source ~/kiro-deploy.env
cat > /tmp/cert.sh <<'EOF'
systemctl list-timers certbot-renew.timer --no-pager
certbot renew --dry-run
EOF
deploy/ssmrun.sh $EC2_NGINX /tmp/cert.sh 300
```

80 端口不能关,DNS A 记录不能删,否则续期会失败。

### 12.4 换 token(不丢数据)

新旧 token 先同时有效,切换完再删旧的。

```bash
source ~/kiro-deploy.env
NEW_TOKEN=$(openssl rand -hex 32)

# 1. EC2-2 同时接受新旧两个
cat > /tmp/r1.sh <<EOF
sed -i '/^AUTH_TOKEN_NEXT=/d' /etc/kiro-receiver/receiver.env
echo "AUTH_TOKEN_NEXT=$NEW_TOKEN" >> /etc/kiro-receiver/receiver.env
systemctl restart kiro-receiver
EOF
deploy/ssmrun.sh $EC2_RECV /tmp/r1.sh 60

# 2. EC2-1 同时放行新旧两个
cat > /tmp/r2.sh <<EOF
printf '"Bearer %s" 1;\n' "$NEW_TOKEN" >> /etc/nginx/kiro-token.map
nginx -t && systemctl reload nginx
EOF
deploy/ssmrun.sh $EC2_NGINX /tmp/r2.sh 60

# 3. 改密钥, Kiro 下一次发送就用新的
umask 077; printf '{"OTEL_EXPORTER_OTLP_ENDPOINT":"https://%s","OTEL_EXPORTER_OTLP_HEADERS":"Authorization=Bearer %s"}' \
  "$HOST" "$NEW_TOKEN" > /tmp/ev.json; umask 022
aws secretsmanager put-secret-value --secret-id $EVENTS_SECRET_ARN --secret-string file:///tmp/ev.json
rm -f /tmp/ev.json /tmp/r1.sh /tmp/r2.sh; unset NEW_TOKEN
```

4. 等 30 分钟,确认 EC2-2 日志里没有 401。
5. 删掉旧 token:重新执行第 7 步和第 8 步的脚本。它们会从密钥读出新 token,重写两边的配置,只留新 token。

建议每 90 天换一次,怀疑泄露时马上换。

### 12.5 看负载,换机型

**看负载**(CloudWatch 控制台,或下面的命令):

| 看什么 | 指标 | 该升级的信号 |
|---|---|---|
| EC2 的 CPU | `AWS/EC2` 的 `CPUUtilization` | 长期超过 60% |
| `t` 系列的 CPU 积分 | `AWS/EC2` 的 `CPUCreditBalance` | 一直往下掉,接近 0 |
| EC2-2 的磁盘 | 在 EC2-2 上执行 `df -h /` | 用量超过 70% |
| RDS 的 CPU | `AWS/RDS` 的 `CPUUtilization` | 长期超过 60% |
| RDS 的磁盘 | `AWS/RDS` 的 `FreeStorageSpace` | 快到 `RDS_MAX_STORAGE` 的上限 |
| 写库报错 | EC2-2 日志里的 `DB WRITE FAILED` | 出现 timeout 类错误 |

```bash
source ~/kiro-deploy.env
avg() { aws cloudwatch get-metric-statistics --namespace $1 --metric-name $2 --dimensions Name=$3,Value=$4 \
  --start-time $(date -u -d '-1 day' +%FT%TZ) --end-time $(date -u +%FT%TZ) --period 3600 --statistics Average Maximum \
  --query 'sort_by(Datapoints,&Timestamp)[-6:].[Timestamp,Average,Maximum]' --output text; }
echo "EC2-2 CPU";  avg AWS/EC2 CPUUtilization InstanceId $EC2_RECV
echo "EC2-1 CPU";  avg AWS/EC2 CPUUtilization InstanceId $EC2_NGINX
echo "RDS CPU";    avg AWS/RDS CPUUtilization DBInstanceIdentifier $RDS_ID
```

**换机型**:先改 `~/kiro-deploy.env` 里的值,再执行下面的命令。新机型的架构要和 `ARCH` 一样,否则机器起不来。

```bash
source ~/kiro-deploy.env

# EC2: 要先停机, 一般停 2 到 3 分钟。弹性 IP 和内网 IP 都不会变
resize_ec2() {   # 用法: resize_ec2 <实例 ID> <新机型>
  aws ec2 stop-instances --instance-ids $1 >/dev/null
  aws ec2 wait instance-stopped --instance-ids $1
  aws ec2 modify-instance-attribute --instance-id $1 --instance-type "{\"Value\":\"$2\"}"
  aws ec2 start-instances --instance-ids $1 >/dev/null
  aws ec2 wait instance-running --instance-ids $1
}
resize_ec2 $EC2_RECV $EC2_RECV_TYPE      # 换 EC2-2
resize_ec2 $EC2_NGINX $EC2_NGINX_TYPE    # 换 EC2-1

# EC2 磁盘: 不用停机, 改完要在机器上扩分区
aws ec2 modify-volume --volume-id $(aws ec2 describe-instances --instance-ids $EC2_RECV \
  --query 'Reservations[0].Instances[0].BlockDeviceMappings[0].Ebs.VolumeId' --output text) --size $EC2_RECV_DISK
cat > /tmp/grow.sh <<'EOF'
sleep 30; growpart /dev/nvme0n1 1 || true; xfs_growfs -d /; df -h /
EOF
cd ~/kiro-realtime-events-connector && deploy/ssmrun.sh $EC2_RECV /tmp/grow.sh 300

# RDS: 换规格时会重启, 中断几分钟
aws rds modify-db-instance --db-instance-identifier $RDS_ID --db-instance-class $RDS_CLASS --apply-immediately
```

两个服务都设置了开机自启,机器重启后会自己起来。

**换机型期间会怎样:**

| 换哪个 | 期间会怎样 | 数据会丢吗 |
|---|---|---|
| EC2-1 | Kiro 连不上接收端,会重试约 10 分钟 | 停机超过 10 分钟,这段时间的事件会丢 |
| EC2-2 | Nginx 返回 502,Kiro 会重试 | 同上 |
| RDS | 程序写库失败,但事件照常存进 S3 | 不丢,恢复后按 12.1 从 S3 补数据 |

尽量在没人用 Kiro 的时候换。

## 13. 排错

| 现象 | 先看哪里 | 常见原因 |
|---|---|---|
| 报 `no permissions boundary allows` | IAM 角色 | 权限边界没放行,见 1.1 |
| `ssmrun.sh` 一直等不到结果 | 5.2 的 Online 检查 | 实例没装上 SSM 角色,或者没有公网出口 |
| 第 7 步 `go build` 失败 | 输出的错误 | 下载 Go 1.26 或依赖时连不上网 |
| 第 7 步 `mysql` 报 `caching_sha2_password` | 客户端插件 | `dnf install mariadb-connector-c` 没装上 |
| 第 7 步 `mysql` 连不上 RDS | `SG_RDS` | 没放行 `SG_RECV`;RDS 还没 available |
| 第 8 步一直等 DNS | `dig +short A $HOST` | A 记录没加、加错、还没生效 |
| certbot 报 `Timeout during connect` | `SG_NGINX` | 80 端口没对 `0.0.0.0/0` 开放 |
| certbot 报 CAA 错误 | `dig CAA $DOMAIN` | 加 `0 issue "letsencrypt.org"` |
| 带 token 的请求返回 502 | EC2-2 服务、`SG_RECV` | 程序没起来;8080 没放行 `SG_NGINX` |
| Kiro 控制台 Test 失败,提示 "test datapoint" | 10.2 的 Nginx 日志 | 填到了每日指标页签,日志里是 `POST /v1/metrics 403`。改填实时事件页签,见 9.2 |
| 带 token 的请求返回 403 | `/etc/nginx/kiro-token.map` | 里面的 token 和密钥不一致,重跑第 8 步 |
| EC2-2 日志里有 401 | `receiver.env` | 程序的 token 和密钥不一致,重跑第 7 步 |
| 日志里有 `DB WRITE FAILED` | RDS 状态 | 数据库不可达或密码错;修好后按 12.1 补数据 |
| 日志里 `rejected` 大于 0 | `WARNING` 那一行 | 收到别的账号的数据,token 可能泄露,按 12.4 马上换 |
| 只有 chat,没有 tool | `tool_calls` 列、客户端版本 | 工具事件最多晚到 45 分钟;Kiro IDE 要 1.7.76 以上,Kiro CLI 要 3.8.0 以上,更新后要重启。用 1.3 节的 SQL 找出版本太旧的用户 |
| 有 `SPOOL WRITE FAILED` 错误,Kiro 收到 503 | EC2-2 磁盘(`df -h /`) | 磁盘满了。多半是 S3 长时间传不上去,先看下一行;必要时扩容磁盘(12.5) |
| 有 `S3 UPLOAD FAILED` | 报错内容、`/statusz` | `AccessDenied`:EC2 角色的 `kiro-otel-s3` 策略里桶名或前缀不对(4.2);`NoSuchBucket`:桶没建(4.3)。修好后会自动补传 |
| S3 里一直没有新文件 | 10.2 的日志 | 事件不到 1000 条时,要等 `BATCH_MAX_WAIT`(默认 5 分钟)才上传 |
| MySQL 里没有某类数据,S3 里有 | `EVENT_TYPES`、`FILTER_KEYWORDS`、日志里的 `filtered` | 被过滤掉了。改设置后重跑第 7 步,需要旧数据就按 12.1 补 |
| 有 `PURGE FAILED` | 报错内容 | 写入账号没有 DELETE 权限,重跑第 7 步 |

## 14. 回退和清理

**回退**:在 Kiro 控制台的 Real-time events 页签,把凭证改回原来的密钥(例如 `kiro-otel/events`),发布。约 5 分钟后数据回到原来的地方。

**清理**:删除前先确认业务系统不再需要这些数据。RDS 开了删除保护,删除方法见附录 A.7。S3 桶要先清空才能删除,清空后数据无法恢复。其他资源都带 `project=kiro-otel` 标签,可以在 Resource Groups 里按标签找出来。

## 附录 A:创建和启动 RDS MySQL

在 CloudShell 执行。需要先做完第 2、3 步。

### A.1 参数

```bash
source ~/kiro-deploy.env
RDS_ID=kiro-otel-mysql; RDS_DB=kiro; RDS_ADMIN_USER=kiroadmin
# 规格和磁盘大小在 ~/kiro-deploy.env 里设置: RDS_CLASS、RDS_STORAGE、RDS_MAX_STORAGE
RDS_VERSION=$(aws rds describe-db-engine-versions --engine mysql \
  --query 'DBEngineVersions[?starts_with(EngineVersion,`8.4.`)].EngineVersion' --output text | tr '\t' '\n' | sort -V | tail -1)
echo $RDS_VERSION
save RDS_ID RDS_DB RDS_ADMIN_USER RDS_VERSION
```

### A.2 子网组

至少两个不同可用区的子网:

```bash
aws rds create-db-subnet-group --db-subnet-group-name $RDS_ID \
  --db-subnet-group-description "kiro otel" --subnet-ids $SUB_A $SUB_B $SUB_C
```

`SUB_C` 留空时,去掉它。

### A.3 创建实例

```bash
aws rds create-db-instance --db-instance-identifier $RDS_ID \
  --engine mysql --engine-version $RDS_VERSION \
  --db-instance-class $RDS_CLASS --allocated-storage $RDS_STORAGE --max-allocated-storage $RDS_MAX_STORAGE \
  --storage-type gp3 \
  --db-name $RDS_DB --master-username $RDS_ADMIN_USER --manage-master-user-password \
  --vpc-security-group-ids $SG_RDS --db-subnet-group-name $RDS_ID \
  --no-publicly-accessible --storage-encrypted --backup-retention-period 7 \
  --auto-minor-version-upgrade --deletion-protection --tags Key=project,Value=kiro-otel
```

| 参数 | 作用 |
|---|---|
| `--manage-master-user-password` | 管理密码由 RDS 生成,存进 Secrets Manager |
| `--no-publicly-accessible` | 没有公网地址 |
| `--storage-encrypted` | 磁盘加密 |
| `--backup-retention-period 7` | 每天自动备份,保留 7 天 |
| `--deletion-protection` | 防止误删 |

### A.4 等待启动

一般 10 到 20 分钟。创建完会先做一次备份(`backing-up`),之后变成 `available`:

```bash
aws rds wait db-instance-available --db-instance-identifier $RDS_ID
aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].DBInstanceStatus' --output text
```

### A.5 取连接信息

```bash
RDS_HOST=$(aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].Endpoint.Address' --output text)
RDS_ADMIN_SECRET_ARN=$(aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].MasterUserSecret.SecretArn' --output text)
save RDS_HOST RDS_ADMIN_SECRET_ARN
echo $RDS_HOST
```

做完回到第 5.2 步。

### A.6 启动和停止

| 操作 | 命令 |
|---|---|
| 停止(最多停 7 天,之后自动启动) | `aws rds stop-db-instance --db-instance-identifier $RDS_ID` |
| 启动 | `aws rds start-db-instance --db-instance-identifier $RDS_ID` |
| 看状态 | `aws rds describe-db-instances --db-instance-identifier $RDS_ID --query 'DBInstances[0].DBInstanceStatus' --output text` |

停止期间写不进库,日志会报 `DB WRITE FAILED`。事件照常存进 S3,启动后按 12.1 补数据。

### A.7 删除

会删掉库里的数据。先关删除保护,删除时留一个最终快照,以后可以用它恢复:

```bash
aws rds modify-db-instance --db-instance-identifier $RDS_ID --no-deletion-protection --apply-immediately
aws rds delete-db-instance --db-instance-identifier $RDS_ID --final-db-snapshot-identifier $RDS_ID-final
```

### A.8 费用

按默认机型估算。换了机型,费用会跟着变。

| 项目 | 大约费用(us-east-1,按需,每月) |
|---|---|
| RDS `db.t4g.small` + 50 GB gp3 | 约 31 美元 |
| EC2-1 `t4g.micro` + 20 GB | 约 8 美元 |
| EC2-2 `t4g.small` + 30 GB | 约 15 美元 |
| 公网 IPv4(弹性 IP 和 EC2-2 的公网 IP,各 0.005 美元/小时) | 约 7 美元 |
| Secrets Manager 3 个密钥 + KMS key | 约 2 美元 |
| S3(2000 个用户,每月新增 3 到 4 GB,每天约 1500 次上传) | 第一年每月 1 美元以内 |
| Athena(按扫描的数据量收费) | 按 `dt` 查一天的数据,每次不到 1 美分 |

价格以 AWS 官网为准。

## 附录 B:设计说明(维护者参考)

部署不需要读这一节。它记录脚本里一些做法的原因,方便以后修改脚本时参考。

| 做法 | 原因 |
|---|---|
| 两台 EC2 放在公有子网,EC2-2 也有公网 IP | 默认 VPC 只有公有子网,没有 NAT。EC2-2 要上网装软件、下载 Go。它的安全组只放行 EC2-1 的 8080,公网连不进来 |
| 在 EC2-2 上编译程序 | 本地编译的程序和机器的 CPU 架构不一定相同(`t4g` 是 arm64)。在机器上编译,两种架构都能用。AMI 按 `ARCH` 选 |
| 编译时设 `GOTOOLCHAIN=auto` | `go.mod` 要求 Go 1.26,系统自带的 Go 可能更旧,这样会自动下载 |
| 装 `mariadb105` 和 `mariadb-connector-c` | Amazon Linux 2023 没有 `mysql` 客户端包。`mariadb-connector-c` 提供 MySQL 8 默认的 `caching_sha2_password` 登录方式 |
| 下载 RDS 根证书 `global-bundle.pem` | 数据库账号都设了 `REQUIRE SSL`,连接时要校验 RDS 的证书 |
| 写入账号有 SELECT、INSERT、UPDATE 权限 | 去重用的 `INSERT ... ON DUPLICATE KEY UPDATE` 需要 UPDATE 权限。写入账号没有 DELETE 权限 |
| 管理密码用 python 写进临时 option 文件 | RDS 生成的密码可能带特殊字符,直接写在命令行里容易出错 |
| 注释掉 `nginx.conf` 自带的 `server` 块 | Amazon Linux 2023 自带一个 80 端口站点,会和本方案的 80 端口配置冲突 |
| 加 `map_hash_bucket_size 128;` | `"Bearer " + 64 位 token` 有 71 个字符,超过 Nginx 默认的 64,`nginx -t` 会报 `could not build map_hash` |
| token 放在单独的 `/etc/nginx/kiro-token.map` | 只有 root 能读;换 token 时只改这个文件 |
| 第 2 步 `nginx -t` 失败时,先移走 443 配置 | 重复执行脚本时,已有的 443 配置可能有问题,会让 80 端口的检查也失败。第 5 步会重新生成 443 配置 |
| 删除 `conf.d/kiro-otel.conf` | 早期版本的脚本用过这个文件名,它和现在的 80 端口配置冲突,会报 `duplicate default server` |
| reload 后等 3 秒再测 | reload 是异步的,马上测 443 可能连不上,返回 `000` |
| certbot 用 webroot 方式 | 不需要停掉 Nginx;续期由 `certbot-renew.timer` 完成,续期后自动 reload |
| 文件经 Session Manager 传到 EC2 | 不用开 22 端口,也不用建 S3 桶 |
| 部署时由 AI 代理执行的限制 | 由 Kiro Crew 这类 AI 代理执行时,加安全组入站规则、修改 S3 桶配置会被代理的安全策略拦下。这两类操作要由人在 CloudShell 执行 |
| 控制台 Test 的测试记录不入库 | 它的 `kiro.event.name` 不是两种业务事件,接收程序记为 `skipped`,只存进 S3 |
| 先写本地暂存区,再上传 S3 | 写本地文件后才给 Kiro 回 200。S3 暂时不可用、程序重启,数据都不会丢 |
| 写库失败也回 200 | Kiro 只重试约 10 分钟。数据已经在暂存区里,之后从 S3 补库,比让 Kiro 重试更可靠 |
| 过滤器只作用于 MySQL | S3 存全部事件,改了过滤条件还能补回旧数据。S3 很便宜 |
| MySQL 不存原始 JSON | 原始 JSON 约占每行的 80%。S3 里已经有一份 |
| 多行 INSERT,每条最多 500 行 | 高峰一批可能有一千多条,逐行插入太慢。500 行 × 20 列远低于 MySQL 每条语句 65535 个参数的上限 |
| 按 `ingested_at` 分批删除,每批 5000 行 | 这一列有索引;分批删除不会长时间锁表,不拖慢写入 |
| 写入账号有 DELETE 权限 | 定期删除旧数据要用。万一被误删,可以从 S3 补回 |
| 别的账号的数据直接丢弃 | 不写 MySQL,也不写 S3 |
| 过滤器的开销 | 在 `t4g.small` 上实测:10 个关键字、查所有字段,每条事件约 2.6 微秒;100 个关键字约 13 微秒。比解析数据本身还快 |

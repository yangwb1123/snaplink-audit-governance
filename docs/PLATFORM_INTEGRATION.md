# Aero 平台联调（本机）

本页说明如何把本仓库放进真实本地平台栈（Snaplink + Aero ID/IM/Vault）做
集成验收。它验证**入站契约**：Snaplink 给身份，Aero 给审计事实，Snaplink
Console 读证据；本仓库不反向调用业务服务。

平台编排来自兄弟仓 `aero-im`（`deploy/platform/compose.yaml`），本仓库是其中的
`audit-governance` 服务（从当前源码构建）。**不要修改兄弟仓**；所有本地密钥放在
本仓库之外的私有 env 文件。

## 1. 启动平台栈

```bash
# 在私有目录准备 env（不要把真实密钥写进仓库）
# 参考 aero-im/deploy/platform/.env.example 生成全部 change/replace 值
docker compose --env-file /path/to/private/platform.env \
  -p audit-platform-int \
  -f ~/aero-im/deploy/platform/compose.yaml \
  up -d --build snaplink-init snaplink snaplink-config-sync \
  audit-governance-postgres audit-governance-init audit-governance-migrate \
  audit-governance-edge audit-governance audit-bootstrap
```

入口：Snaplink `http://localhost:28080`、Audit API `http://localhost:28089`。
`audit-bootstrap` 会自动创建租户 `platform-local`、三个 Aero 来源
（`aero-id.*`、`aero-im.source`、`aero-vault.*`）和对应 Schema。

> `-p` 只改变 Compose project 名称，不保证网络隔离：若编排中的网络显式设置
> `name: aero-platform`，不同 project 仍可共享该网络；显式命名的卷也不因 `-p` 自动隔离。
> 启动前须核对解析后的资源归属、端口与已有栈，不能把换 project 当作隔离证明。
> 只清理由本次 project 独占且获授权的容器/卷；共享或未知资源保留。

## 2. 协议级联调检查

协议脚本会写入**合成审计事实**，因此入口首先要求环境变量
`AUDIT_PLATFORM_INTEGRATION_AUTHORIZED` **精确等于字符串 `true`**。未设置、空值、
大小写变体、`1` 或带空白值均退出 `2`（`not_authorized`），在解析配置、读取私有文件、
构造 HTTP 客户端和联网之前停止；旧的直接环境凭据方式同样受此开关约束。该开关只是
本次测试操作的显式许可，不是平台授予的权限。

私有 env 文件通过 `PLATFORM_ENV_FILE` 传入路径，由 Python 进程**原位只读**，不
`source`/`eval`/复制/导出整文件，也不修改 `os.environ`。文件须为当前 UID 所有的
普通单链接文件、group/other 权限为 0，拒绝叶 symlink、目录、FIFO/特殊文件和多链接；
主机缺少必需的 `O_NOFOLLOW`/`O_NONBLOCK` 能力也拒绝读取，不静默降级；
最多 1 MiB，仅解析白名单键的字面量赋值（支持可选 `export` 与单/双引号）。
未设置路径时才保留旧的直接环境变量别名；路径一旦显式设置即权威，空/坏路径、缺键
绝不回退到 ambient 秘密，也不混用半份文件。文件键映射如下：

| 文件中的 canonical 键 | 程序内 alias |
|---|---|
| `SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP` | `PLATFORM_BOOTSTRAP_CLIENT_SECRET` |
| `AERO_ID_AUDIT_CLIENT_SECRET_PLATFORM_LOCAL` | `AERO_ID_AUDIT_SECRET` |
| `SNAPLINK_CLIENT_SECRET_AERO_IM_AUDIT` | `AERO_IM_AUDIT_SECRET` |
| `SNAPLINK_CLIENT_SECRET_AERO_VAULT_AUDIT` | `AERO_VAULT_AUDIT_SECRET` |

文件内容示例（仅键名占位；真实值由受控 launcher/secret manager 注入，不提交仓库）：

```text
# /path/to/private/platform.env, mode 0600
SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP=<secret>
AERO_ID_AUDIT_CLIENT_SECRET_PLATFORM_LOCAL=<secret>
SNAPLINK_CLIENT_SECRET_AERO_IM_AUDIT=<secret>
SNAPLINK_CLIENT_SECRET_AERO_VAULT_AUDIT=<secret>
```

可直接按路径运行；协议工具只接受 `--report`，不接受任何密钥或 Bearer CLI 参数：

```bash
AUDIT_PLATFORM_INTEGRATION_AUTHORIZED=true \
PLATFORM_ENV_FILE=/path/to/private/platform.env \
AUDIT_API_URL=http://127.0.0.1:28089 \
SNAPLINK_TOKEN_URL=http://127.0.0.1:28080/token \
AUDIT_TENANT=platform-local \
python3 test/e2e/platform_audit_integration.py \
  --report /path/to/run/audit-platform-report.json
```

API/token URL 和 tenant 在打开私有文件之前验证：仅接受不含 userinfo、query、fragment
的 loopback HTTP(S)。不继承环境代理，不跟随 redirect。授权后会先取得并校验全部四个
token 的 JSON 顶层、`token_type` 和申请 scope 的完整覆盖，任一缺失/不足都在首个事件
POST 前停止。响应正文按 1 MiB+1 实际读取检测溢出；HTTP/错形响应只输出固定
`reason`/`check`，不反射响应体、source ID、远端 code、URL 或异常。`--report` 只写固定
检查名与布尔结果，以 `0600` + `O_EXCL` 新建，不覆盖已有文件或 symlink；报告写失败
不会宣称检查通过。

覆盖：平台 token/租户、三来源/三 Schema 契约、逐客户端摄入、重复幂等、
同 ID 异内容冲突、租户错绑、Schema 字段拒绝、跨来源拒绝、租户查询、
Snaplink Console 兼容读（含 `client_id` 过滤与 `no-store`）、回执元数据。

## 3. Web 联调

```bash
cd web
AUDIT_API_PROXY=http://localhost:28089 \
SNAPLINK_API_PROXY=http://localhost:28080 \
VITE_AUDIT_API_BASE_URL=/audit-api \
VITE_SNAPLINK_ISSUER=http://localhost:28080 \
VITE_SNAPLINK_DISCOVERY_URL=/snaplink-api/.well-known/openid-configuration \
VITE_SNAPLINK_API_BASE_URL=/snaplink-api \
VITE_SNAPLINK_HOSTED_LOGIN_URL=http://localhost:28080/auth/login \
VITE_SNAPLINK_CLIENT_ID=audit-governance-web \
VITE_SNAPLINK_RESOURCE=audit-governance \
VITE_SNAPLINK_SCOPE="openid profile audit:event:read audit:operation:read audit:export:create audit:integrity:verify audit:legal_hold:manage audit:policy:read audit:policy:write audit:platform:cross_tenant" \
pnpm dev
```

```bash
# 由受控 launcher/secret manager 预先白名单注入 AUDIT_WEB_PASSWORD；不 source 私有 env。
# 浏览器实测：真实 PKCE/JWT、目录接入状态、事件、详情回执；token 不落存储
AUDIT_WEB_URL=http://localhost:5178 \
AUDIT_API_URL=http://localhost:28089 \
SNAPLINK_IDP_URL=http://localhost:28080 \
SNAPLINK_HOSTED_LOGIN_URL=http://localhost:28080/auth/login \
pnpm exec playwright test test/browser/platform.e2e.ts
```

浏览器测试走 Snaplink 的 **password provider 适配器**（真实 code/PKCE/JWT/JWKS），
不是兄弟仓的 Flutter Hosted Login UI；完整 Hosted Login UI 仍需单独验收。
上述旧 profile 的 `AUDIT_WEB_PASSWORD` 仍须由受控 launcher/secret manager 以白名单
方式注入。浏览器不读取私有 env 文件；下面的新 Python launcher 仅向其传递一个已选密码。

### 3.1 可复现的生产 Web 证据入口

本入口不启动/重配平台 IdP，不注册客户端、创建用户、修改 grants 或切换身份。须预先有：

- Linux `/proc`、系统 Python 3、Git、Go ≥1.26.10（本机工具链和完整离线 module cache）；
- Node ≥20、按 `web/pnpm-lock.yaml` 预装的依赖，特别是 `@playwright/test` **1.60.0**、
  Vite/Svelte/Iris，以及已安装的 **Google Chrome**（Playwright `channel: chrome`）；
- 已运行的本机 Snaplink，默认 `http://localhost:28080`；既有 public client
  `audit-governance-web`、resource `audit-governance`、注册 callback origin
  **`http://localhost:5178`**，以及既有本机 **admin 测试身份**与 password provider；
- 账号/客户端已被服务端授予各 scenario 所需的最小 scopes：integrity 为
  `openid profile audit:integrity:verify audit:policy:read audit:platform:cross_tenant`；
  local digest 为 `openid profile audit:export:create audit:policy:read audit:platform:cross_tenant`；
  operation/aggregate 为 `openid profile audit:operation:read audit:policy:read audit:platform:cross_tenant`。
  缺权限必须失败，不通过补 grant、换账号或改页面能力绕过。

在仓库根执行这一条公共命令（占位路径换成自己的真实私有路径，不依赖任何历史 run 目录）：

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-private-evidence make web-evidence-e2e
```

Make 仅执行 `/usr/bin/python3 -B test/e2e/platform_web_evidence.py`。也可直接运行它并用
`--output-dir /path/to/new-private-evidence` 代替输出环境变量；二者同时设置须一致。
**授权值非精确 `true` 时，退出 2/Missing，零文件读取/创建、零 HTTP、零子进程。**
授权后先验证所有输入，再读取秘密。不存在 password/token argv 或 demo 默认密码。

`PLATFORM_ENV_FILE` 原位复用未修改的 `platform_private_env`，只读取
**`SNAPLINK_ADMIN_PASSWORD`** 一个 canonical 键，使用第 2 节的文件/字面量安全规则。
只要该变量已设置（包括空值），文件即权威；空/坏路径、权限错误或缺键绝不回退。
只有该路径变量**未设置**时，才接受受控 launcher 直接注入的 `AUDIT_WEB_PASSWORD`。
不 source/eval/复制/导出整文件，不修改 `os.environ`。密码只给浏览器，绝不给 Go、Vite
或 Native API，不进 argv、日志、manifest 或摘要。

非敏感覆盖只有 `SNAPLINK_IDP_URL` 和 `AUDIT_NATIVE_API_PORT`。IdP 只接受无 path
（末尾 `/` 也拒绝）、userinfo、query、fragment 的 **localhost HTTP(S) origin**；
不能用 `127.0.0.1` 替换 OIDC host。discovery issuer、JWKS、authorization/token 及其他
声明的 endpoint 必须精确同源；直接有界读取、不继承代理、不跟随 redirect。
Hosted URL 固定从该 origin 计算为 `/auth/login`，client/resource/admin/callback 不变。
Native 默认绑定 `127.0.0.1:28189`，仅允许 1024–65535 的端口覆盖（不能占 callback/IdP
端口）；拒绝输入 `AUDIT_API_URL` 或 `AUDIT_NATIVE_API_URL`，不能指定旧共享 API。
外部 DSN/S3/Kafka/Vault/proxy/NODE_OPTIONS/VITE 秘密及整 env 路径均不传入子环境。
`TMPDIR` 若已设置只原样保留，不改父环境、Go 既有 cache/temp 或文件系统；不关闭
校验和验证。Go 使用 `GOTOOLCHAIN=auto`、`GOFLAGS=-p=1 -mod=readonly`、
`GOMAXPROCS=2` 与离线 `GOPROXY=off`。缺工具、Chrome、Web 依赖、离线 module cache
或可用本地工具链时退出 2/Missing，**从不安装或下载依赖/工具链**。输入/凭据错形同为 2/Missing；已开始步骤失败退出 1/Failed。

输出目录须为**仓外全新目录**，已有父目录、全部祖先和叶均不得为 symlink；不覆盖或
清空旧证据。目录 0700，launcher JSON 0600/O_EXCL。保留全部产物（包括失败/未知结果）：

| 产物 | 绑定与含义 |
|---|---|
| `source-before.json` / 成功时 `source-after.json` | HEAD、完整 index-stage 摘要、全部 tracked/untracked 非 ignored 源码实际内容/大小/模式；源码漂移失败，不只绑定干净 HEAD |
| `bin/current-audit-api`、`native-build.json` | 本次当前源码的 Go 构建及二进制摘要，非旧部署产物 |
| `web-production/` | 当前 Vite 生产构建；最小环境、`envDir=false`、全新 outDir、`emptyOutDir=false`；页面使用既有公开 runtime-config hook |
| `web-production-manifest.json` | 严格 `{schema_version:1,source_sha256,files:{relative:{sha256,bytes}}}`，摘要与实际读取 size 绑定；路径/目录/叶 symlink、非普通/多链接文件、缺失/额外/变化资产均失败 |
| `browser-result.json` | **只由 B reporter 新建**的固定 `{status,total,passed,failed,skipped}`；A 不补写、不修正；status 仅 passed/failed/timedout/interrupted，安全非负整数，总数 11、计数一致 |
| `data/`、`vite-cache/` | 新建的私有本地 Native 数据及 Vite 构建 cache；不移动 Go cache/temp，不连接平台 PostgreSQL、S3、Kafka 或业务后端；没有密钥文件 |

launcher 使用独立随机签名/加密 keys、新文件状态与本地归档，bootstrap `platform-local`，
关闭 dev auth/dev secrets/local HS256，真实 JWT 由已验证的 IdP JWKS 校验。端口占用
直接拒绝：不借 listener、不健康探测未知 API、不 kill 旧/未知进程。必须证明**本次自有
PID 持有 listener**后才探测 `/readyz`、启动浏览器；执行前后均复核。所有自有 child
stdout/stderr 丢弃，不保存可能含密码/token/callback 的原始日志；仅 Git 元数据有界留在
内存用于源码绑定。进程均为自建 session，leader 在组清理前不 reap，以免 PID/PGID 复用。
正常、失败、取消、超时均 stop/wait 自有资源；停止/关闭失败不能报告成功，不猜回滚或
盲重跑未知 Save/close/rename。单次 **1500 秒绝对总 deadline** 覆盖输入、构建、ready、
browser 和清理（最后 20 秒预留清理，不重新计时）；Go build ≤900 秒、Vite ≤300 秒、
ready ≤30 秒、browser ≤240 秒都受同一剩余预算限制。

浏览器直接执行已安装的 `node web/node_modules/@playwright/test/cli.js test --config
web/test/browser/evidence/playwright.config.ts`，不使用 npx/pnpm 安装路径。明确设置
`AUDIT_CURRENT_WEB_DIST`、`AUDIT_EVIDENCE_OUTPUT_DIR`、`AUDIT_EVIDENCE_RESULT_FILE`、
固定 `AUDIT_WEB_URL`、两个相同的自有 Native API URL、IdP/计算的 Hosted URL，以及单个
`AUDIT_WEB_PASSWORD`。B 的四个 `*.evidence.ts` 不匹配旧默认 `*.e2e.ts`；workers=1、
retries=0、单 test=60s、expect=15s、总 browser=240s，保留原 11 项：integrity 6 + local
file digest 1 + operation 2 + aggregate 2。trace/video/screenshot 硬关闭；
`PLAYWRIGHT_NO_COPY_PROMPT=1` 只禁止 page snapshot，不冒称自动关闭所有 error-context。
敏感 I/O 在固定 `_wrapApiCall` hook 内预先消毒，缺 hook 先失败不发请求；reporter 只写
固定统计，不允许父环境覆盖成 line/HTML/trace 报告。

资产通过 `route.fulfill` 交付注册 origin，不依赖旧 `:5178` Vite/代理。API 只 forward
到自有 Native：允许只读 GET 和精确 `POST /api/v1/integrity/verify`，其他写方法在 fetch
前拒绝；真实 Auth/token 流独立处理，不调用 `bindSource`。完整性核验及必要读自审计
确有本地审计写入，**不是 zero-side-effect**；没有治理/业务写或共享数据更改。
operation/aggregate/job 的受控响应只证明 UI 协议，不是实际业务证据。登录是 password
provider adapter + 真实 code/state/nonce/PKCE/JWT/JWKS，不是 Flutter Hosted UI 或真实 relay。

成功必须同时满足：child 零退出、报告固定 shape、`status=passed`、`total=passed=11`、
`failed=skipped=0`、当前源码/资产复核及清理全成功。报告缺失、错形、重复键、IO 错误、
非零 child、任何 skip/failed 都失败。stdout 仅固定 phase/reason/status/counts JSON，
不反射路径、异常、响应或配置值。当前 worker 只验证 mock 构建/生命周期；真实公共入口
须由已获授权控制器另行执行，不将旧私有浏览器结果冒充本入口通过。本入口不替代完整
quality/Web/安全门禁、真实业务 relay、容量、长期稳定性或正式 COMPLIANCE 验收。

### 3.2 治理目录未知提交的独立浏览器验收

治理目录新增了来源创建/更新、Schema 注册的“未知提交 → 显式只读核对 → 人工重新编辑”
流程，操作说明见 [Web 目录变更结果核对](../web/README.md#目录变更结果核对)。
不新增后端权限或身份能力；当前配置一致也不证明本请求执行成功。

在 §3.1 的相同 Linux/工具、既有 Snaplink / admin / public client 与安全文件前置下，
另用一个**全新**私有输出目录执行：

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-catalog-evidence make web-catalog-e2e
```

它调用原 launcher 的显式 `--profile catalog`，只选择仓内
`web/test/browser/evidence/catalog.playwright.config.ts`，固定 **2** 个顶层场景：

1. Source 提交后受控 503、阻止重复写；核对取消及忽略 Abort 的迟响应；按原快照只读
   比较当前 tenant/id/name/client allow-list/active，重新编辑本身不发送请求。
2. Schema 成功响应错绑、保留草稿及写屏障；显式读取不同、其他版本（本目标未发现）、
   读取失败，检查精确版本与四组字段策略、分区独立和原键盘表行操作。

新 profile 的页面实际请求 scopes 为
`openid profile audit:policy:read audit:policy:write audit:platform:cross_tenant`，均须既有
客户端和账号已被服务端允许；缺失时失败，不补 grant 或换身份。使用既有公开 runtime
config 与 password-provider 适配器，仍非 Flutter Hosted Login UI。

Source/Schema 的 POST/PUT 与目录响应由场景明确 `route.fulfill`；这些写**不转发**到
自有 Native API 或共享平台。新 API 只承担隔离、当前源码构建与生命周期边界，不据此
声称真实配置提交/Outbox/业务 relay。原生产 API forward 白名单仍只有 GET 与精确
integrity POST，未放开治理写。不要把此 profile 指向生产或将受控数据当平台事实。

默认 `make web-evidence-e2e` / `--profile evidence` 始终保持原配置及 **11** 场景；新增 2 项
既不替代、不拆分，也不降低原 11 项门槛。launcher 仅接受这两个代码内固定 profile，
没有任意 count/config/profile 环境覆盖。catalog 报告仍为五个固定键，只有
`status=passed,total=passed=2,failed=skipped=0`、child exit0、源码/资产绑定与清理全成功
才通过；默认 profile 仍要求 11/11。报告器 close 错误必须影响真实 Playwright 最终状态，
不能仅依赖一个被框架吞掉的异常，或文件中残留的 passed JSON。

两入口均须显式授权、仅读取单个密码、使用同一 1500 秒绝对预算及 20 秒清理预留，
workers1/retries0/test60s/expect15s/browser240s、禁 trace/video/screenshot 与脱敏报告契约
不变。每次执行重新构建当前源码、自建独立 API/数据、只停止并 wait 自有进程；不得复用
旧产物/结果文件或因前次失败重复创建实际平台资源。两 profile 的结果分别裁决，不能只
用两个受控场景的成功代替原 11、完整 quality、安全发布或真实平台业务闭环。

### 3.3 本地外证字段核对的独立两场景入口

[外证清单指南](FACT_EXPECTATION.md)提供独立外部记录 → 离线清单工具 → EventDetail
原生 File 本地字段核对的实际操作与格式。仅比较当前观察，不取得身份/下载/执行授权，
不认证清单来源、业务操作、relay、签名或全链，不把合成 fixture 称为实际 Aero 事实。

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env AUDIT_NATIVE_API_PORT=28191 AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-facts-evidence make web-facts-e2e
```

此目标调用**单独** `test/e2e/platform_web_fact_evidence.py`，固定仓内
`factExpectation.playwright.config.ts` 及2个顶层场景，不向原 launcher 增加第三个 profile；
原 evidence11/catalog2 注册表、参数与断言保持。新入口默认28191，仍严格拒占口，
不重用/停止未知 listener。复用原源码/资产绑定、最小环境、授权/单密码加载、1500秒总
预算与20秒清理、pinned hook/固定 reporter，只有2/2零skip、child0和清理成功才Passed。

输入只能是源码绑定的合成 fixture，由入口复制为0600私有 input、实际调用离线工具，
再仅向本入口浏览器传计算出的 `fact-expectation.json` 路径。事件/回执/租户及初始查询
全部受控、不转发业务写；真实 code/PKCE/JWT/JWKS 不等于事实或业务 relay 已验证。
所需既有 scopes 为 `openid profile audit:event:read audit:policy:read audit:platform:cross_tenant`；
不补 grant、换身份或按 token 替换固定 platform-local 预期。默认11/catalog2/本入口2
各用新目录与自有 API，分别报告；并行或连续验收可分别显式分配28189/28190/28191。

### 3.4 导出/Hold 高级范围的独立两场景入口

[高级范围指南](GOVERNANCE_SCOPE.md)说明原14谓词的实际编辑、Field/Digest配对及完整
遮蔽摘要。功能沿用原API/权限/租户/状态机；不是执行、幂等或签名/全链证明。

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env AUDIT_NATIVE_API_PORT=28192 AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-scope-evidence make web-scope-e2e
```

单独 `platform_web_scope_evidence.py` 固定tag scope、仓内governanceScope配置与2个顶层
旅程，非旧launcher第三profile，不alias其他入口或修改旧registry。默认28192，继承
原授权/单密码白名单、最小环境、当前构建/源码资产绑定、1500秒总预算/20秒清理、自有
API listener与stop/wait；不接收metadata文件或任意count/config/API URL，不补grant/换身份。

两个case分别仅请求既有最小scopes：导出为 `openid profile audit:export:create audit:policy:read audit:platform:cross_tenant`；
Hold为 `openid profile audit:legal_hold:manage audit:policy:read audit:platform:cross_tenant`。
fixture tenant固定platform-local。实际编辑原生控件、配对无效零POST、折叠保值、正确
body与遮蔽摘要/回读；全部审计API和治理写由受控fulfill接管，不forward到Native或共享
平台，不据此声称真实导出/Hold持久化、Aero业务或relay。Native仅承担当前源码独立构建
与资源生命周期，真实身份仍为password-provider adapter，不是Flutter Hosted UI。

原11/catalog2/facts2与本入口2分别新目录/自有API，显式端口可用28189/28190/28191/28192。
只有2/2零skip、child0、源码/资产复核和清理全成功才Passed；旧入口门槛不减，禁止
trace/video/screenshot、固定reporter及pinned hook保持。此通过不替代完整工程、安全发布
或真实业务/容量/容灾/正式合规验收。

## 已知边界

- Snaplink 的 discovery 端点按请求 Host 生成。必须统一使用 `localhost`（不要混用
  `127.0.0.1`），否则 issuer 与 endpoint 不同源，Web 会按设计失败关闭。
- 协议级检查不代替真实 relay。第 5 节仅提供 Vault 的受控验收入口；当前真实 relay
  仍为 **blocked / 未验收**，合成夹具通过不解除阻塞。ID/IM 的真实业务 relay 不在
  该脚本范围内，仍须另行验收。
- 本地栈不是生产：不声明容量、容灾、正式 WORM/COMPLIANCE 或安全发布通过。
- 真实 relay、Flutter Hosted Login UI、容量与正式合规仍为 **Missing**；本页命令不改变
  这些状态，也不能把夹具/协议级通过当作发布通过。

## 4. 外部操作事实的只读核对（platform_fact_probe.py）

当控制器已从真实 Aero 操作取得独立外证（含既有 `event_id`、精确来源/Schema 契约和
本 run 授权的服务与凭据）时，可用本工具从审计侧观察同一事件及回执，再把输出的事件
ID 交给现有 Web 详情页复查：

专用只读 Bearer 文件仅允许一个键 `AUDIT_FACT_PROBE_BEARER`；文件权限/大小/解析规则
与第 2 节相同。未设置 `PLATFORM_ENV_FILE` 时，旧的 `AUDIT_FACT_PROBE_BEARER` 直接
环境变量仍可用；路径显式设置后即权威，缺键/坏路径不会回退。Bearer 不接受 CLI 参数，
不写日志、argv 或报告。

```text
# /path/to/private/probe.env, mode 0600
AUDIT_FACT_PROBE_BEARER=<read-only-token>
```

```bash
PLATFORM_ENV_FILE=/path/to/private/probe.env \
python3 test/e2e/platform_fact_probe.py \
  --audit-url http://127.0.0.1:28089 \
  --tenant platform-local \
  --event-id "$EXTERNAL_EVENT_ID" \
  --source-system aero-vault.security \
  --event-type aero-vault.security \
  --schema-id aero-vault.security \
  --schema-version 1
# 可选：追加 --operation-id "$OPERATION_ID" --correlation-id "$CORRELATION_ID"
```

工具只做两次显式带 `tenant_id` 的 GET：单事件与 receipt；不调用 token 端点、不摄入或
合成事件、不访问数据库或业务 API。它要求 loopback Audit URL，拒绝带 userinfo、query
或 fragment 的基地址，限制读取超时和正文大小，禁用环境代理继承与重定向，任一读取失败
都不降级到其他租户查询。成功还要求事件 tenant/event/source_system/event_type/schema_id/
schema_version 精确匹配，receipt 状态属于账本已入账的 `ledgered`/`indexed`/`archived`，
`ledgered_at` 是带时区的严格 RFC3339 时间（接受服务端实际输出的 `Z`、合法数字偏移和
至多纳秒小数，拒绝缺失时区、非法日期、越界偏移、缺失值和 Go 零时间），且事件与回执的
tenant/event/stream/sequence/hash 一致，两个响应都为 `Cache-Control: no-store`。

退出码：`0` 证据核对通过；`1` 授权/身份/证据/读取失败；`2` 未执行（缺输入/凭据或
服务不可用）。stdout 只输出最小 JSON，成功含 `event_id`、`web_event_hash` 和链坐标，
不含 payload、actor 详情、原始响应或后端错误。把 `event_id` 或 `web_event_hash` 交给
现有 Web 即可跳转到 `#events/event/<urlencoded-event-id>` 查看同一事件/回执。

**边界**：这是审计侧的只读观察，不是业务操作执行证明。真实业务操作本身以及 outbox/relay
来源仍须由控制器保留独立外证；本工具通过不能单独宣称 relay、Kafka、ClickHouse、投影
确认、完整性或端到端全链通过。HTTP 夹具测试只证明读取与核对逻辑，不冒充真实 Aero
relay 联调。没有真实服务、凭据及外部事件证据时必须明确记为真实联调未执行
（`not_executed`），不得用夹具结果代替。

## 5. 真实 Vault relay 验收（仅 Vault）

仅供控制器对**已运行且本 run 获明确授权的本机平台栈**执行；当前真实 relay
仍为 **blocked / 未验收**，下列命令不是本阶段的执行授权。不启动/重配服务、不扩权、
不修改兄弟仓或身份配置，不为排障删除历史对象或反复上传：

```bash
# 仅传路径；私有文件原位只读，不 source、不复制、不打印
AUDIT_VAULT_RELAY_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env \
  make e2e-platform-vault-relay
# 非默认端口可直接传非敏感参数（所有地址仅接受 loopback HTTP(S)）
AUDIT_VAULT_RELAY_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env \
  python3 test/e2e/platform_vault_relay.py \
  --vault-url http://127.0.0.1:28081 \
  --audit-url http://127.0.0.1:28089 \
  --token-url http://127.0.0.1:28080/token --tenant platform-local
```

入口首先要求环境变量 `AUDIT_VAULT_RELAY_AUTHORIZED` **精确等于字符串 `true`**；
未设置、空值、大小写变体、`1` 或带空白值均退出 `2`（`not_authorized`），不读取私有
文件、不构造 HTTP 客户端、不联网。该开关是本次操作许可确认，不是授予平台权限。

脚本仅依赖 Python 标准库，私有 env 须为当前用户所有的普通单链接文件、无
组/其他用户权限，拒绝叶 symlink，最多 1 MiB。只保留以下白名单键，支持字面量
赋值、单/双引号和 `export` 前缀；不执行 shell、变量/命令展开，不导出到环境：

- `SNAPLINK_CLIENT_SECRET_AERO_IM_VAULT`
- `SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP`
- `AERO_VAULT_AUDIT_HMAC_KEY`（Vault 已配置的独立 32–4096 字节密钥）

两个 token 均通过 Basic `client_credentials` 获取，密钥/token 不进入 argv、日志或
报告。业务使用既有 `aero-im-vault` 客户端、`resource=aero-vault`、
`scope=read write vault.file.delete`；这只是复用 Vault 客户端，不调用 IM API。
审计读取使用 `platform-audit-bootstrap`、`resource=audit-governance`、
`scope=audit:platform:cross_tenant`，**每次审计请求显式选择 tenant_id**。该平台 scope
依现有契约包含读取权限，但脚本从不调用管理写入或事件摄入 API，也不使用 relay 写入凭据。

**token 前置**：业务客户端必须已获准 `vault.file.delete`；只有 `read write` 不足以
执行当前 Vault 删除契约。仅**本次业务 token 响应 HTTP 400，且解析后 JSON 顶层
`error` 严格等于 `invalid_scope`**，才退出 `2`（`missing_delete_scope`）；描述中的
子串、嵌套字段、畸形正文、其他状态或其他端点均不得这样跳过。其余颁发失败退出 `1`。
两个成功 token 响应都必须显式返回字符串 `scope` 并覆盖各自全部申请权限；缺失、null、
空值、类型错误或不足均退出 `1`，在任何 PUT 前停止。不改平台授权、不换身份绕过、
不伪造成功。申请完整 scope 在上传前完成；实际删除仍以服务端授权为准。

流程：先按两个独立随机请求 ID 的 HMAC 查询确认无既有事实，再使用随机 UUID key 和
`If-None-Match: *` 上传几十字节对象，逐字节回读，然后显式 `hard=0` 软删，并确认普通
读取为 404。上传获成功应答后，即使 JSON、metadata 或回读失败，也恰好尝试一次
同对象 `hard=0` 软删；未知 PUT 结果不猜测回滚、不补发删除，删除失败也不重试。
可能留下本次小对象时必须记为失败，不能声称清理完成；不得反复上传以碰出成功证据。
不硬删、不恢复对象、不清理历史对象、不删除审计事实。

关联完全在内存中复用 Vault 既有契约（参见兄弟仓 `docs/snaplink-audit-governance.md`）：
`HMAC-SHA256(key, domain NUL tenant NUL field NUL value NUL)`，
`domain=aero-vault/audit-governance/v1`，输出 base64url 无 padding；来源用
`source-system/tenant`，请求用 `request/request_id`，目标用
`file-target/(default NUL key)`，并遵循现有 `hmac-sha256:` → aggregate 的
`hmac-sha256.` 分隔符转换。原始请求 ID、路径、内容、HMAC 和响应体不输出或落盘。

业务操作结束后最多轮询 60 秒/60 轮，每次 HTTP 请求上限 5 秒、响应最多 1 MiB，禁用
环境代理和重定向。每次轮询发起**新** `POST /api/v1/events:query` 只读查询，HMAC
筛选放 JSON 正文，不复用冻结成员游标；拒绝未处理的分页/计数异常，不把截断当完整。
必须读到不同 event_id 的新 `file.created` / `file.deleted`：tenant、租户派生来源、
`aero.vault.security@1`、请求 HMAC、目标、file 类型、success、classification/retention
及发生时间均核对。再读取各自 receipt，要求 no-store、账本状态、有效且本次新入账时间，
以及 tenant/event/stream/sequence/hash 与事件一致。缺失事实、超时、403、坏证据或读
自审计失败均退出 `1`（`failed`），业务开始后不改记 SKIP / `not_executed`；不降级为
别租户/来源查询，不注入或合成审计事件。

stdout 只输出最小 JSON：通过时包含三项业务断言、两个事件 ID、receipt 状态及现有 Web
详情锚点；失败只含固定 reason/check。退出 `0` = 本次 Vault 操作及两条关联账本事实已
观察；`1` = 操作/授权/证据失败；`2` = 未显式授权、缺失/非法配置或上述精确的业务
token `invalid_scope` 前置失败。**不证明** relay 本地投递标记、
Kafka、ClickHouse、投影确认、完整性/生产 COMPLIANCE 或 ID/IM relay。

离线回归（HTTP 夹具只证明脚本逻辑，不是上面真实验收的替代）：

```bash
python3 -m unittest discover -s test/e2e -p 'test_platform_*.py'
```

# 核心本地验收（有限证据矩阵）

## 入口与结论边界

```sh
make core-acceptance
```

此目标只运行 `internal/httpapi` 的下列 **10 个顶层测试**，选择式为完整名称的
`^(A|B|...)$`，不是前缀通配或全包测试。Makefile 中的 `$$` 经 make 传给 Go 后是
单个结尾锚点。保留 `-race -count=1 -timeout=10m`，并输出逐测试结果。
`make help` 和 `python3 cli.py make-help` 包含/识别该入口。

新增四个测试使用真正的 `httptest` loopback HTTP、显式签名的 HS256 JWT（固定测试
issuer/audience/时钟、精确 scope、关闭 dev 认证）、真实临时文件账本、归档和读轨迹。
不读取私有 env、真实 IdP/密钥/DSN，不启动共享服务，不调用兄弟产品。
夹具显式关闭响应体、listener、trail/flock；自有请求取消并 join 后再结束夹具。
原六个测试的原夹具和断言保持，不能把其中的开发凭证夹具称为真实 IdP 验证。

**本次交付是新增组合覆盖与可运行入口，不是生产行为修复。** 原测试已经覆盖大量单项
语义；新增断言在现有生产实现上通过。原来没有 `make core-acceptance` 只是 wiring
缺口，不是产品红例。首次新夹具的接口漏实现、将 `wait_for=ledgered` 误认为精确终态
两类失败分别留证，修正夹具而未改生产/旧测试；不将夹具错误冒充安全漏洞。

下表 `Verified` 仅表示 2026-11-02 本 worker 的该本地集合实际通过；不授予全 M1、
长期稳定性、安全发布或控制器最终组合验收通过。运行记录须绑定实际工作树源码，不能
只绑定干净 HEAD（本工作树继承了原 dirty seed）。

## 先核对的规范与已有覆盖

权威契约是 [OpenAPI](../api/openapi/openapi.yaml) 对应 operation、权限、tenant
策略和错误映射，以及 Accepted ADR：

- [0001](adr/ADR-0001.md)、[0009](adr/ADR-0009.md)、[0016](adr/ADR-0016.md)：
  传输非真相、显式租户选择/允许的 all-tenant 例外、治理分区与元数据语义。
- [0022](adr/ADR-0022.md)、[0032](adr/ADR-0032.md)、[0033](adr/ADR-0033.md)：
  当前 Hold 下载门禁、正文/回执身份、必要读自审计、共享预算和追加后撤回。
- [0028](adr/ADR-0028.md)、[0035](adr/ADR-0035.md)、[0038](adr/ADR-0038.md)、
  [0043](adr/ADR-0043.md)：恢复内部认证回放、静默提案/详情、创建与决定分离。
- [0034](adr/ADR-0034.md)、[0036](adr/ADR-0036.md)、[0039](adr/ADR-0039.md)、
  [0044](adr/ADR-0044.md)：Hold/策略只改控制增量、真实 trail 关闭故障、配置与评估边界。

已核对 `scope_matrix_test.go`、`governance_list_test.go`、`governance_status_test.go`、
`receipt_evidence_test.go`、`server_test.go` 的读自审计/恢复流程、
`caller_withdrawal_e2e_test.go`、`restore_cache_test.go`、
`legal_hold_export_http_test.go`，以及 service 的 receipt、retention、restore 回归。
不重新复制完整 scope 矩阵或将已有功能算成新实现；只把指定六项原回归纳入入口。

## 本地自动证据矩阵

每行入口均为 `make core-acceptance`；精确测试名即运行集合，不存在隐藏 regex 分支。
新增测试位于 [core_acceptance_matrix_test.go](../internal/httpapi/core_acceptance_matrix_test.go)。

| 场景 | API / 权限 | 证据类型与有限断言 | 精确测试 | 状态 |
|---|---|---|---|---|
| 当前签名权限、tenant/source 错绑、回执串联 | `POST /events`：`audit:event:write`；`GET /events/{id}`、`/receipt`：`audit:event:read`；平台：`audit:platform:cross_tenant`；事实查询：`audit:policy:read` | 真 HTTP/JWT + 文件证据。缺凭证 `401 unauthorized`；缺/收回 scope 后的新签名凭证 `403 forbidden`；签名 tenant 与事件 body 不符 `422 tenant_mismatch`；client/source 错绑 `403 forbidden`；平台 body/query 冲突或未选择 `400 invalid_request`；其他签名租户不能用 query 选 owner，`404 not_found`。每次前置拒绝后完整 store、事实、receipt、ledger 和非空归档字节不变。成功回执与持久值完全一致，核对 archived/ledgered 时间、tenant/event/stream/sequence/hash、no-store，与归档正文坐标相符；每次只追加准确读事实，HTTP 可查询恰好四次必要读事实 | `TestHTTPCoreAcceptanceAuthorizationAndReceipt` | Verified（本地） |
| 请求撤回和必要自审计故障 | `GET /events/{id}`、`/receipt`：`audit:event:read` | 实际 socket 在 archive Get 在途时取消，明确 join；客户端无成功响应，同一真实 handler 记录 `499 client_cancelled`/固定消息/no-store，追加前零事实且全部字节不变。经既有 Backend/AdminTrail seam 在真实 fsynced 追加后取消，零回执输出，只保留一条准确耐久尝试事实。复用 ADR-0036 已关闭真实文件 trail 的故障 seam：`500 internal_error`/固定消息/no-store，successor 重新打开文件核对零新增事实、零证据改变 | `TestHTTPCoreAcceptanceWithdrawalAndSelfAudit` | Verified（本地） |
| 恢复只记决定、不执行 | `POST /restores/preview`、`GET /restores/{id}`：`audit:operation:read`；创建/approve/reject：`audit:legal_hold:manage` | 真归档事件生成 proposal，`requires_approval=true`、`external_calls=[]`、本地 fold 正确，预演/详情静默且字节不变。创建仅 pending 请求 + 一条准确创建事实；申请人自批/自拒 `403 forbidden`，无决定权限的新签名凭证 `403 forbidden`，跨租户 `404 not_found`，拒绝零写。独立主体批准仅精确 approved 决定 + 一条准确批准事实；重复/相反决定 `409 conflict`、终态不回退，ledger/receipt/归档/读事实不改 | `TestHTTPCoreAcceptanceRestoreDecisionOnly` | Verified（本地） |
| 留存配置、评估与当前 Hold | `PUT /policies/retention`：`audit:policy:write`；GET 配置、`POST /retention/evaluate`：`audit:policy:read`；创建/释放 Hold：`audit:legal_hold:manage` | 同一真实文件 ledger 上，一个合法未配置归档摄入的 indexed 热事件 + 一个真实 archived 事件。缺权限/收回 scope `403 forbidden` 且所有字节不变；配置只增加准确配置增量/事实；评估前后 eligible 1 → 当前 Hold 下 protected 1 → 释放后 eligible 1，精确 Hold ID，签名 tenant 不被 query 覆盖。策略变更不释放 Hold，配置/评估不删改 ledger/receipt/归档，静默读不伪造事实；无 Hold 权限不能释放 | `TestHTTPCoreAcceptanceRetentionAndCurrentHold` | Verified（本地） |
| 平台必须显式选择（已有 34 操作 × 5 种 selector） | OpenAPI scoped query/write 各既有权限 + 平台能力 | 原真实 HTTP 矩阵：遗漏/空/重复/畸形/非法 selector `400 invalid_request`，snapshot 与 trail 不变；不是新增生产行为 | `TestPlatformExplicitSelectionMatrix` | Verified（原覆盖纳入入口） |
| 工作列表隔离、mine/actionable、能力与安全摘要 | `GET /exports`：`audit:export:create`；`GET /restores`：`audit:operation:read`；actionable 另需 `audit:legal_hold:manage` | 原 HTTP 回归：签名租户与平台显式选择、权限/筛选错误、no-store、安全字段、计数；actionable 不是审批授权 | `TestHTTPGovernanceListsIsolationAndCapabilities` | Verified（原覆盖纳入入口） |
| 治理摘要按最小权限过滤 | `GET /governance/status`：export/operation/hold/policy 现有权限至少之一，各分区独立授权 | 原 HTTP 回归：未授权分区省略，不冒充零；精确 tenant；一响应一条必要读事实；`source=control`、`completeness=not_asserted`、`execution=not_tracked`、no-store；不泄露敏感控制细节 | `TestHTTPGovernanceStatusPermissionSectionsAndScope` | Verified（原覆盖纳入入口） |
| 存储回执 lookup/body 身份错绑 | `GET /events/{id}/receipt`：`audit:event:read` | 原受控损坏夹具：`409 conflict`，固定 `conflict: receipt identity mismatch`，no-store、零元数据/成功读事实；不冒称真实文件损坏专项 | `TestHTTPReceiptReadMisboundIdentityFailsClosed` | Verified（原覆盖纳入入口） |
| 必要自审计追加失败/冲突耗尽 | receipt、operation summary/timeline/replay、aggregate timeline、integrity 各既有读/verify 权限 | 原 scripted backend 真实 Save seam：六入口全部 `500` 或 `503`、零新增成功读事实。此行不是文件故障耐久证明；上方新增闭合真实文件 trail 故障路径 | `TestHTTPReadEndpointsFailClosedOnAppendFailure` | Verified（原覆盖纳入入口） |
| 已完成导出被后来当前 Hold 阻断 | `GET /exports/{id}`、`/download`：`audit:export:create` | 原真实 HTTP/归档导出：本租户 `403 forbidden`、精确 `reason=legal_hold` 与自身 Hold ID，零 NDJSON 输出/下载成功事实；跨租户 `404`、不透露 Hold | `TestHTTPExportHold403BodyLeaksNothingCrossTenant` | Verified（原覆盖纳入入口） |

### 不得扩大解读的证据

- **当前权限不是 IdP 即时吊销。** 新 JWT 对同一 subject 移除了 scope，服务按当前签名
  claims 拒绝；不声明旧的未过期有效 JWT 已被在线撤销，不增加身份/角色绑定职责。
- **追加不等于成功交付。** socket 已关闭的调用方收不到 499 body；测试通过真实 handler
  的缓冲观察记录其错误分类。追加后撤回使用只读 Backend/AdminTrail 适配器，Load
  来自真实文件 snapshot、append 进入真实文件 trail，禁止 Save；此 seam 不证明原生
  v2 精确索引的全部取消调度。耐久尝试事实允许保留，但没有成功回执/事件输出。
- **receipt/count 不是完整性。** 回执入账坐标不证明 Kafka 确认、ClickHouse 水位、归档
  当前可用或全历史完整性；正文取证与回执元数据读取是不同证据。工作列表/治理摘要是
  live control 观察。`indexed` 也不是外部投影确认。
- **approved 不是执行。** 本包只核对提案、治理请求、独立主体决定和本仓证据不变；没有
  业务恢复调用、版本绑定执行计划或独立领域执行回执，不能证明外部业务状态已经恢复。
- **retention 是配置/评估，不是删除。** 此评估检查既有热事件候选与当前 Hold；已归档
  事件不因此获得全历史可删除/保全证明。配置/评估均不执行生命周期，不缩短已有对象
  COMPLIANCE，也不替代真实对象版本 Hold 验收。`wait_for=ledgered` 是最小等待级别，
  同步归档可以返回更高状态，不能用错误夹具假设制造生产红。
- 新增测试不调度导出后台工作；原完成导出/Hold 门禁复用已有测试，而非再复制异步导出
  全流程。不调整旧 5 秒等待、10 分钟包上限、生产 deadline、门禁或扫描规则。

## Web 目录变更（独立功能与入口）

来源创建/更新和 Schema 注册的 Web 现在会在超时、5xx 或错绑成功后保存只读提交快照、
暂停相应分区再次写入，并提供精确 tenant / target / version / 全部配置字段的显式只读
核对。当前观察一致、不同、未发现与无法核对分别呈现；有效观察后的“重新编辑（不重发）”
本身零读零写。它不增加请求幂等、条件更新或执行证明，状态仅本页内存，不能据此猜回滚。
详见 [Web 说明](../web/README.md#目录变更结果核对)。

独立公共入口：`make web-catalog-e2e`，授权/安全配置与证据边界见
[平台指南 §3.2](PLATFORM_INTEGRATION.md#32-治理目录未知提交的独立浏览器验收)。
此入口固定 **2** 项当前生产 Web + 真实 Snaplink 身份 + 受控目录/写回故障场景，结果须
单独绑定源码与报告。它不改变本页 core10 或默认 `make web-evidence-e2e` 的原11，也不将
受控 Source/Schema 写计为真实平台操作。租户创建与保留配置的其他 Web 流程不属于本次
来源/Schema 屏障交付；不扩大为全部目录变更或 M1 已完整验收。

## Web 本地外证字段核对（独立功能与入口）

事件详情支持选择由独立外部记录提供、离线工具生成的私有清单，显式读取原字节并与
当前事件/回执字段和坐标比较。没有新网络、上传或持久存储，不从审计响应反推预期；
缺坏观察不补成功。清单未签名、字段一致不是来源/业务/relay/签名或全链证明。
格式、权限、取消/认证代次及安全 IO 见 [外证清单指南](FACT_EXPECTATION.md)。

独立公共入口 `make web-facts-e2e` 固定2项，使用真实 Snaplink 身份、当前生产 Web、
工具实际输出及原生 File，但事实/回执/租户/查询均为明确受控。它通过单独 launcher
复用构建/资源生命周期，旧 evidence/catalog 的两个 profile 和受保护断言不改；默认11、
catalog2、本入口2分别裁决，不改变本页 core10，也不解除下列发布或真实业务 Missing。

## Web 治理高级范围（独立功能与入口）

导出/Hold editor 支持原 API 全14个可选谓词：在原六条件上增加目标、因果、Trace、
聚合类型/ID、流及受治理字段/摘要。新草稿配对校验无效时不发请求、不清草稿；折叠不
丢值。历史范围不 trim/改名/丢谓词，digest 只显示存在标记而不显示值；不认证摘要、
签名或证据完整性。原权限/租户/状态机/日期/配额/当前Hold保持，详见
[高级范围指南](GOVERNANCE_SCOPE.md)。

独立公共 `make web-scope-e2e` 固定2项当前生产 Web＋真实身份＋受控导出/Hold响应。
所有审计写均被fixture接管，不是实际治理持久化/业务relay。原core10、默认11、catalog2、
facts2都不改，各入口分别核源码、报告和清理，不能因此解除下方发布/业务Missing。

## 分层 Missing / 发布条件

| 层级/场景 | API / 权限边界 | 所需证据类型 | 精确入口（不在本目标内） | 状态 |
|---|---|---|---|---|
| 协议联调夹具 | 四个客户端 token 的实际 scopes、来源/tenant 绑定与合成事件接入 | 独立受控 loopback/mock 协议回归；不等于业务 relay | `test/e2e/platform_audit_integration.py`、`test/e2e/test_platform_audit_integration.py`；配置入口见 [PLATFORM_INTEGRATION.md](PLATFORM_INTEGRATION.md) | Missing（本 A 目标未执行/不代 B 验收） |
| 真实平台只读事实核查 | 专用只读 Bearer、精确 tenant/source/operation | 已获授权的真实平台响应、no-store、来源绑定证据 | `test/e2e/platform_fact_probe.py`，按平台文档受控运行 | Missing（本轮禁止真实平台操作） |
| 真 Outbox/relay/跨产品闭环 | 业务产品自己的身份、状态与 Outbox 事务；本仓只接收审计事实 | 真实业务动作→Outbox→relay→Ledger/WORM 的独立关联证据 | 平台集成验收；不是合成事件脚本或此 make 目标 | Missing |
| 当前生产 Web + IdP 有限 profile | 既有 admin/public client/grants；新建自有 Native API，完整性必要自审计非零副作用，operation/aggregate 受控响应非业务证据 | 当前源码/生产资产绑定、真实 code/PKCE/JWT/JWKS、固定 11/11 报告及自有资源 stop/wait；不是本地 HS256 trust fixture | `AUDIT_WEB_EVIDENCE_AUTHORIZED=true PLATFORM_ENV_FILE=/path/to/private/platform.env AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-private-evidence make web-evidence-e2e`；详见[平台 Web 契约](PLATFORM_INTEGRATION.md#31-可复现的生产-web-证据入口) | Missing（新公共入口需控制器授权实跑；worker mock 单测不是实际浏览器证据） |
| Flutter Hosted Login / 真实业务闭环 | 原产品权限与会话/业务边界，不注册身份或补 grant | 独立 Hosted UI、真实业务操作与 relay 外证 | 独立登录/UI/Flutter 与业务验收；不属于上述 11 项 | Missing |
| 合并源码工程门禁 | 全仓契约/不变量/测试/build，不是此有限集合 | 稳定组合源码的完整结果与源码绑定；阶段 skip 单列 | `python3 cli.py quality`，Web 改动另 `make web-check` | Missing（控制器仍须独立完整验收；worker 自验另留原始日志） |
| Proto 字节重放 | 钉住的 protoc / Go generator | 实际 generator 字节重放，不以 descriptor/pin 检查替代 | quality 的 `proto-sync`；缺 worktree `bin` 工具导致的 skip 必须披露 | Missing，除非另有实际 replay 证据 |
| 安全发布 | 原扫描规则、威胁边界、秘密/部署配置 | `govulncheck` / `gosec` 与未关闭告警裁决 | `python3 cli.py security-scan`；[扫描整改记录](SECURITY_SCAN_REVIEW.md) | Missing；非零继续阻塞发布，不因 core 通过豁免 |
| 容量/长期稳定、容灾、正式合规与生产 WORM/KMS | 原单写者/PG共享、at-least-once、当前 Hold、COMPLIANCE | 真实环境容量/恢复/版本保全/密钥及合规证据 | 独立发布流程与 [部署 runbook](DEPLOY_RUNBOOK.md) | Missing |

完整 quality、Web、安全与控制器最终组合验收都必须分别记录真实 exit 和源码绑定。
本地 10 项通过、协议夹具通过、模型 exit 0 均不能替代这些条件；历史失败不被后来绿覆盖。

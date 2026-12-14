# Audit Governance Web

本目录是 `snaplink-audit-governance` 的 Iris UI Svelte 5 管理端。它直接调用本仓库
`/api/v1/*` 接口，并通过 Snaplink Hosted Login 使用 OIDC Authorization Code +
PKCE S256 登录。管理端覆盖跨服务高级事件检索（operation/correlation/trace/aggregate）、
完整时间窗口的结果/事件类型/来源 Facets 态势、操作回放、聚合对象版本历史、来源 Client 精确
绑定、事件 Schema 必填/允许/加密/可搜索字段策略、保留策略、完整性验证、法律保留、
合规导出和恢复审批。

法律保留和合规导出可分别设置时间范围、来源系统、事件类型、Operation、Actor、
Correlation 与结果条件；服务端使用同一查询契约完成读取自审计、保留冲突检查和证据选取。
平台会话必须先从成功加载的租户列表中选择有效租户，Web 才会挂载租户级页面并发出
scoped API 请求；没有可用租户时仍可通过治理目录创建租户，但不会降级为全租户审计查询。

治理目录还会按六项目平台部署契约检查 Aero ID、Aero IM、Aero Vault 的 Snaplink
M2M Client、租户来源与固定 Schema 版本。Aero ID/Vault 的 Source ID 由服务端按租户
派生，Web 只检查公开前缀，不接触派生密钥或 Client Secret。

目录的租户、来源、Schema、自审计与保留策略分别显示加载、成功、空态及错误；
单项失败不会吞掉其他项，读取错误可以显式重试。来源或 Schema 的刷新 / 重试会
同时启动两项独立读取，并立即撤销上次契约结论；只有当前租户、当前会话、同一
刷新代次的两项均成功（包括成功的空列表）才重新评估，否则明确显示“契约状态未知”。
保留策略仅在 API 明确返回 `404 not_found` 时显示未配置，不把失败当作默认策略。

## 目录变更结果核对

治理目录的来源创建、来源绑定修改和 Schema 注册沿用现有 `audit:policy:write` 权限。
网络错误、499、5xx、未知错误或无法绑定到本次 tenant / id / version / 配置的成功响应，
会保留只读提交快照并暂停本分区再次写入；明确的契约拒绝须 status 与 code 同时匹配。
来源 create/update 共用屏障，Schema 独立，不影响另一个分区。成功仍按原协议刷新目录与
自审计；不增加服务端幂等键、条件更新、身份授权或业务执行。

“只读核对”每次仅 GET 对应来源或 Schema 目录，核对全部行形状、租户、目标唯一性及
本次提交的全部配置字段。显示“当前配置一致 / 当前配置不同 / 当前未发现目标”；坏响应、
混租户、重复或读取错误显示“无法核对当前配置”。数组按配置值比较，不因顺序不同误判；
Schema 用精确 id+version 定位，Web 只核对可精确表示的正安全整数版本，不改变后端版本范围。
Source/Schema ID 字符规则与 Go 的控制字符、空白及路径分隔符规则一致，不给历史目录添加
写入上限或日期窗口。核对不改草稿、配置或自审计状态，不自动重试、轮询或重发写入。

当前观察**不是本次提交的执行证明**；未发现不证明未执行。只有一次有效只读观察后，
用户可明确点击“重新编辑（不重发）”解除本页屏障，该按钮本身零读零写。取消核对先失效
请求代次再尽力 abort，仍保留未知屏障；旧成功、错误、401 或 finally 不影响后续等待。
会话/凭据/权限代次、租户或页面实例变化会撤回工作流；同步通知不发起核对。状态只在本页
内存，离开、重建会话或取消均不撤销已提交的写入、不证明回滚或可安全重发。

独立的两场景公共浏览器入口（与原 11 场景分开）及授权示例见
[平台指南 §3.2](../docs/PLATFORM_INTEGRATION.md#32-治理目录未知提交的独立浏览器验收)：
`make web-catalog-e2e`。其中目录响应与写回故障均为明确受控夹具，身份 code/PKCE/JWT/JWKS
仍真实；不调用真实来源/Schema 写接口，不冒充业务 relay 或共享部署升级。

## 导出与法律保留高级范围

原六个基础条件之外，“高级范围条件”原生折叠区现在提供 Target/Causation/Trace、
Aggregate Type/ID、Stream、Payload Field/Digest 八项，完整映射已有14谓词 Query。
折叠不丢值、不发请求，新增输入沿用 disabled；默认六键草稿、原日期/排他结束日、
page_size1000、API参数/次数、权限/租户与创建/未知写/刷新/释放/下载状态机不变。

Field/Digest 须 trim 后同时非空或同时空，单边固定提示且创建零请求、不清草稿。
Digest 使用 password 输入；已保存范围完整显示高级谓词，但摘要只提示
“字段摘要已设置（不展示值）”，不显示摘要原值或认证其正确性。历史条件不再 trim、
改名或静默丢弃，单边历史条件提示“字段条件不完整”。草稿只页内存；明确创建后仍按
原治理协议持久化条件并自审计，不新增幂等、回滚、身份能力或业务执行。

格式与边界、独立固定2项公共 `make web-scope-e2e` 见
[高级范围指南](../docs/GOVERNANCE_SCOPE.md)。它使用真实身份/当前生产 Web，但治理
响应和写入均受控，不是真实导出/Hold 持久化或业务 relay；与原11/catalog2/facts2分开验收。

## 本地外证字段核对

事件详情新增“外证字段核对”：独立外部记录可经离线工具生成私有预期清单，选择后仅在
显式点击“核对当前字段”时读取原字节。严格 UTF-8/平面 JSON、重复键/白名单与正安全
整数校验，比较当前事件及回执身份、stream/sequence/hash、入账状态/标记和所选可选字段。
字段结果只为 match/mismatch/unavailable；缺坏观察不补成功，不显示文件名或清单内容。
选择/读取/比较不新增 API、上传、存储或下载，清单不选择租户/事件、不授权新读。

取消、换文件/观察/目标/认证代次、关闭或卸载先撤回旧结果；认证同步通知也撤回详情页
旧事件/回执，防同 tick 对象替换及原位 A→B→A。通知本身不读 API；原初始并行读取、
独立错误重试、方法参数和次数保持。取消不能强停 Blob.arrayBuffer，不表示回滚。

**只比较所选预期与当前事件/回执的观察字段；清单未签名，不证明外部业务操作、relay、签名或全链完整性。**
不声称本地组件验证了 HTTP no-store、ledgered_at 日期真实性或当前 Hold/下载权限。
格式、安全文件 IO、实际操作及独立固定2项 `make web-facts-e2e` 见
[外证清单指南](../docs/FACT_EXPECTATION.md)。此公共入口与默认11/catalog2分别验收，
真实身份配受控事实，不是实际 Aero 业务 relay 或共享部署升级。

## 管理操作自审计

菜单及静态直接路由 `#admin-actions` 提供独立的只读自审计页面；治理目录保留原有
最近记录预览，并链接到此页，二者都不是全量历史入口。权限沿用
`can(session, 'audit:policy:read')`，平台会话沿用 `can` 的平台语义，但必须先由 Shell
确认可用租户；未确认有效租户时不请求自审计，也不退化为跨租户读取。

页面复用 `AdminAction`、`listAdminActions` 和 `RequestScope`，每次显式为当前租户请求
最近最多 100 条（`limit=100`），保持服务端返回顺序；混入其他租户或缺少租户标识的响应
整体拒绝。明确显示已载入数和筛选命中数，忽略响应 `count`，不提供分页、全局总数或
完整性证明；不足 100 条也不表示全历史完整。
动作、操作者和目标类型 / ID 采用不区分大小写的文本包含匹配，多个条件同时满足，
只筛选已载入的这批记录，不追加请求或搜索更早记录。

筛选仅保存在该页面实例的内存中，不进入 URL、浏览器持久存储或日志。加载、读取失败
及只读重试、空列表与零命中分别呈现；所有返回字段按文本渲染，不将目标或详情当作
HTML / 链接。主体、访问 / ID 令牌、权限或租户变化会清空数据与筛选、取消旧读取，
即使传输忽略 `AbortSignal`，旧成功和旧失败也不能覆盖新页面。刷新与重试仅重新读取，
不会执行管理动作。

## 快速跳转与事件详情

全局快速跳转须先明确选择事件、操作或导出类型，再输入 ID；不猜测类型，
也不使用当前列表作为详情入口的前置条件。支持以下直接链接：

- 事件：`#events/event/<event_id>`
- 操作：`#operations/op/<operation_id>`（沿用操作时间线）
- 导出：`#evidence/exports/<export-id>`（沿用导出工作台）

构建、解析及一次性登录回跳共用 `src/pages/navigation.ts` 的白名单。事件 / 操作 ID
最多 256 个 UTF-16 单元，聚合类型最多 64；导出 / 恢复 ID 沿用服务端形态
`export-` / `restore-` 加 16–64 位小写十六进制。拒绝非法编码、重复编码、控制 / 格式
字符、路径分隔符、URL / query 注入及超长值。链接不携带或修改租户；仍须当前有效
租户与相应权限，API 始终是最终授权方。

事件详情独立读取认证事件和回执，分别处理加载、错误及重试；回执失败不隐藏已成功
读取的事件。`schema_id`、`schema_version`、`retention_class`、`data_classification`
只展示事件返回的历史值，不从列表快照或最新 Schema 推断，不增加策略读取权限。
切换租户、事件、会话或令牌后丢弃旧响应，即使传输忽略 `AbortSignal`；不会自动重发写入。

操作调查的摘要、事件时间线与状态回放并发读取，各自立即提交成功、错误和可访问的加载
状态；某一区块未结束不阻止其他区块展示、单独重试或已加载时间线的续页。每个等待中的
分区及下一页都有“取消等待”操作：它只停止本页等待、尽力中止传输并失效该分区代次，
立即解除该分区忙碌并明确允许单独重试；已成功分区、已加载时间线、服务端页内顺序和原
`next_cursor` 保持不变。取消不撤销自审计或业务操作，回放仍只是本地折叠观察，没有业务
副作用。分区重试只重读该区块；续页失败或取消保留已显示事件，显式重试沿用同一 cursor，
不重新读取摘要或回放。查询 / 深链目标、页面实例、会话或租户变更后，旧成功、旧失败及
旧 `finally` 均被丢弃（包括无 tick 的 A→B→A），即使传输忽略 `AbortSignal`。

聚合对象历史复用同一请求上下文：首屏等待和下一页等待均可显式取消。首屏取消是非错误
状态，立即解除忙碌并允许显式重试；续页取消保留已显示事件的原服务端顺序、实时 `count`
和原 `next_cursor`，重试沿用同一 cursor 且不重读首屏。每次读取都通过
`useAuditApi({ signal })` 绑定新的 `AbortSignal`，并保持原
`getAggregateTimeline(type, id, { pageSize: 200, cursor, tenantId })` 参数（首屏
`cursor` 为空串）。编辑类型 / ID、props、路由新深链、租户 / 会话 A→B→A、原位权限或
凭据变化及卸载都会先失效请求代次再尽力中止旧传输；认证通知本身只撤回、清空，不自动
发起读取，只有原 onMount 合法深链或用户显式查询才读取。旧成功、旧失败和旧 `finally`
不能替换新读取的结果、错误或忙碌状态，已取消的迟到 401 也不会注销当前身份。取消只
停止本页等待，不证明服务端自审计停止或回滚；凭据和载荷仅留在页面内存。

读请求通过 `useAuditApi({ signal })` 的可选上下文绑定独立 `AbortSignal`；`ApiClient`
支持默认请求 signal，显式方法 / `RequestInit.signal` 优先，显式 `undefined` 回落到默认
值，`RequestInit.signal = null` 按标准语义关闭默认值，不传上下文时保持原 fetch 形状。
已绑定上下文的 401 副作用围栏按实际生效的请求 signal 判断：已取消等待的请求仍以原
`ApiError` 拒绝，但不会注销后续等待使用的登录；未绑定上下文仍保留原 401 通知契约。
原认证代次围栏继续生效。查询草稿与回放载荷仅留在页面内存，不新增 URL、日志或浏览器
持久存储写入。

三个区块是不同请求的独立实时观察，不拼成一致快照或完整性证明；迟到 / 新提交可能令
摘要和后续页的总数不同。时间线保留服务端页内顺序并依次追加，`count` 是该次请求的总
匹配数。回放仅本地折叠，最后序号不是最大序号、水位或业务执行回执；审批不代表执行。

## 本地运行

在仓库根目录执行：

```sh
corepack pnpm install --dir web
make web-dev
```

默认地址：

- Web：`http://localhost:5178`
- Audit API：`/audit-api` 代理到 `http://localhost:8089`
- Snaplink API：`/snaplink-api` 代理到 `http://localhost:18082`
- Snaplink Hosted Login：`http://localhost:4444/login/`

验证栈将 Audit API 暴露在宿主机 `19089` 时，使用：

```sh
AUDIT_API_PROXY=http://localhost:19089 make web-dev
```

复制 `.env.example` 可覆盖浏览器配置。生产部署还可以在主脚本之前通过
`public/config.js` 注入 `window.__AUDIT_GOVERNANCE_CONFIG__`；容器部署时可直接挂载
新的 `/usr/share/nginx/html/config.js`，无需重新构建前端。

## Snaplink 客户端契约

在 Snaplink 注册 public browser client：

- `client_id`: `audit-governance-web`
- `token_endpoint_auth_method`: `none`
- `redirect_uri`: `http://localhost:5178/auth/callback`，生产环境改为精确 HTTPS 地址
- `post_logout_redirect_uri`: `http://localhost:5178/`
- PKCE：仅 `S256`
- scopes：`openid profile` 加 Audit API 所需的 `audit:*` 最小权限集合
- resource / access-token audience：`audit-governance`

前端通过 discovery 的 `jwks_uri` 校验 ID token 和 access token 的签名、issuer、
audience 与有效期，并校验 state 和 nonce。令牌仅保存在 Svelte 应用内存中；
sessionStorage 只保存一次性的 state、nonce、PKCE verifier 和经白名单校验的返回路由；不保存完整 URL、查询载荷或令牌，登录后消费删除。Audit API 仍是最终授权方。

## 治理任务工作台

证据区拆为导出任务、恢复审批、法律保留、完整性四个独立授权子页。
导出入口要求 `audit:export:create`，恢复读取要求 `audit:operation:read`，
保留管理要求 `audit:legal_hold:manage`，完整性要求 `audit:integrity:verify`；
恢复创建/决策暂沿用保留管理权限，服务端始终再次鉴权并禁止同主体自批。

完整性验证使用原生表单提交，Enter、“开始验证”按钮及空闲时的原生
`form.requestSubmit()` 共用一次请求；空 Stream ID 仍验证整个租户，非空值按 trim 后
提交。验证期间表单标记 `aria-busy` 并去重提交，同时显示原生 `type=button` 的
“取消等待”按钮；点击只停止本页等待、撤销当前请求并失效请求代次，立即清除忙碌、
错误和旧结果，不自动提交或重试。该操作不撤销服务端已开始的验证或必要的自审计事实，
不是取消后台任务。即使传输忽略 `AbortSignal`，取消后重新提交时旧成功、旧失败及其
`finally` 在新请求等待中或完成后到达，也不能覆盖新结果、错误或忙碌状态。编辑
Stream ID、租户 A→B→A、会话变化或卸载同样撤销旧请求并隔离旧代次。固定中文 live
region 区分“验证通过”“发现完整性问题”和“请求失败”，不回放原始诊断。
`valid=false` 是已完成的完整性检查结果，不是网络错误；不自动验证或自动重试。

提交时固定当前租户和 trim 后的 Stream ID；等待返回后先确认请求代次仍有效，再按
OpenAPI/Go 契约核对运行时结果：输入须为非 null、非数组对象，required `valid` 为
boolean、`tenant_id` 与请求精确一致、两项计数为非负安全整数、`checked_at` 为合法
date-time，可选 `errors` 必须为字符串数组。指定流要求返回 `stream_id` 精确一致，
整租户只接受省略或空 `stream_id`。错租户、错流或畸形结果统一显示固定
“完整性结果无法核对”，不显示成功、计数或原始诊断。合法 `valid=false` 仍是检查
结果；重复诊断逐条原样、经文本转义呈现，不去重、不加长度上限。结果同时显示核对
范围（整租户或 Stream ID）与 `checked_at` 的 `<time>`，计数只是本次核对范围，不单独
构成完整性证明。

`GET /api/v1/exports`、`GET /api/v1/restores` 支持实时游标分页、状态、申请人、
Operation 和创建时间筛选；`view=mine` 查看本人任务，恢复的 `view=actionable`
还要求决策权限，并只返回其他已知主体创建的待审批单。`count` 是本次请求筛选的
总匹配数量，不是剩余页数量。列表是运行状态，不是不可变证据快照。
导出列表不包含证据范围、对象路径、摘要、事件数量及原始失败诊断；可显示固定失败类别与原任务关联，详情与下载继续通过
Legal Hold 门禁，阻断响应兼容 `code=forbidden` 并增加 `reason=legal_hold`。

浏览器提供原生保存选择器且 Audit API 同源时，已完成任务可用“流式保存 JSONL”。
选择文件后才发起认证下载，页面逐块写入浏览器的临时文件，收到的字节数达到服务器声明的
`Content-Length` 且响应完整结束后才提交保存。同一入口沿用当前租户、下载权限、法律保留和
自审计。主动取消、切换会话或下载中断会撤回未提交的写入。原“下载 JSONL”入口继续提供
浏览器附件下载。

当前有效会话、租户绑定的已完成导出任务还会显示独立的“导出文件本地摘要核对”小组件。
用户通过原生文件选择器明确选择本地文件后，页面仅在本机内存中对该文件的原始字节计算
SHA-256，并与当前观察到的任务摘要核对；本地上限固定为 32 MiB，恰好 32 MiB 可核对，
空文件是合法字节输入。缺失或无效的任务摘要、超过上限的文件在读取前即拒绝；文件声明的
大小与实读字节数不一致、WebCrypto 不可用、读取或摘要计算失败均显示固定“无法核对”
说明，不使用弱回退或第三方哈希实现。预期摘要必须是 64 位 SHA-256 十六进制值，大小写
按同一摘要字节比较，不 trim；文件字节本身不 trim、不重写换行/BOM、不按 JSONL 解析。

该操作不请求网络或业务 API、不上传文件、不修改任务、不绕过 Hold，也不改变服务端下载/
导出阈值或下载按钮、自审计与 403 处理。固定状态为“尚未核对/本地核对中/摘要一致/
摘要不一致/无法核对/已取消本地等待”；取消只放弃本地等待，不能强停浏览器底层 I/O 或已
开始的摘要计算。切换任务、摘要、租户、会话、scope、重新选择文件或卸载都会使旧读取和旧
摘要代次失效，晚到成功、失败及 `finally` 不得覆盖或清除新状态。文件名、内容和摘要结果
不写入 URL、浏览器存储或日志，也不把会话令牌放入 DOM 属性。该本地比较仅说明所选字节
与当前观察任务摘要一致或不一致，不是内容来源、签名、全链、所有业务事实完整性或当前
Hold/下载授权证明，也不替代服务端下载时的认证与授权校验。

任务支持 `#evidence/exports/<id>` 和 `#evidence/restores/<id>` 深链接。
令牌不持久化，因此刷新需要重新登录；链接仍按当前有效租户解析，平台用户应重新
选择任务所属租户，链接自身不能取得租户权限。切换身份、令牌或租户会取消请求、
清理弹窗/预演/轮询，并通过请求代次丢弃晚到结果。进度未知只显示不定进度。

本人任务的列表/详情提供确认取消和关联新任务重试；平台权限不能代其他申请人操作。
取消只撤销控制面运行权，不保证远端写入停止或回滚，也不删除 WORM。重试保留原
终态、清旧 cursor、重新选择当前证据并检查 Hold/配额；同一原任务重复请求返回
同一后继，需要再试时指定失败后继。Hold 阻断详情时列表仍只提供安全摘要/本人控制，
不能借操作读取证据。超时/未知提交先只读刷新核对，不自动重发；切换令牌/权限/
租户/任务会清理确认并丢弃晚响应，操作结果须匹配当前 tenant/申请人/任务关联。

恢复批准/拒绝遇到网络错误、499、5xx、409 或错配成功响应时，会关闭确认框并禁用
两种决策，提示“决策可能已提交”。待核对状态仅绑定内存中的当前会话、租户、原申请和
请求代次；“刷新核对”（包括此时的查询按钮）只 GET 原申请，不使用编辑中的查询 ID，
不重发决策 POST。读取失败、tenant/id 错配或晚响应不能解锁。有效 pending 观察后仍须
重新打开确认框；已观察终态及其决策人/时间不得回退，不再提供决策。切换会话或租户清空
本地上下文，切换申请保留该会话内未核对状态；重新进入时须成功读取，不能借旧状态写入。
审批只是治理决定，界面展示决策人/时间不表示业务执行。

`started_at` 是 CAS 领取时的真实开始时间，旧任务可能缺失；新任务有私有 2 分钟
租约/30 秒心跳与过期 fencing（不在浏览器暴露 owner）。这不是进度、检查点或强杀
证明。导出执行器自动接管检查点，工作台管理任务和证据下载。详见 ADR-0019、ADR-0020 和 ADR-0048。

## 检查与构建

```sh
make web-check
make web-build
docker build -f web/Dockerfile -t snaplink-audit-governance-web:local web
```

容器默认监听 `8080`，并将同源路径代理到：

- `AUDIT_API_UPSTREAM=http://audit-api:8089`
- `SNAPLINK_API_UPSTREAM=http://snaplink:8082`

可通过同名环境变量覆盖。应用使用固定版本的 `@iris-ui-kit/svelte`、Svelte 5 及其基础包，
页面源码保持在本仓库内，构建不依赖 `/home` 下的绝对路径。

## 完整联调栈

下面的命令会先运行真实令牌 full-stack，引导 PostgreSQL、Kafka、WORM 归档和
Snaplink IdP，再启动本 Web 与 Snaplink Console Hosted Login：

```sh
make web-stack-up
```

完成后访问：

- Audit Governance Web：`http://localhost:15178`
- Snaplink Hosted Login：`http://localhost:4444/login/`
- 本机申请账号：`audit-operator` / `audit-demo-password`
- 本机审批账号：`audit-approver` / `audit-demo-password`

恢复申请强制职责分离：申请人不能批准或拒绝自己的申请。申请后退出 Snaplink，再使用
审批账号登录并按 restore run id 查询，即可完成第二主体决策。Web 在创建审批单前还会
强制完成恢复预演，并将预演绑定到当前租户、Operation ID 与原因；修改任一参数都必须
重新预演，提交前还需二次确认。服务端创建时会重新回放操作，前端预演不替代服务端校验。

该命令还会执行真实的 Authorization Code + PKCE S256 流程，校验 JWT audience、
issuer、tenant、ID token nonce 和 `audit:*` 授权 scopes，并携带该 token 调用事件查询、
Facets 聚合、聚合历史与来源 Client 绑定接口。验证链还会使用浏览器主体写入恢复测试事件，
完成预演、创建审批单、同主体 403 拒绝和第二个 Snaplink 用户批准。角色分配
仍保留给 Snaplink 控制台展示，Audit API 的最终授权以 access token scopes 为准。已有完整栈时
可用 `AUDIT_WEB_REUSE_STACK=true make web-stack-up` 跳过基础设施重建；单独重跑认证
链使用 `make web-auth-e2e`。停止本机验证栈使用 `make web-stack-down`。

## 浏览器回归

已有本机隔离服务（上述栈或本机真实 JWT API + Snaplink IdP）且 Web 地址与
public client 注册的 redirect_uri 一致时执行：

```sh
corepack pnpm --dir web browser:test
```

默认 Web/API/IdP 端口为 15178/19089/18082，默认使用系统 Chrome；可设置
`AUDIT_BROWSER_CHANNEL=chromium` 并安装相应 Playwright 浏览器。测试只接受 loopback
服务。它覆盖最小权限入口、真实 API 导出/下载、后加 Hold 阻断、刷新后的任务链接、
双主体审批，以及忽略 AbortSignal 时 A→B→A 的陈旧响应隔离；不录制令牌/载荷 trace、
视频或截图。为了自动化，授权步骤通过真实 Snaplink password provider 完成，
浏览器仍执行真实 PKCE、签名/nonce 校验和 API 授权；**不覆盖兄弟仓库 Flutter
Hosted Login 的布局/交互，也不替代 PostgreSQL/Kafka/ClickHouse/WORM 完整栈验收**。

新增定向回归（不需要 IdP；隐私回归只启动自有临时 loopback HTTP 夹具）：

```sh
corepack pnpm --dir web exec vitest run src/features/restores/RestoresPanel.test.ts test/browser/identity.privacy.test.ts
```

`IntegrityPanel` 的 happy-dom 组件回归只验证原生表单/DOM 事件、取消等待与请求代次
隔离，不冒充真实浏览器键盘导航、焦点顺序或屏幕阅读器播报；这些仍需浏览器回归或
人工验收。

隐私回归使用真实 Playwright 请求上下文与随机合成哨兵，先在内存中确定性复现原断连/
超时异常泄漏，再检查真实失败 runner 的退出码、最终错误、stdout/stderr、JSON 报告及
全部自动 API 步骤的报告序列化（默认 JSON 报告不会包含这些自动步骤）。来源读取/绑定、
摄入、登录夹具在钉住的 Playwright 1.60 scoped API 调用内替换异常，避免原错误先被步骤
报告捕获；保留安全的失败步骤，所需钩子缺失则在 I/O 前失败关闭。请求、JSON、HTTP 和
异步路由失败只抛固定安全错误，不附原 cause、Call log、请求头或正文；失败仍然失败，
不转为成功或跳过。登录、PKCE 和
来源 Client 绑定协议不变。这只是测试夹具边界，不修改生产认证/API，也不声称保护其他
未包裹的测试调用。关闭 trace 本身不是脱敏修复。

`test/browser/restore-reconcile.e2e.ts` 保留批准与拒绝的真实双主体旅程：真实 API 只转发
一次决策 POST（不重试/重定向），丢弃浏览器响应后，仅通过 GET 核对同一耐久终态、
决策人和时间，并断言没有第二次提交或业务执行。仅当控制器明确授权本 run 已运行的
隔离 loopback 栈时才可运行（仍须提供与注册回调一致的 Web/API/IdP 地址）：

```sh
AUDIT_RESTORE_FIXTURE_AUTHORIZED=true corepack pnpm --dir web exec playwright test test/browser/restore-reconcile.e2e.ts
```

无授权或缺服务应记为“未执行”；不启动平台/Docker，不以测试发现或组件测试代替真实
旅程执行。该测试不录 trace、截图、视频或自动失败 DOM 快照；凭据、原因及预演载荷不进
日志或持久存储。上述命令在受控执行窗口均应通过控制器指定的串行包装器运行。

## 生产资产 evidence profile

`test/browser/evidence/` 把原有 11 个私有浏览器验收 case 迁移为四个可复现的独立
profile，不新增功能覆盖：`integrity.evidence.ts` 6 项、`localDigest.evidence.ts` 1 项、
`operation.evidence.ts` 2 项、`aggregate.evidence.ts` 2 项。这些文件故意不匹配旧
`*.e2e.ts` 默认发现规则，不修改或排除旧测试；旧浏览器、组件与隐私断言保持不变。

独立配置 `playwright.config.ts` 固定 `workers=1`、`retries=0`、单测 60 秒、期望 15 秒、
浏览器总时限 240 秒；`trace`、`video`、`screenshot` 硬关闭。`PLAYWRIGHT_NO_COPY_PROMPT=1`
只表示禁止复制 page snapshot，不声称自动关闭所有错误上下文或替代脱敏。测试只通过
`route.fulfill` 提供当前生产构建资产，不依赖旧的 `:5178` Vite listener 或代理；
Native API 转发只允许只读 `GET /api/v1/*` 与精确 `POST /api/v1/integrity/verify`，其他
方法在 forward 前拒绝；Auth discovery/JWKS 与 token 走独立白名单。受控
operation/aggregate/job 响应只是测试夹具，不是真实业务事实；完整性验证允许必要的
读取与自审计副作用，不是“零副作用”。

`serveProductionBuild(page, scopes)` 通过既有公开 runtime-config hook 写入该类场景的
实际最小 scopes：共同 `openid profile audit:policy:read
audit:platform:cross_tenant`，integrity 仅加 `audit:integrity:verify`，digest 仅加
`audit:export:create`，operation/aggregate 仅加 `audit:operation:read`。登录适配器从
页面实际 OAuth 参数原样转发 `scope`、`redirect_uri`、`resource`、`state`、`nonce` 和
PKCE challenge，不覆盖或补 grant；仍由真实 Snaplink password provider、服务端授权、
code/PKCE/JWT/JWKS 校验完成身份流程，hosted load 后导航同一原 callback。

资产服务逐路径拒绝越界、叶/路径 symlink、非普通文件和多链接文件，并按
`web-production-manifest.json` 绑定 SHA-256 与实际读取字节数。敏感 I/O 继续使用已钉的
`fixtureCall` scoped hook 提前脱敏；缺 hook 在发请求前失败，错误不携带密码、token 或
callback 查询。`fixturePolicy.privacy.test.ts` 由现有 Vitest 默认规则发现，独立覆盖资产
path/link/hash/size、API 方法预拒绝、scope 原样转发、缺失/错误配置、pinned hook 和
固定 reporter 失败隐私。自有 reporter 只以 `0600` + `O_EXCL` 写
`browser-result.json`：固定 `total=11` 及 `passed/failed/skipped` 统计和
`passed/failed/timedout/interrupted` 状态，不序列化错误、标题、URL、token 或任意上下文，
也不接受父层 line/HTML/trace reporter 覆盖。

公开入口和授权/输出目录/密码注入由 `make web-evidence-e2e`（控制器侧模块）负责；
直接运行本 profile 时，环境只使用授权入口设置的最小白名单，例如
`AUDIT_CURRENT_WEB_DIST`、`AUDIT_EVIDENCE_OUTPUT_DIR`、
`AUDIT_EVIDENCE_RESULT_FILE`、`AUDIT_WEB_URL`、`AUDIT_NATIVE_API_URL`、
`SNAPLINK_IDP_URL`、`SNAPLINK_HOSTED_LOGIN_URL` 与单次 `AUDIT_WEB_PASSWORD`。不读取私有
run 路径或私有 env，不把密码/token 放入 argv、日志或报告，不启动/清理未知服务。

无需浏览器的定向检查：

```sh
corepack pnpm --dir web exec vitest run test/browser/evidence/fixturePolicy.privacy.test.ts
corepack pnpm --dir web typecheck
corepack pnpm --dir web exec playwright test --config=test/browser/evidence/playwright.config.ts --list
```

`--list` 只在合成非敏感配置下验证精确 11 项发现，不启动浏览器。实际四 profile 旅程
必须通过已授权的公开入口和既有本机 IdP/Chrome/构建依赖执行；上面的定向命令或
组件测试不能替代真实浏览器、真实授权或完整平台验收。

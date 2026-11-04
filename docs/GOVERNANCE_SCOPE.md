# 导出与法律保留的高级范围

导出和法律保留共用同一范围编辑器，现在可编辑现有 Query 契约的全部14个可选谓词，无需手写 API JSON。所有条件按原服务端语义组合；这是审计/治理范围，不是身份授权或业务操作计划。

## 使用

1. 在“证据与治理”中选择导出任务或法律保留，确认当前租户和权限。
2. 保留原时间选择及六个基础条件：来源系统、事件类型、Operation ID、Actor ID、Correlation ID、结果。
3. 打开原生“高级范围条件”：

   | 控件 | 原 Query 字段 |
   |---|---|
   | Target ID | `target_id` |
   | Causation ID | `causation_id` |
   | Trace ID | `trace_id` |
   | Aggregate Type | `aggregate_type` |
   | Aggregate ID | `aggregate_id` |
   | Stream ID | `stream_id` |
   | Payload Field | `payload_field` |
   | Payload Digest | `payload_digest` |

4. 填写所需条件，再明确创建。折叠/重开不丢值、不提交、不发请求。处理中所有新输入沿用原 disabled 状态；没有隐式保存或后台查询。
5. 创建后查看导出详情或 Hold 列表的范围摘要。全部已知高级谓词可见；相同条件不等于相同固定成员集、成功执行或幂等重发。

输入沿用原 builder 的 trim；原日期 picker、日历结束日转排他上界、精确时间和 `page_size=1000` 不变。不添加字符、长度、年代、时间窗口或 digest 格式限制。Aggregate Type/ID 等保持原独立谓词语义，不额外要求配对。

## 受治理字段条件

`Payload Field` 和 `Payload Digest` 必须同时非空或同时清空。trim 后只填一项时显示固定提示：

> Payload Field 与 Payload Digest 必须同时填写

点击创建不会发送该无效请求，也不清草稿；补齐后才由原路径提交。页面不自动补全、计算或认证摘要，不取得密钥；提供者应按既有授权接入/查询流程取得摘要。不要将原始业务值、访问令牌、密码或密钥填入此处。

Digest 输入使用 password 类型；范围摘要只显示 **“字段摘要已设置（不展示值）”**，不显示原值，不提供显示/复制/下载功能。该标记只表示条件存在，**不是摘要正确、字段可搜索、签名或完整性已验证**。敏感字段匹配、精确 Schema、认证原值、租户/字段绑定以及拒绝仍由服务端既有协议决定。

草稿只在当前组件内存，不进入 URL、浏览器持久存储或日志。用户明确创建后，条件仍按原 API 保存到导出任务/Hold 控制元数据并写必要治理自审计；不能将本功能称为零副作用。

## 历史范围与摘要

基础六条件、原日期及“全部时间”文案保持兼容；历史的目标、因果、Trace、聚合类型/ID、流和字段名不再静默省略。读取历史 Query 不是编辑草稿：**不对已保存的谓词再次 trim、改名或归一化**。即使历史字段名或 digest 仅含空白，只要服务端原值非空，摘要也保留其条件存在性；digest 仍不显示值。

历史 field-only/digest-only 显示“字段条件不完整”，不伪装无约束或自动补全。摘要只按已有已知字段文本呈现，不反射任意未知属性。它不是证据快照、全历史/全链完整性、当前 Hold/下载权限或业务执行证明；日期概览粒度仍沿用原实现。

## 不变的治理边界

- 沿用 `audit:export:create`、`audit:legal_hold:manage` 及原平台显式租户选择；没有新 scope、客户端、grant 或身份能力。
- 原 API/请求体、调用参数、创建/刷新/未知写、Hold owner/释放、导出队列/lease/fencing/取消/重试、终态、当前 Hold 下载检查保持。
- 失败/超时可能结果未知；相同条件不能证明未执行或可安全重发。该编辑器不新增服务端幂等、补偿或回滚能力。
- Ledger/WORM 是事实源；敏感匹配仍认证原值，不信 sidecar。没有自动切投影/fallback、放宽限额、生命周期或缩短 COMPLIANCE。
- 审批不等于执行，replay 无业务副作用；没有真实业务 relay、恢复执行或共享部署更新。

## 独立公共浏览器入口

满足[平台生产 Web 前置](PLATFORM_INTEGRATION.md#31-可复现的生产-web-证据入口)，仅用既有本机 IdP/admin/public client/grants，另建仓外全新私有输出：

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true \
PLATFORM_ENV_FILE=/path/to/private/platform.env \
AUDIT_NATIVE_API_PORT=28192 \
AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-scope-evidence \
make web-scope-e2e
```

调用单独的 `test/e2e/platform_web_scope_evidence.py`，固定 tag `scope`、2个顶层测试与仓内 `governanceScope.playwright.config.ts`。它不是旧 launcher 的第三个 profile，不 alias evidence/catalog/facts 或 monkeypatch 注册表，不开放 count/config/reporter/任意 API URL。默认 Native 端口28192，旧入口默认不变，仍拒绝占口，不复用或停止未知 listener。

未精确授权时 exit2/Missing，私有文件/HTTP/子进程前停止。复用原单密码白名单、显式私有文件权威不回退、最小子环境、1500秒绝对总预算及20秒清理预留、当前源码/生产资产绑定、自有 API/PID listener 验证、只 stop/wait 自有资源和隐私报告规则；不下载依赖、补 grant 或换身份。不接收 metadata 文件，不继承 facts 清单路径。

两个旅程分别申请最小既有 scopes：

1. 导出：`openid profile audit:export:create audit:policy:read audit:platform:cross_tenant`。实际编辑14项、单边 pair 零 POST、折叠保值、一次 trim 后创建、完成任务及详情的完整遮蔽摘要；不下载。
2. Hold：`openid profile audit:legal_hold:manage audit:policy:read audit:platform:cross_tenant`。单边 pair 零 POST、保值、一次绑定全部条件/创建者的创建及回读、成功后按原协议清草稿；不释放。

两者使用当前生产资产、真实 Snaplink code/PKCE/JWT/JWKS，但**全部审计 API 响应、导出和 Hold 写入均明确受控 fulfill**，不 forward 自有 Native 或共享平台，不证明真实治理写已持久化，更不证明 Aero 业务操作/relay。fixture tenant 固定 platform-local，不按 token 偷换预期。缺授权不补 grant，前置或场景失败不能当成功。

成功同时要求固定2/2、零 skip、child0、源码/资产复核及清理成功；非零 child 不能被残留 passed JSON 掩盖。保持 workers1/retries0/test60s/expect15s/global240s，禁 trace/video/screenshot、pinned hook/固定 reporter。默认11/catalog2/facts2/本入口2分别用新目录和显式28189/28190/28191/28192验收，结果分别报告；不代完整 quality/Web/安全发布、Flutter Hosted Login、真实业务、容量/容灾或正式合规。

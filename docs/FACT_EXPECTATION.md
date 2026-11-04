# 本地外证预期清单

事件详情的“外证字段核对”允许操作者选择一份**独立外部记录提供的预期清单**，与页面已加载的事件及回执比较。清单未签名；安全私有文件、字段一致或工具成功都不认证提供者，也不证明外部业务操作、Outbox、relay、签名、全链完整性或当前下载/Hold 权限。不要从另一份审计响应反推预期，再将两份同源数据称为独立外证。

## 实际操作

1. 从独立外部操作记录取得公开审计身份、派生关联标识，写入自己现有私有目录中的 UTF-8 JSON 文件，权限 0600。不要放原始请求 ID、对象路径/内容、业务载荷、凭据或 token。
2. 离线生成新的清单；参数只有绝对路径，不接受 metadata 值、Bearer、stdin 或环境配置：

   ```sh
   /usr/bin/python3 -B test/e2e/platform_fact_expectation.py \
     --input /path/to/private/external-record.json \
     --output /path/to/private/new-expectation.json
   ```

3. 在当前有 `audit:event:read` 权限的会话中，明确选择原租户、打开已有事件详情，等事件与回执分别加载；清单不选择租户/事件、不改变路由、不授权新读。
4. 选择文件，再显式点击“核对当前字段”。选文件不读取；读取、解析与比较均在本地，不上传、不增加 API 请求、不保存到浏览器存储，不显示文件名、清单值或任意异常。
5. 按固定字段检查项查看 `match / mismatch / unavailable`。缺坏观察不能成为整体一致。取消、新文件、观察/目标或认证代次变化均撤回旧核对；Blob.arrayBuffer 不能强停，取消不是服务端停止或回滚。

页面明确显示：**只比较所选预期与当前事件/回执的观察字段；清单未签名，不证明外部业务操作、relay、签名或全链完整性。**

## 格式 v1

以下仅为仓内**合成示例**，不是实际 Aero 操作证据：

```json
{
  "format": "snaplink.audit.fact-expectation.v1",
  "tenant_id": "platform-local",
  "event_id": "fixture-external-fact-1",
  "source_system": "fixture-external.source",
  "event_type": "fixture.external.security",
  "schema_id": "fixture.external.security",
  "schema_version": 1,
  "operation_id": "fixture-operation-1",
  "correlation_id": "fixture-correlation-1",
  "fact_kind": "file.created"
}
```

- 平面 UTF-8 JSON 对象，总原始字节 ≤65536，最多一个起始 UTF-8 BOM。仅 JSON 标准文档空白；拒非法 UTF-8、未配对 surrogate、尾随文本、解码后重复键、未知键、对象/数组值、null、bool。
- 浏览器必需精确 `format`；离线输入只可省略此键，工具补固定 tag。其余必需键为 `tenant_id,event_id,source_system,event_type,schema_id,schema_version`；可选 `operation_id,correlation_id,fact_kind`，如出现不能空。
- `schema_version` 必须是 `[1-9][0-9]*` JSON 数字 token，≤9007199254740991；拒绝小数、指数、字符串数字和强制转换。这是本地清单格式，不改变后端版本范围。
- 字符串单值 ≤4096 UTF-8 字节，非空、无 Unicode Cc，边界无 Unicode White_Space，不 trim/归一化。`tenant_id,event_id,source_system,schema_id,operation_id,correlation_id` 还拒内部 White_Space、`/`、反斜杠；tenant 另拒冒号。FEFF 不冒充 Go White_Space。不额外应用后端归档写入 cap、日期或年代窗口。
- 工具输出排序 UTF-8 JSON 加换行，仍 ≤65536 字节；除补 tag 外保持所有已验证字段值，不填充身份或替换租户。

比较包括全部必需身份及**清单提供的**可选字段；`fact_kind` 对照当前 `event.payload.fact_kind`，不复制其他 payload。事件/回执须与当前 tenant/event 精确绑定，stream/hash 非空、sequence 为正安全整数且两边一致；回执状态限 `ledgered/indexed/archived`。`ledgered_at` 仅核非空字符串标记，不核日期真实性、HTTP no-store、正文签名或哈希链。观察错绑、缺失或坏类型分别失败，不用零值补成功。

## 离线文件边界

Linux、有效非零 O_NOFOLLOW/O_NONBLOCK/O_DIRECTORY 是前置条件；不支持时在 open 前拒绝。逐组件拒祖先/叶符号链接及特殊文件，输入须当前 UID、普通、单链接、group/other 权限零；实际读取有界并复核 descriptor、叶及父目录身份。输入原位只读，不联网、不读凭据/父环境、不对未验证输入计算摘要。

输出父目录必须**已存在、当前 UID、私有且无符号链接**。仅 O_EXCL 新建 0600 文件，不 mkdir、不覆盖、不删旧文件。完整写入、文件与目录 fsync、close、叶/父路径复核失败均非成功。结果可能未知，工具不猜回滚、不重试关闭、不删除未知产物；先人工核对，勿覆盖后重跑。stdout 只有固定 status/reason/format，不含路径、内容、身份或异常。`Passed/written` 只表示此次有界本地生成成功，不是事实来源认证。

## 独立公共浏览器入口

满足[平台 Web 前置](PLATFORM_INTEGRATION.md#31-可复现的生产-web-证据入口)后：

```sh
AUDIT_WEB_EVIDENCE_AUTHORIZED=true \
PLATFORM_ENV_FILE=/path/to/private/platform.env \
AUDIT_NATIVE_API_PORT=28191 \
AUDIT_WEB_EVIDENCE_OUTPUT_DIR=/path/to/new-facts-evidence \
make web-facts-e2e
```

这是单独的固定两场景入口 `test/e2e/platform_web_fact_evidence.py`，不是旧 launcher 的第三个 `--profile`；旧 evidence11/catalog2 注册表与参数接受范围保持原样。共享构建/资源生命周期通过显式 Runner hooks 复用，不 monkeypatch 或将 facts 冒称 catalog。新入口默认 Native 端口 28191；端口占用仍拒绝，不复用/停止未知 listener。

只白名单读取既有 `SNAPLINK_ADMIN_PASSWORD`；显式私有文件路径权威、不回退；未授权精确开关时 exit2/Missing、文件/HTTP/子进程前停止。复用原1500秒总预算、20秒清理预留及隐私策略，不安装依赖、补 grant 或换身份。

入口先绑定源码中的合成 input fixture，在自有输出中生成 0600 input，再实际调用上述 Python 工具产出 `fact-expectation.json`；仅本入口浏览器收到计算出的路径，不继承父环境任意清单路径。工具无密码环境，失败不启动 API/浏览器。两场景使用当前生产资产、真实 Snaplink code/PKCE/JWT/JWKS，但事件/回执/租户/初始查询**全部明确受控**，不转发业务写：

1. 原生 File 读取工具实际产物，核对全部字段与回执坐标，核对前后 API 请求数不变。
2. 回执 hash 错配、未知 secret 键固定失败且不回显；真实 File 读取后挂起完成边界、取消、迟到有效字节及重新提交，仍不增加 API 请求。

既有 client/账号须已允许 `openid profile audit:event:read audit:policy:read audit:platform:cross_tenant`，fixture tenant 固定 platform-local，不能按 token 偷换预期。缺授权不补 grant；身份/环境前置不满足不得当产品验收通过。成功须固定2/2、零 skip、child exit0、源码/资产复核与自有资源清理全部通过。原11、catalog2、本入口2分别报告；合成字段核对不替代真实 Aero relay、Flutter Hosted Login、完整 quality、安全发布、容量或正式合规。

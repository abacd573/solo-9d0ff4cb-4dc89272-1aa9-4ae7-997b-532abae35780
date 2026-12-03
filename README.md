# Pod 日志边车发版前预演

平台侧发版前检查: 给 Pod 注入日志边车后, 它还能否通过准入校验被创建。
本服务在单进程内完整预演「注入 → 并发校验 → 裁定」链路。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs , 对 POST /rehearse 点 "Try it out" 直接试跑
```

无 Docker 时也可本地跑: `pip install -r requirements.txt && uvicorn app.main:app --port 8000`

> 容器内 `SELF_BASE_URL=http://127.0.0.1:8000`, 三个回调仍是真实的回环 HTTP 调用。

## 大清单优化: 句柄传递 + 字节计量

Pod 的注解或应用容器环境变量可能很长。若把完整清单放进每次回调的请求体、
再随注入响应回传, 同一份大清单会在回环 HTTP 上反复传输。当前实现:

1. `POST /rehearse` 收到完整 `pod` 后, 先把它存入**单进程内的临时清单仓库**
   (`app.main.ManifestStore`), 得到本次预演专属的不透明句柄 `manifest_ref`
   (形如 `mref-<32位hex>`);
2. 三次回调(注入、成本标签校验、CPU 校验)**仍走 HTTP**, 但请求体只携带
   `manifest_ref`(以及上限、行为注入等定长参数); 注入回调在同一进程内按句柄
   取出清单、注入边车, 并把**同一句柄**指向注入后的清单; 注入响应只回
   `{"manifest_ref": ..., "sidecar": ...}`, 不回传完整清单;
3. 两个校验回调按同一句柄读取**注入后**的清单做裁定; `/rehearse` 通过时
   从进程内仓库取回完整注入清单作为 `final_manifest` 返回——注入未改动的
   字段(含超长注解/环境变量、uid、标签等)与请求逐字一致;
4. 每次预演结束(`finally`, 无论通过/拒收/超时)立即 `delete(ref)` 释放为它
   留存的临时清单。同名 Pod 并发时各请求持有独立 ref 与独立总时限, 互不串用;
   迟到回调即使晚于释放执行, 也只持有自己解析到的清单对象, 不会重新留存。

因此**回调请求体/响应体字节数不随注解、环境变量等字段变长而增长**。
每个收到完整回包的步骤, 在 `steps.<step>` 中都给出实际字节数:

| 字段 | 含义 |
| --- | --- |
| `request_body_bytes`（别名 `request_bytes`） | 实际编码并发出的回调请求体字节数（紧凑 UTF-8 JSON，即 httpx `content` 线路字节） |
| `response_body_bytes`（别名 `response_bytes`） | 实际收到的完整回调响应体字节数（HTTP 500 等完整回包也计数；超时/传输失败为 `null`） |

实测(标准 app+sidecar 两个容器, `cost-center=cc-1234`, 默认行为):

| 清单长字段规模 | inject 请求/响应 | cost-label 请求/响应 | cpu 请求/响应 |
| --- | --- | --- | --- |
| 无额外填充(入口请求 579B) | 132 / 80 | 95 / 47 | 122 / 228 |
| 每个长字段 1 KB(入口 2.7KB) | 132 / 80 | 95 / 47 | 122 / 228 |
| 每个长字段 50 KB(入口 100KB) | 132 / 80 | 95 / 47 | 122 / 228 |
| 每个长字段 200 KB(入口 400KB) | 132 / 80 | 95 / 47 | 122 / 228 |

对照旧格式直连注入回调: 清单填充 64 字符时请求/响应为 691/791 字节,
填充 100000 字符(注解+环境变量各一份)时膨胀到 **200571 / 200671 字节**。

另有运维/自测端点 `GET /internal/manifest-store` 返回
`{"retained_manifests": n}`, 正常情况下每次 `/rehearse` 结束后归 0。

## 接口

`POST /rehearse` 接收(请求/响应格式与旧版完全兼容, 仅 `steps` 新增字节字段、
`steps.inject` 新增 `manifest_ref`/`container_count`):

| 字段 | 说明 |
| --- | --- |
| `pod` | 原始 Pod 清单 |
| `cpu_limit_millicores` | 全部容器 CPU requests 之和的上限(毫核) |
| `timeout_ms` | 总时限(毫秒), **从发起注入调用起算** |
| `sidecar_cpu_request_millicores` | 注入边车的 CPU request, 默认 100 |
| `callback_behavior.{inject,cost_label,cpu}` | 内置回调的故障注入: `delay_ms` 延迟 / `fail` 返回 500 |

流程: 进程内留存原始清单并取句柄 → HTTP 调 `/callbacks/inject`(只传句柄)
注入边车 → 用同一句柄并发 HTTP 调
`/callbacks/validate/cost-label`(cost-center 标签非空)与
`/callbacks/validate/cpu`(注入后全部容器 CPU requests 合计 ≤ 上限)。

### 三个回调的向后兼容

三个回调同时接受两种清单来源, 二选一:

- **旧格式(不变)**: 请求体带完整 `pod`, 响应与历史版本一致。例如
  `POST /callbacks/inject` 仍返回 `{"pod": <注入后完整清单>, "sidecar": "log-sidecar"}`;
  `/callbacks/validate/cost-label` 返回 `{"allowed", "reason"}`;
  `/callbacks/validate/cpu` 返回 `{"allowed","total_cpu_millicores","limit_millicores","containers","reason"}`。
  旧客户端无需任何改动即可直接调用。
- **句柄格式(新)**: 请求体带 `manifest_ref`(由 `/rehearse` 内部生成,
  预演结束即失效); 此时 inject 响应不含 `pod`, 改为回 `manifest_ref`。
  既不带 `pod` 也不带 `manifest_ref`、或两者同时提供 → 422;
  句柄不存在/已释放 → 404。

## 裁定规则

| 情况 | 结果 |
| --- | --- |
| 任一校验器明确拒绝 | 拒收 |
| 注入回调故障/超时 | 拒收 |
| CPU 校验回调故障/超时 | 拒收 |
| 成本标签校验回调故障/超时 | **仅记告警**, 不影响裁定 |

届时未完成的回调按故障处理, 迟到结果被丢弃、不改变裁定。
响应含 `steps`(各步状态/耗时/明细/实际字节数)、`reasons`、`warnings`,
通过时附 `final_manifest`(完整注入后清单)。

## 自测

```bash
# 先启动服务(二选一)
docker compose up --build
# 或: pip install -r requirements.txt && uvicorn app.main:app --port 8000

# 另开终端(需要 httpx; requirements.txt 已含)
python3 tests/selfcheck.py http://127.0.0.1:8000
```

`tests/selfcheck.py` 为黑盒脚本(123 项断言), 覆盖:

- 0 / 1KB / 50KB / 200KB 长字段清单下三个回调字节数恒定, 且与按紧凑 JSON
  独立推算的请求/响应字节**逐字节相等**;
- 通过时 `final_manifest` 与「原清单 + 仅追加边车」深度相等, 超大注解/环境变量
  与 uid 等字段逐字保留;
- CPU 按注入后清单裁定(400m app + 150m sidecar = 550 > 500 拒收;
  350 + 150 = 500 边界放行);
- 原故障规则与计时(300/400ms 时限 + 1500/2000ms 延迟时约在时限处返回,
  不等延迟); 500 完整回包的响应字节与直连回调实测一致;
- 三个回调旧格式直连兼容、旧格式字节随清单增长; 句柄入参校验 422/404;
- 预演结束后 ref 立即 404、仓库计数归 0(含迟到回调 settle 后);
- 3 个同名 Pod 并发 CPU 超时各自按 600ms 时限拒收、ref 互异;
  另测 8 个同名 Pod(清单填充 0~300KB)并发 500ms 超时: 全部在
  500.5~501.4ms 按各自时限拒收, 整体 557ms, 8 个 ref 互异, 字节恒定,
  结束后仓库计数为 0; 同名但 CPU 结论相反的两个并发请求清单互不串用。

最近一次完整结果: **123/123 通过**(连续多轮)。详细实现说明、实测数据与
环境限制见 [TEST_REPORT.md](TEST_REPORT.md)。

## 实测场景速查

- 边车导致超额: `sidecar_cpu_request_millicores: 150`, app 请求 `400m`, 上限 `500` → 合计 550m, CPU 校验拒绝
- 成本标签校验超时: `timeout_ms: 300` + `callback_behavior.cost_label.delay_ms: 2000` → 约 303ms 返回, 告警但放行
- CPU 校验超时: `timeout_ms: 300` + `callback_behavior.cpu.delay_ms: 2000` → 约 303ms 返回, 拒收
- 同名 Pod 并发超时: 多个 `pod.metadata.name` 相同的请求并发, 各自带
  `timeout_ms` 与 `callback_behavior.cpu.delay_ms`; 各请求只按自己的清单/ref/时限裁定

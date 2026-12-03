# 交付说明与自测报告: /rehearse 大清单回调优化

日期: 2026-12-03　分支: `main`(工作区改动, 未提交)

## 1. 需求与实现思路

问题: Pod 注解 / 应用容器环境变量一长, 完整清单就在 `/rehearse` 与三个内置
回调之间的回环 HTTP 请求体/响应体里反复传输(改动前实测见 §3)。

约束: 注入与两项校验**仍走 HTTP**; 回调体大小不随长字段增长; steps 要列出
实际请求/响应字节数; CPU 按注入后清单裁定; 通过回完整清单且未改字段原样返回;
三个回调保持旧格式可直连; 同名 Pod 并发各自独立清单与总时限; 故障规则与
迟到回包语义不变; 预演结束释放临时清单; Docker Compose 启动并可从 /docs 试跑。

实现采用**单进程内句柄(manifest_ref) + 临时清单仓库**, 三次 HTTP 调用不变:

```
客户端 --完整 pod--> POST /rehearse
                         │ store.put(deepcopy(pod)) -> ref (mref-<uuid32>)
                         ▼
        POST /callbacks/inject  {manifest_ref, sidecar_cpu, behavior}   (小定长体)
                         │ 回调同进程 store.get(ref) -> 深拷贝注入边车
                         │ store.replace(ref, injected_pod)  (同 ref 指向新清单)
                         ◀-- {manifest_ref, sidecar}                      (小响应)
                         ▼ 并发
 POST /callbacks/validate/cost-label {manifest_ref, behavior}
 POST /callbacks/validate/cpu       {manifest_ref, cpu_limit, behavior}
                         │ 各自 store.get(ref) 读注入后清单; 结论不含清单
                         ▼
        /rehearse 从 store.get(ref) 取回完整注入清单 -> final_manifest
        finally: store.delete(ref)   # 预演结束即释放
```

关键设计点:

- **`app/main.py` 新增 `ManifestStore`**: 进程内 dict 仓库, `put/get/replace/delete/stats`。
  每个 `/rehearse` 一个 `uuid4` 句柄; 同名 Pod 并发也各自独立。`replace` 仅在
  句柄仍存在时写入——迟到的注入回调若在释放后才完成, 其写入被丢弃, 不会让
  临时清单重新留存。
- **三个回调双格式兼容**: 请求模型抽出 `_CallbackManifestSource`,
  `pod`(旧完整格式) 与 `manifest_ref`(新句柄格式) 二选一(都无/都有 → 422;
  未知/已释放 ref → 404)。旧 `pod` 路径的处理与响应一字未改: inject 仍返回
  `{"pod": <完整注入清单>, "sidecar"}`, 两个校验器响应字段不变。
- **字节计量真实可靠**: `/rehearse` 用与 Starlette `JSONResponse` 相同的紧凑
  UTF-8 JSON(`separators=(",", ":")`)预先编码请求体, 并以 `content=body`
  交给 httpx 实际发送, `request_body_bytes = len(body)`; 响应字节取
  `len(resp.content)`(本服务无压缩中间件, 即线路响应体字节)。每个步骤同时写
  描述性键 `request_body_bytes/response_body_bytes` 与短别名
  `request_bytes/response_bytes`。超时/传输失败时响应字节为 `null`,
  请求字节仍记录(体已编码)。HTTP 500 等完整回包同样计数。
- **裁定链路不变**: `deadline = started + timeout_ms` 仍从 /rehearse 入口起算;
  `post_with_deadline` 仍用 `asyncio.wait_for(..., timeout=remaining)`;
  成本标签故障/超时仅告警、CPU 与注入故障/超时拒收、迟到结果不改裁定的逻辑
  全部保留。CPU 校验拿到的是 inject `replace` 后的注入清单。
- **顺带修复一个并发抖动源(自测中发现)**: 原实现每个 `/rehearse` 新建
  `httpx.AsyncClient`; httpx 构造 transport 时会同步 `ssl.create_default_context
  (cafile=certifi.where())`, 在本沙箱实测每次约 **86 ms 且阻塞事件循环**
  (即便目标是 http 回环)。8 并发紧时限突发时各请求串行阻塞 ~86ms, 会吃掉
  500ms 时限预算。改为 **lifespan 中创建的进程级共享客户端**(连接池
  `Limits(200, 50)`, `timeout=None`, 每次调用仍由 deadline/wait_for 控制,
  超时只取消该次调用), 顺序快乐路径服务端耗时中位数从 ~101ms 降到 ~12ms。
- 新增只读端点 `GET /internal/manifest-store` 供释放核对(也出现在 /docs)。
- 新增黑盒核对脚本 `tests/selfcheck.py`(123 项断言, 仅依赖 httpx)。
- `Dockerfile`、`docker-compose.yml`、`requirements.txt`、`.dockerignore`
  均无需改动: 现有镜像为单 uvicorn worker、`0.0.0.0:8000`、compose 注入
  `SELF_BASE_URL=http://127.0.0.1:8000`(容器内回环), 与单进程仓库方案匹配。

## 2. 改动文件

| 文件 | 改动 |
| --- | --- |
| `app/main.py` | 365 → 635 行: 句柄仓库、双格式回调、字节计量、共享客户端/lifespan、store 状态端点; 裁定规则不变; 版本 1.0.0 → 1.1.0 |
| `tests/selfcheck.py` | 新增: 123 项黑盒自测(T1–T7) |
| `README.md` | 新增优化原理、字节字段表、双格式兼容、自测用法与实测数据 |
| `TEST_REPORT.md` | 本报告 |
| `Dockerfile` / `docker-compose.yml` / `requirements.txt` / `.dockerignore` / `.gitignore` | 未改 |

核对: `python3 -m py_compile app/main.py tests/selfcheck.py` 通过;
`app.main` 可导入; 最终文件无临时调试埋点(`_trace`/`REHEARSE_TRACE` 已移除)。

## 3. 自测环境

- 沙箱容器: Linux 6.8.0, Python 3.11.2, 16 核可见但 cgroup
  `cpu.max = 200000/100000`(**2 核配额**), 测试期间 load ~2。
- 环境无 pip/ensurepip、**无 docker CLI / dockerd / docker.sock**
  (`docker: command not found`, 当前 uid=1001)。为真实跑服务, 引导 pip 到
  `/tmp/pylibs` 并按 `requirements.txt` 精确安装
  fastapi==0.165.0、uvicorn[standard]==0.55.0、httpx==0.29.0
  (连带 pydantic 2.14.4、starlette 1.10.0、uvloop 0.23 等, 均从 PyPI 成功)。
- 服务以 Dockerfile `CMD` 的等价命令启动并实测:
  `PYTHONPATH=/tmp/pylibs:/workspace python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000`,
  `SELF_BASE_URL` 用默认 `http://127.0.0.1:8000`(与 compose 一致)。
- 所有 HTTP 结果均为对该真实 uvicorn 进程的黑盒调用; 脚本与原始日志保存在
  `/tmp/rehearsal-checks/`(selfcheck-run1/2/3.log、stress-final.log、
  contention-final.log、baseline_probe 输出等)。

## 4. 自测结果

### 4.1 改动前基线(HEAD 代码)放大复现

对旧 `/callbacks/inject` 用旧完整格式直连, `pad` 同时填充一个注解值和一个
环境变量值:

| pad(每字段) | inject 请求体字节 | inject 响应体字节 |
| --- | --- | --- |
| 64 | 508 | 608 |
| 20 000 | 40 380 | 40 480 |
| 200 000 | 400 380 | 400 480 |

旧 `/rehearse` 的 `steps` 只有 status/latency/detail 等, **没有字节数**。

### 4.2 回调字节数不随清单变大(T1, 核心验收)

`tests/selfcheck.py` 对 pad ∈ {0, 1 024, 50 000, 200 000}(每 pad 同时用于
注解与 env, 最大约 400 KB 长字段)逐档调用 `/rehearse`(全部通过), 记录:

| 步骤 | 请求字节(四档完全相同) | 响应字节(四档完全相同) | 独立紧凑 JSON 推算 |
| --- | --- | --- | --- |
| `inject` | **132** | **80** | 与上报逐字节相等 |
| `cost_label` | **95** | **47** | 与上报逐字节相等 |
| `cpu` | **122** | **228** | 与上报逐字节相等(含 containers/reason 全字段) |

同一批请求的 `/rehearse` 入口请求体(测试客户端实测 `r.request.content`)为
579 / 2 677 / 100 629 / 400 629 字节——清单确实从 ~0.6KB 增长到 ~400KB,
而三个回调体恒定在百字节量级。所有字节字段均为正整数且短别名与描述键一致;
超时步骤的 `response_body_bytes=null` 也符合约定。

旧格式对照(T5, 新代码仍支持): 直连 `/callbacks/inject` 旧格式,
pad=64 → 请求/响应 **691/791**; pad=100 000(注解+env 各 100k)→
**200 571 / 200 671**, 且超长注解与环境变量在返回的完整 `pod` 中原样存在。

### 4.3 完整自测套件

`python3 tests/selfcheck.py http://127.0.0.1:8000` 共 **123 项断言**,
最终构建(run3)结果:

```
检查项 123, 通过 123, 失败 0
ALL SELF-CHECKS PASSED
```

同一套件在中间构建上也连续两轮 123/123(run1、run2), 无 flaky 失败。覆盖:

- **T2 完整清单/逐字返回**: 200 000 字符注解 + 200 000 字符 env + 随机 marker +
  `uid/resourceVersion/namespace` 等字段; `final_manifest` 与客户端按同一注入
  规则构造的期望值**深度相等**(仅 `spec.containers` 过滤同名边车并追加
  `log-sidecar`), 超大字段与 marker 逐字保留。
- **T3 CPU 按注入后清单裁定**: app `400m` + sidecar `150m`, 上限 500 →
  合计 550, `cpu=rejected`, reasons 含 `cpu_rejected`, 无 `final_manifest`;
  app `350m` + sidecar `150m` = 500(边界) → 通过, cpu `ok`, total=500。
- **T4 原故障规则/计时/字节**:
  - 缺 `cost-center` → `cost_label=rejected`、`cpu=ok`、拒收;
  - cost-label `delay 1500ms` + `timeout 400ms` → **放行**且有
    `cost_label_validation_timeout` 告警, 实测客户端 wall **404ms**(不等 1500ms),
    step `timeout`、`response_body_bytes=null`、请求字节 >0;
  - cpu `delay 1500ms` + `timeout 400ms` → 拒收, reason 含
    `cpu_validation_timeout`, wall **404ms**;
  - cpu `fail:true`(HTTP 500) → 拒收, step `failed` 且 detail 含 HTTP 500,
    记录的响应字节 **39** 与直连回调 500 响应体 `{"detail":"simulated callback failure"}`
    的实测长度一致; inject `fail` 同理(39B)且两个校验步骤 `skipped`;
  - inject `delay 1500ms` + `timeout 400ms` → inject 超时拒收、其余 skipped,
    wall **404ms**;
  - cost-label `fail:true` → 仍放行并告警(`cost_label_validation_failed`),
    step 记录到完整 500 回包字节。
  - 另按 README 速查的 **300ms/2000ms** 场景手工实测: CPU 超时与成本标签超时
    均在 **303ms** 返回, 裁定分别为拒收/告警放行。
- **T5 旧客户端三回调直连**: inject 旧格式响应键恰为 `{pod, sidecar}` 且
  sidecar/超长字段正确; cost-label 旧格式 `allowed=true/reason`; cpu 旧格式
  按**原始未注入**清单合计 250; 入参校验: 两源皆无 → 422, 两源皆有 → 422,
  未知 ref → 404。
- **T6 释放**: /rehearse 响应中拿到的 `manifest_ref` 在响应返回后立即用于直连
  回调 → **404**; `GET /internal/manifest-store` → `retained_manifests=0`。
- **T7 同名 Pod 并发(任务指定实测)**:
  - 3 个同名 `same-name-concurrent`(清单填充 0/60k/150k 各异、marker 各异),
    各自 `timeout_ms=600` + cpu `delay_ms=2000` 并发: 全部拒收且为 cpu 超时;
    服务端 elapsed 600.8/601.8/601.9 ms(各自时限), 客户端 wall 610/614/617ms;
    3 个 `manifest_ref` 互不相同; 各步请求字节恒为 `[132, 95, 125]`
    (cpu 因 behavior 含 `delay_ms:2000` 比默认多 3 字节); 响应刚返回与等待
    2.5s 迟到回调结束后仓库计数均为 **0**。
  - 隔离对照: 两个同名并发请求, X 为 app `400m`+sidecar100=500(通过)、
    Y 为 app `450m`+sidecar100=550(拒收, total=550); X 的 `final_manifest`
    只含 X marker 不含 Y marker, Y 的响应不含 X marker。

### 4.4 加强并发实测(8 同名 Pod + 大小清单 + 超时)

独立脚本 `/tmp/rehearsal-checks/concurrency_stress.py`: 8 个 Pod 同名
`stress-same-name`, 每请求填充 pad ∈ {0,1k,8k,32k,80k,150k,220k,300k}
(注解+env), 统一 `timeout_ms=500`、`cpu.delay_ms=2000`, 同时发出:

```
#  pad      http  verdict  cpuStep  timeout  elapsed   wall    injB costB cpuB  ref
 0  0         200  False    timeout   500    501.3   527.0   132   95   125  mref-58014e...
 1  1024      200  False    timeout   500    500.5   536.1   132   95   125  mref-908002...
 ...
 7  300000    200  False    timeout   500    500.5   540.9   132   95   125  mref-685acb...
all 8 rejected via cpu timeout: True
elapsed range 500.5..501.4 ms (各自 500ms 时限)
distinct refs: 8/8
callback request bytes invariant across sizes: inject=[132] cost=[95] cpu=[125]
total wall for 8 concurrent: 557ms (串行需 ~4000ms+)
store count immediately after: 0 ; after late callbacks settle: 0
STRESS RESULT: PASS
```

另跑 8 并发 `timeout=1000/delay=2000`, pad=0 与 pad=150000 两档:
8/8 均为 `cpu=timeout`, elapsed 1000.2–1002.0ms, 整体约 1.04s。

共享客户端修复前后对比(同一 8×500 激进突发): 旧的每请求客户端实现下,
突发中最早调度的 3 个小清单请求因每客户端 ~86ms SSL 上下文构造阻塞事件循环、
500ms 预算被吃, 出现 **inject 超时**(裁定仍正确拒收, 但不是预期的 cpu 超时
路径); 共享客户端后 **8/8 均为 inject ok → cpu timeout**, 且顺序快乐路径
10 次中位数耗时 105ms → 16ms(服务端 elapsed 中位数 ~12ms)。

### 4.5 /docs 试跑与服务健康

- `GET /docs` → 200, 页面标题 `Pod 边车发版前预演 - Swagger UI`;
  `GET /openapi.json` → 200, 路径含
  `/rehearse`、`/callbacks/inject`、`/callbacks/validate/cost-label`、
  `/callbacks/validate/cpu`、`/internal/manifest-store`。
- 直接取用 OpenAPI 中 `RehearsalRequest` 的示例(即 Swagger Try-it-out 载荷)
  POST `/rehearse`: 200, accepted=true, elapsed 14.3ms, 三步全 ok,
  字节 `(132,80)/(95,47)/(122,228)`, 最终容器 `[app, log-sidecar]`。
- `GET /healthz` 200; 最终服务日志无 Traceback; 日志中的 500/422/404
  全部对应自测故意注入的故障与校验用例。
- `docker-compose.yml` 经 PyYAML 解析: service `rehearsal`,
  `build: .` + image `pod-sidecar-rehearsal:local`, 端口 `8000:8000`,
  `environment.SELF_BASE_URL=http://127.0.0.1:8000`。

## 5. 未完成项 / 限制

1. **未在本沙箱实际执行 `docker compose up --build`**: 环境没有 Docker
   CLI/守护进程/ socket 且非 root。已用与 Dockerfile `CMD` 完全相同的
   uvicorn 启动命令(0.0.0.0:8000)、按 `requirements.txt` 精确安装依赖、
   解析 compose YAML 完成等价实测。请在具备 Docker 的环境按 README 启动后
   复跑 `python3 tests/selfcheck.py`(预期 123/123); 镜像构建所需三个
   固定版本依赖已在本机从 PyPI 成功安装, 构建可行性有保障。
2. 未引入正式 pytest/CI 流水线; `tests/selfcheck.py` 是可重复运行的黑盒
   核对脚本(仅依赖 httpx), 也是本报告数据的来源。
3. 计时断言在 2 核配额沙箱中采用宽松阈值(如并发 wall < 1.5s); 不同宿主的
   绝对耗时会变化, 但字节恒定、裁定、清单隔离与释放结论不依赖计时裕量。
4. 字节口径: 请求字节为应用紧凑编码并实际发送的长度; 响应字节为
   `httpx.Response.content`。当前服务未启用压缩中间件, 与响应体线路字节一致;
   若未来加入 GZip 中间件, 该值会是解压后字节(如需严格线路字节可改读原始流)。
5. 按要求未做 git commit(用户未指示提交); 且本工作区 git 索引是归档解包后的
   特殊状态(HEAD 中被跟踪文件在索引里标记为删除、工作区为未跟踪副本,
   新增 `tests/` 亦为未跟踪)。全部交付内容都在 `/workspace` 工作区。
6. 为核对释放新增了只读端点 `/internal/manifest-store`(在 /docs 可见);
   若生产不希望暴露, 删除该路由即可, 不影响主流程。

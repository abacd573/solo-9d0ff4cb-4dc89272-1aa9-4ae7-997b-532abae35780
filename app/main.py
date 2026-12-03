"""Pod 日志边车发版前预演服务.

POST /rehearse 流程:
  1. 把原始 Pod 清单存入单进程内的临时清单仓库, 得到本次预演专属的
     不透明句柄 ``manifest_ref``; 再把句柄 POST 给内置 inject 回调,
     注入日志边车(回调在同一进程内按句柄取清单、就地把句柄指向
     注入后的新清单), 得到新清单;
  2. 用**同一个句柄**并发 POST 给两个内置校验回调:
       - cost-label 校验器: metadata.labels["cost-center"] 必须非空;
       - cpu 校验器: 注入后全部容器 CPU requests 之和不得超过上限(毫核);
  3. 裁定:
       - 任一校验器明确拒绝          -> 拒收;
       - inject 回调故障/超时        -> 拒收;
       - cpu 校验回调故障/超时       -> 拒收;
       - cost-label 校验回调故障/超时 -> 仅记告警, 不影响裁定.
  总时限 timeout_ms 从发起注入调用起算; 届时未完成的回调按故障处理,
  迟到结果被丢弃, 不改变已经做出的裁定。

大清单(很长的 Pod 注解 / 应用容器环境变量等)只在 /rehearse 的入口请求
和进程内仓库中存在; 三个回环 HTTP 回调的请求体只携带定长句柄, 响应体
也只回传句柄或校验结论, 因此回调请求体/响应体字节数不随清单字段变长
而增长。每个步骤在收到完整回包时, steps 中记录实际发出的请求体字节数
(``request_body_bytes`` / ``request_bytes``) 与实际收到的响应体字节数
(``response_body_bytes`` / ``response_bytes``)。

向后兼容: 三个回调仍接受旧的完整清单请求格式(``pod`` 字段), 并返回
与原来完全一致的响应; 旧客户端无需改动即可直接调用。

并发/生命周期: 每次 /rehearse(即使多个请求的 Pod 同名)都分配独立的
``manifest_ref`` 与独立截止时间; 预演结束(无论通过、拒收还是超时)后
在 finally 中删除该句柄留存的临时清单。回调 HTTP 客户端为进程级共享
(连接池复用, 避免每请求新建客户端时同步构建 SSL 上下文阻塞事件循环);
单次调用超时仍统一由 deadline + asyncio.wait_for 控制, 超时只取消该次
调用, 不影响其他并发预演。迟到回调若已开始, 持有的是它解析到的清单
对象引用, 不会读到其他预演的数据, 其迟到结果也不改变裁定。
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field, model_validator

SELF_BASE_URL = os.getenv("SELF_BASE_URL", "http://127.0.0.1:8000")

SIDECAR_NAME = os.getenv("SIDECAR_NAME", "log-sidecar")
SIDECAR_IMAGE = os.getenv("SIDECAR_IMAGE", "fluent/fluent-bit:2.2")
SIDECAR_MEMORY_REQUEST = os.getenv("SIDECAR_MEMORY_REQUEST", "64Mi")
SIDECAR_MEMORY_LIMIT = os.getenv("SIDECAR_MEMORY_LIMIT", "128Mi")


# --------------------------------------------------------------------------- #
# 进程内临时清单仓库(句柄引用)
# --------------------------------------------------------------------------- #
class ManifestRefNotFound(KeyError):
    """句柄不存在, 或所属预演已经结束并释放了临时清单。"""

    def __init__(self, ref: str) -> None:
        super().__init__(ref)
        self.ref = ref


class ManifestStore:
    """单进程内的临时清单仓库: 用不透明 ref 让回环 HTTP 只传句柄。

    所有方法都是同步 dict 操作; 服务为单 uvicorn 进程/单事件循环,
    /rehearse 与内置回调共享同一个 ``manifest_store`` 实例。
    """

    def __init__(self) -> None:
        self._manifests: dict[str, dict[str, Any]] = {}

    def put(self, manifest: dict[str, Any]) -> str:
        """留存一份清单并返回新的不透明句柄。"""
        ref = f"mref-{uuid.uuid4().hex}"
        self._manifests[ref] = manifest
        return ref

    def get(self, ref: str) -> dict[str, Any]:
        try:
            return self._manifests[ref]
        except KeyError:
            raise ManifestRefNotFound(ref) from None

    def replace(self, ref: str, manifest: dict[str, Any]) -> None:
        """把同一句柄指向新清单(注入后清单)。

        若句柄已随预演结束被删除(例如注入回调超时后才迟到完成),
        这是迟到回调的写入, 直接丢弃, 不让临时清单重新留存。
        """
        if ref in self._manifests:
            self._manifests[ref] = manifest

    def delete(self, ref: str) -> None:
        """预演结束后释放该句柄留存的清单。"""
        self._manifests.pop(ref, None)

    def stats(self) -> dict[str, int]:
        return {"retained_manifests": len(self._manifests)}


manifest_store = ManifestStore()


# --------------------------------------------------------------------------- #
# 进程级共享 HTTP 客户端(回调调用)
# --------------------------------------------------------------------------- #
_callback_client: Optional[httpx.AsyncClient] = None


def get_callback_client() -> httpx.AsyncClient:
    """返回进程级共享的 httpx 客户端。

    不使用每请求新建客户端的写法: httpx 在构造 transport 时会同步创建
    默认 SSL 上下文(即便目标是 http:// 回环地址), 在受限环境下单次数十
    毫秒且阻塞事件循环, 同名 Pod 并发时会把各请求的截止时间预算吃掉;
    共享客户端还能复用回环连接。客户端自身不设超时, 每次调用的时限由
    /rehearse 的统一 deadline + ``asyncio.wait_for`` 控制。
    """
    global _callback_client
    if _callback_client is None or _callback_client.is_closed:
        _callback_client = httpx.AsyncClient(
            timeout=None,
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )
    return _callback_client


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # 启动时建好共享客户端(一次性承担 SSL 上下文初始化成本)。
    get_callback_client()
    try:
        yield
    finally:
        client = _callback_client
        if client is not None and not client.is_closed:
            await client.aclose()


app = FastAPI(
    title="Pod 边车发版前预演",
    description=(
        "模拟「注入日志边车 -> 并发校验」的准入门控: 接收 Pod 清单、CPU 上限(毫核)、"
        "总时限(毫秒), 通过内置 HTTP 回调完成注入与两项校验, 返回各步结果、"
        "实际回调请求/响应字节数与最终裁定。大清单经进程内句柄传递, "
        "回调体大小不随注解/环境变量变长而增长; 三个回调同时兼容旧的完整清单格式。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #
class Behavior(BaseModel):
    """回调行为注入: 延迟毫秒数 / 是否模拟故障(HTTP 500)."""

    delay_ms: int = Field(default=0, ge=0, description="回调处理前人为睡眠的毫秒数")
    fail: bool = Field(default=False, description="为 true 时回调返回 HTTP 500")


class CallbackBehavior(BaseModel):
    inject: Behavior = Field(default_factory=Behavior)
    cost_label: Behavior = Field(default_factory=Behavior)
    cpu: Behavior = Field(default_factory=Behavior)


class RehearsalRequest(BaseModel):
    pod: dict = Field(description="原始 Pod 清单 (metadata/spec); 可含很长的注解/环境变量")
    cpu_limit_millicores: int = Field(ge=0, description="全部容器 CPU requests 之和的上限, 单位毫核")
    timeout_ms: int = Field(gt=0, description="总时限(毫秒), 从发起注入调用起算")
    sidecar_cpu_request_millicores: int = Field(default=100, ge=0, description="注入边车的 CPU request(毫核)")
    callback_behavior: CallbackBehavior = Field(
        default_factory=CallbackBehavior, description="各内置回调的延迟/故障注入"
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "pod": {
                        "metadata": {"name": "orders-api", "labels": {"cost-center": "cc-1234"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "app",
                                    "image": "registry.example.com/orders-api:1.4.2",
                                    "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}},
                                }
                            ]
                        },
                    },
                    "cpu_limit_millicores": 500,
                    "timeout_ms": 3000,
                    "sidecar_cpu_request_millicores": 100,
                    "callback_behavior": {
                        "inject": {"delay_ms": 0, "fail": False},
                        "cost_label": {"delay_ms": 0, "fail": False},
                        "cpu": {"delay_ms": 0, "fail": False},
                    },
                }
            ]
        }
    }


# 三个回调均支持两种清单来源:
#   * 旧格式: ``pod`` 直接携带完整清单(请求/响应格式与历史版本完全一致);
#   * 句柄格式: ``manifest_ref`` 指向 /rehearse 存入进程内仓库的清单,
#     HTTP 体保持定长, 不随注解/环境变量长度变化。
class _CallbackManifestSource(BaseModel):
    pod: Optional[dict] = Field(default=None, description="旧格式: 完整 Pod 清单")
    manifest_ref: Optional[str] = Field(default=None, description="句柄格式: 进程内临时清单引用")

    @model_validator(mode="after")
    def _require_exactly_one_source(self) -> "_CallbackManifestSource":
        if (self.pod is None) == (self.manifest_ref is None):
            raise ValueError("必须且只能提供 pod(旧完整清单格式) 或 manifest_ref(句柄格式) 之一")
        return self


class InjectPayload(_CallbackManifestSource):
    sidecar_cpu_request_millicores: int = Field(default=100, ge=0)
    behavior: Behavior = Field(default_factory=Behavior)


class ValidateCostLabelPayload(_CallbackManifestSource):
    behavior: Behavior = Field(default_factory=Behavior)


class ValidateCpuPayload(_CallbackManifestSource):
    cpu_limit_millicores: int = Field(ge=0, description="全部容器 CPU requests 之和的上限, 单位毫核")
    behavior: Behavior = Field(default_factory=Behavior)


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #
def parse_cpu_millicores(value: Any) -> int:
    """把 k8s CPU 数量("250m" / "0.5" / 1)解析为毫核."""
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(round(float(value) * 1000))
    s = str(value).strip()
    if not s:
        return 0
    if s.endswith("m"):
        return int(round(float(s[:-1])))
    if s.endswith("n"):  # 纳核, 防御性处理
        return int(round(float(s[:-1]) / 1_000_000))
    return int(round(float(s) * 1000))


def build_sidecar(cpu_millicores: int) -> dict:
    return {
        "name": SIDECAR_NAME,
        "image": SIDECAR_IMAGE,
        "resources": {
            "requests": {"cpu": f"{cpu_millicores}m", "memory": SIDECAR_MEMORY_REQUEST},
            "limits": {"cpu": f"{max(cpu_millicores * 2, 100)}m", "memory": SIDECAR_MEMORY_LIMIT},
        },
    }


def inject_sidecar_into(pod: dict, cpu_millicores: int) -> dict:
    """深拷贝清单并幂等追加日志边车; 注入未改动的字段一律原样保留。"""
    result = copy.deepcopy(pod)
    spec = result.setdefault("spec", {})
    containers = spec.setdefault("containers", [])
    if not isinstance(containers, list) or not containers:
        raise HTTPException(status_code=422, detail="pod.spec.containers 必须是非空列表")
    # 幂等: 先移除同名边车再追加
    containers = [c for c in containers if c.get("name") != SIDECAR_NAME]
    containers.append(build_sidecar(cpu_millicores))
    spec["containers"] = containers
    return result


def resolve_callback_pod(payload: _CallbackManifestSource) -> dict:
    """按回调请求的清单来源取出清单对象。

    句柄格式在回调处理(含故障延迟)之前解析, 这样即使预演超时释放了仓库,
    已经开始的迟到回调仍持有自己的清单对象; 且不同预演的句柄互不相同。
    """
    if payload.pod is not None:
        return payload.pod
    try:
        return manifest_store.get(payload.manifest_ref)  # type: ignore[arg-type]
    except ManifestRefNotFound as exc:
        raise HTTPException(
            status_code=404,
            detail=f"manifest_ref 不存在或预演已结束并释放: {exc.ref}",
        ) from None


def encode_callback_body(payload: dict[str, Any]) -> bytes:
    """与 Starlette JSONResponse 一致的紧凑 UTF-8 JSON 编码。

    /rehearse 用这份字节作为 httpx 的 ``content`` 实际发送, 因此
    steps 里记录的请求体字节数就是线路上实际发出的请求体长度。
    """
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


async def apply_behavior(behavior: Behavior) -> None:
    if behavior.delay_ms > 0:
        await asyncio.sleep(behavior.delay_ms / 1000)
    if behavior.fail:
        raise HTTPException(status_code=500, detail="simulated callback failure")


# --------------------------------------------------------------------------- #
# 内置 HTTP 回调: 注入 + 两个校验器(新旧两种清单格式都支持)
# --------------------------------------------------------------------------- #
@app.post("/callbacks/inject", summary="注入日志边车, 返回新清单(旧格式回传完整 pod)")
async def callback_inject(payload: InjectPayload) -> dict:
    pod = resolve_callback_pod(payload)
    await apply_behavior(payload.behavior)
    injected = inject_sidecar_into(pod, payload.sidecar_cpu_request_millicores)

    if payload.pod is not None:
        # 旧客户端直连: 原请求/响应格式 —— 完整注入后清单随响应返回。
        return {"pod": injected, "sidecar": SIDECAR_NAME}

    # 句柄格式: 不把完整清单放回响应体, 而是把同一句柄指向注入后的清单,
    # 供随后两个校验回调与 /rehearse 取回完整结果。
    manifest_store.replace(payload.manifest_ref, injected)  # type: ignore[arg-type]
    return {"manifest_ref": payload.manifest_ref, "sidecar": SIDECAR_NAME}


@app.post("/callbacks/validate/cost-label", summary="校验 cost-center 标签已填")
async def callback_validate_cost_label(payload: ValidateCostLabelPayload) -> dict:
    pod = resolve_callback_pod(payload)
    await apply_behavior(payload.behavior)
    labels = (pod.get("metadata") or {}).get("labels") or {}
    value = labels.get("cost-center")
    if value is None or str(value).strip() == "":
        return {"allowed": False, "reason": "缺少必填标签 metadata.labels['cost-center']或其值为空"}
    return {"allowed": True, "reason": f"cost-center={value}"}


@app.post("/callbacks/validate/cpu", summary="校验全部容器 CPU requests 不超额(按注入后清单)")
async def callback_validate_cpu(payload: ValidateCpuPayload) -> dict:
    pod = resolve_callback_pod(payload)
    await apply_behavior(payload.behavior)
    containers = (pod.get("spec") or {}).get("containers") or []
    per_container = []
    total = 0
    for c in containers:
        req = parse_cpu_millicores(((c.get("resources") or {}).get("requests") or {}).get("cpu"))
        per_container.append({"name": c.get("name", "<unnamed>"), "cpu_request_millicores": req})
        total += req
    allowed = total <= payload.cpu_limit_millicores
    return {
        "allowed": allowed,
        "total_cpu_millicores": total,
        "limit_millicores": payload.cpu_limit_millicores,
        "containers": per_container,
        "reason": (
            f"CPU requests 合计 {total}m <= 上限 {payload.cpu_limit_millicores}m"
            if allowed
            else f"CPU requests 合计 {total}m 超过上限 {payload.cpu_limit_millicores}m"
        ),
    }


# --------------------------------------------------------------------------- #
# 编排: 带统一截止时间的回调调用 + 实际字节计量
# --------------------------------------------------------------------------- #
async def post_with_deadline(
    client: httpx.AsyncClient, url: str, payload: dict[str, Any], deadline: float
) -> tuple[str, Optional[dict], float, str, int, Optional[int]]:
    """在统一截止时间前调用回调并计量实际请求/响应体字节数。

    返回 (status, data, latency_ms, detail, request_body_bytes, response_body_bytes);
    status ∈ {ok, failed, timeout}。request_body_bytes 是实际编码并发送的
    请求体字节数; 仅当收到完整 HTTP 回包时 response_body_bytes 非 None
    (HTTP 错误状态同样是完整回包, 会计入)。
    超时/故障时不做额外等待, 迟到结果直接被丢弃。
    """
    body = encode_callback_body(payload)
    request_bytes = len(body)

    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return "timeout", None, 0.0, "发起回调前时限已耗尽", request_bytes, None
    start = time.monotonic()
    try:
        resp = await asyncio.wait_for(
            client.post(url, content=body, headers={"Content-Type": "application/json"}),
            timeout=remaining,
        )
    except asyncio.TimeoutError:
        latency = (time.monotonic() - start) * 1000
        return (
            "timeout",
            None,
            round(latency, 1),
            f"超出剩余时限 {remaining * 1000:.0f}ms, 按故障处理, 迟到结果不改变裁定",
            request_bytes,
            None,
        )
    except httpx.HTTPError as exc:
        latency = (time.monotonic() - start) * 1000
        return "failed", None, round(latency, 1), f"传输错误: {exc!r}", request_bytes, None
    latency = (time.monotonic() - start) * 1000
    # resp.content 是收到的完整响应体字节(本服务不启用压缩中间件, 即线路字节)。
    response_bytes = len(resp.content)
    if resp.status_code != 200:
        return (
            "failed",
            None,
            round(latency, 1),
            f"回调返回 HTTP {resp.status_code}: {resp.text[:200]}",
            request_bytes,
            response_bytes,
        )
    try:
        data = resp.json()
    except ValueError as exc:
        return (
            "failed",
            None,
            round(latency, 1),
            f"回调响应不是合法 JSON: {exc!r}",
            request_bytes,
            response_bytes,
        )
    return "ok", data, round(latency, 1), "回调正常完成", request_bytes, response_bytes


def attach_bytes(step: dict[str, Any], request_bytes: int, response_bytes: Optional[int]) -> dict[str, Any]:
    """在 step 中分别列出实际发出的请求体 / 收到的响应体字节数。

    同时提供描述性键名与简短别名, 便于不同调用方核对。
    """
    step["request_body_bytes"] = request_bytes
    step["response_body_bytes"] = response_bytes
    step["request_bytes"] = request_bytes
    step["response_bytes"] = response_bytes
    return step


@app.post("/rehearse", summary="边车注入 + 双校验预演")
async def rehearse(req: RehearsalRequest) -> dict:
    started = time.monotonic()
    deadline = started + req.timeout_ms / 1000  # 时限从发起注入起算

    steps: dict[str, dict] = {}
    reasons: list[str] = []
    warnings: list[str] = []

    # 本次预演专属的临时清单句柄。同名 Pod 并发时, 每个 /rehearse 都有
    # 独立 ref 与独立 deadline, 清单互不串用。
    manifest_ref = manifest_store.put(copy.deepcopy(req.pod))
    client = get_callback_client()
    try:
        # ---- 步骤 1: 注入边车(HTTP, 只传句柄) ------------------------
        inject_payload = {
            "manifest_ref": manifest_ref,
            "sidecar_cpu_request_millicores": req.sidecar_cpu_request_millicores,
            "behavior": req.callback_behavior.inject.model_dump(),
        }
        (
            inject_status,
            inject_data,
            inject_latency,
            inject_detail,
            inject_req_bytes,
            inject_resp_bytes,
        ) = await post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/inject",
            inject_payload,
            deadline,
        )
        steps["inject"] = attach_bytes(
            {
                "status": inject_status,
                "latency_ms": inject_latency,
                "detail": inject_detail,
            },
            inject_req_bytes,
            inject_resp_bytes,
        )
        if inject_status != "ok":
            reasons.append(
                f"inject_{inject_status}: 边车注入回调"
                f"{('超时' if inject_status == 'timeout' else '故障')} ({inject_detail})"
            )
            steps["cost_label"] = {"status": "skipped", "detail": "注入失败, 未执行"}
            steps["cpu"] = {"status": "skipped", "detail": "注入失败, 未执行"}
            return _response(False, reasons, warnings, steps, started, req, final_manifest=None)

        # 注入回调已把同一句柄指向注入后的完整清单(进程内取回, 不走 HTTP)。
        injected_pod = manifest_store.get(manifest_ref)
        steps["inject"]["sidecar"] = inject_data.get("sidecar")
        steps["inject"]["manifest_ref"] = manifest_ref
        steps["inject"]["container_count"] = len(injected_pod["spec"]["containers"])

        # ---- 步骤 2: 两个校验器并发, 使用同一份注入后清单(同一句柄) ----
        cost_coro = post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/validate/cost-label",
            {"manifest_ref": manifest_ref, "behavior": req.callback_behavior.cost_label.model_dump()},
            deadline,
        )
        cpu_coro = post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/validate/cpu",
            {
                "manifest_ref": manifest_ref,
                "cpu_limit_millicores": req.cpu_limit_millicores,
                "behavior": req.callback_behavior.cpu.model_dump(),
            },
            deadline,
        )
        (cost_status, cost_data, cost_latency, cost_detail, cost_req_bytes, cost_resp_bytes), (
            cpu_status,
            cpu_data,
            cpu_latency,
            cpu_detail,
            cpu_req_bytes,
            cpu_resp_bytes,
        ) = await asyncio.gather(cost_coro, cpu_coro)

        # ---- 成本标签校验: 明确拒绝 -> 拒收; 故障/超时 -> 仅告警 ------------------
        if cost_status == "ok":
            if cost_data.get("allowed"):
                cost_step = {
                    "status": "ok",
                    "latency_ms": cost_latency,
                    "detail": cost_data["reason"],
                }
            else:
                cost_step = {
                    "status": "rejected",
                    "latency_ms": cost_latency,
                    "detail": cost_data["reason"],
                }
                reasons.append(f"cost_label_rejected: {cost_data['reason']}")
        else:
            cost_step = {"status": cost_status, "latency_ms": cost_latency, "detail": cost_detail}
            warnings.append(
                f"cost_label_validation_{cost_status}: 成本标签校验回调"
                f"{('超时' if cost_status == 'timeout' else '故障')}, 仅记告警不影响裁定 ({cost_detail})"
            )
        steps["cost_label"] = attach_bytes(cost_step, cost_req_bytes, cost_resp_bytes)

        # ---- CPU 校验: 按注入后的清单裁定; 明确拒绝或故障/超时 -> 拒收 ----------
        if cpu_status == "ok":
            cpu_step = {
                "status": "ok" if cpu_data.get("allowed") else "rejected",
                "latency_ms": cpu_latency,
                "detail": cpu_data["reason"],
                "total_cpu_millicores": cpu_data["total_cpu_millicores"],
                "limit_millicores": cpu_data["limit_millicores"],
                "containers": cpu_data["containers"],
            }
            if not cpu_data.get("allowed"):
                reasons.append(f"cpu_rejected: {cpu_data['reason']}")
        else:
            cpu_step = {"status": cpu_status, "latency_ms": cpu_latency, "detail": cpu_detail}
            reasons.append(
                f"cpu_validation_{cpu_status}: CPU 校验回调"
                f"{('超时' if cpu_status == 'timeout' else '故障')} ({cpu_detail})"
            )
        steps["cpu"] = attach_bytes(cpu_step, cpu_req_bytes, cpu_resp_bytes)

        accepted = not reasons
        # 通过时交回完整的注入后清单; 未被注入改动的字段与原始请求逐字一致。
        return _response(
            accepted,
            reasons,
            warnings,
            steps,
            started,
            req,
            final_manifest=injected_pod if accepted else None,
        )
    finally:
        # 预演结束(含提前拒收/超时)即释放为本次预演留存的临时清单。
        manifest_store.delete(manifest_ref)


def _response(
    accepted: bool,
    reasons: list[str],
    warnings: list[str],
    steps: dict,
    started: float,
    req: RehearsalRequest,
    final_manifest: Optional[dict],
) -> dict:
    resp: dict[str, Any] = {
        "accepted": accepted,
        "verdict": "accepted" if accepted else "rejected",
        "reasons": reasons,
        "warnings": warnings,
        "timeout_ms": req.timeout_ms,
        "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
        "steps": steps,
    }
    if accepted:
        resp["final_manifest"] = final_manifest
    return resp


@app.get("/internal/manifest-store", summary="临时清单仓库状态(自测/运维核对)", include_in_schema=True)
async def manifest_store_stats() -> dict:
    """返回当前进程内仍留存的临时清单数; 正常情况下每次 /rehearse 结束后归 0。"""
    return manifest_store.stats()


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
async def healthz() -> dict:
    return {"status": "ok"}

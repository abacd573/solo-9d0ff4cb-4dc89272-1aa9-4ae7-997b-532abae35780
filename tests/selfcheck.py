#!/usr/bin/env python3
"""/rehearse 优化的交付自测脚本(黑盒, 只依赖 httpx)。

用法:
    pip install -r requirements.txt
    uvicorn app.main:app --port 8000 &   # 或: docker compose up --build
    python3 tests/selfcheck.py [BASE_URL]

核对内容:
  T1 不同大小清单(长注解/长环境变量)下, 三个回调 steps 记录的请求/响应
     字节数保持恒定且很小, 并与按紧凑 JSON 精确推算的字节数一致;
  T2 通过时交回完整清单, 注入未改动字段(含超大注解/env、随机标记)逐字保留;
  T3 CPU 按注入后的清单裁定(边车计入合计, 边界与超额);
  T4 沿用原故障规则: 成本标签超时/故障仅告警放行; CPU/注入超时/故障拒收;
     迟到/快速返回计时; 500 完整回包也有响应字节数且与直连回调实测一致;
  T5 三个回调的旧请求/响应格式仍可直接调用, 且旧格式字节随清单增大;
     新句柄格式的入参校验(二选一/未知 ref 404);
  T6 预演结束后句柄立即失效(404), 进程内临时清单仓库计数归 0;
  T7 同名 Pod 并发: 各自独立句柄/清单/总时限; 并发超时全部按各自时限拒收;
     同名但 CPU 结论不同的并发请求互不串用清单。

退出码 0 = 全部通过; 非 0 = 有失败项。
"""

from __future__ import annotations

import asyncio
import copy
import json
import sys
import time
import uuid
from typing import Any, Optional

import httpx

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

SIDECAR_NAME = "log-sidecar"
SIDECAR_IMAGE = "fluent/fluent-bit:2.2"
SIDECAR_MEMORY_REQUEST = "64Mi"
SIDECAR_MEMORY_LIMIT = "128Mi"

checks_total = 0
checks_failed = 0
failure_messages: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    global checks_total, checks_failed
    checks_total += 1
    if condition:
        print(f"  PASS  {name}")
    else:
        checks_failed += 1
        failure_messages.append(f"{name} :: {detail}")
        print(f"  FAIL  {name} -- {detail}")


def compact_len(obj: Any) -> int:
    """与 app.main.encode_callback_body / Starlette JSONResponse 相同的编码长度。"""
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def make_sidecar(cpu_millicores: int = 100) -> dict:
    return {
        "name": SIDECAR_NAME,
        "image": SIDECAR_IMAGE,
        "resources": {
            "requests": {"cpu": f"{cpu_millicores}m", "memory": SIDECAR_MEMORY_REQUEST},
            "limits": {"cpu": f"{max(cpu_millicores * 2, 100)}m", "memory": SIDECAR_MEMORY_LIMIT},
        },
    }


def make_pod(
    pad: int = 0,
    *,
    name: str = "orders-api",
    cost_center: Optional[str] = "cc-1234",
    app_cpu: str = "250m",
    marker: Optional[str] = None,
    extra_containers: Optional[list[dict]] = None,
) -> dict:
    """构造带长注解/长环境变量的 Pod; pad 为每个长字段的填充字符数。"""
    marker = marker or f"marker-{uuid.uuid4().hex}"
    annotations: dict[str, str] = {"selfcheck-marker": marker}
    if pad > 0:
        annotations["big-annotation"] = "A" * pad
    labels: dict[str, str] = {"app": name}
    if cost_center is not None:
        labels["cost-center"] = cost_center
    env = [{"name": "SELFCHECK_MARKER", "value": marker}]
    if pad > 0:
        env.append({"name": "BIG_ENV", "value": "B" * pad})
    containers = [
        {
            "name": "app",
            "image": "registry.example.com/orders-api:1.4.2",
            "env": env,
            "resources": {"requests": {"cpu": app_cpu, "memory": "256Mi"}},
        }
    ]
    if extra_containers:
        containers.extend(extra_containers)
    return {
        "metadata": {
            "name": name,
            "namespace": "prod",
            "uid": f"uid-{uuid.uuid4()}",
            "resourceVersion": "12345",
            "labels": labels,
            "annotations": annotations,
        },
        "spec": {"containers": containers},
    }


def expected_injected(pod: dict, sidecar_cpu: int = 100) -> dict:
    expected = copy.deepcopy(pod)
    expected["spec"]["containers"] = [
        c for c in expected["spec"]["containers"] if c.get("name") != SIDECAR_NAME
    ]
    expected["spec"]["containers"].append(make_sidecar(sidecar_cpu))
    return expected


def step_bytes(step: dict) -> tuple[int, Optional[int]]:
    return step["request_body_bytes"], step["response_body_bytes"]


async def wait_health(client: httpx.AsyncClient) -> None:
    for _ in range(50):
        try:
            r = await client.get("/healthz")
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.2)
    raise RuntimeError(f"服务未就绪: {BASE_URL}")


async def store_count(client: httpx.AsyncClient) -> int:
    r = await client.get("/internal/manifest-store")
    r.raise_for_status()
    return int(r.json()["retained_manifests"])


async def main() -> int:
    print(f"目标服务: {BASE_URL}")
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=60.0) as client:
        await wait_health(client)
        check("healthz 就绪", True)

        # ------------------------------------------------------------------ #
        print("\n== T1 不同大小清单: 回调字节数恒定且与精确推算一致 ==")
        pad_sizes = [0, 1_024, 50_000, 200_000]
        series: dict[str, dict[str, list[Any]]] = {
            s: {"req": [], "resp": [], "ref": [], "edge_req": []} for s in ("inject", "cost_label", "cpu")
        }
        for pad in pad_sizes:
            pod = make_pod(pad)
            req_body = {
                "pod": pod,
                "cpu_limit_millicores": 500,
                "timeout_ms": 5000,
                "sidecar_cpu_request_millicores": 100,
            }
            r = await client.post("/rehearse", json=req_body)
            check(f"T1 pad={pad}: /rehearse 200", r.status_code == 200, f"status={r.status_code} body={r.text[:300]}")
            body = r.json()
            check(f"T1 pad={pad}: 预演通过", body.get("accepted") is True, f"body={json.dumps(body, ensure_ascii=False)[:400]}")
            edge_req_bytes = len(r.request.content or b"")
            ref = body["steps"]["inject"].get("manifest_ref", "")
            for s in ("inject", "cost_label", "cpu"):
                step = body["steps"][s]
                req_b, resp_b = step_bytes(step)
                series[s]["req"].append(req_b)
                series[s]["resp"].append(resp_b)
                series[s]["ref"].append(ref)
                series[s]["edge_req"].append(edge_req_bytes)
                check(
                    f"T1 pad={pad} {s}: 字节字段齐全且别名一致",
                    isinstance(req_b, int) and req_b > 0
                    and isinstance(resp_b, int) and resp_b > 0
                    and step.get("request_bytes") == req_b
                    and step.get("response_bytes") == resp_b,
                    f"step={step}",
                )
            # 精确推算请求体字节(句柄长度固定 37 = 'mref-' + 32 hex)
            behavior = {"delay_ms": 0, "fail": False}
            expected_req = {
                "inject": compact_len(
                    {"manifest_ref": ref, "sidecar_cpu_request_millicores": 100, "behavior": behavior}
                ),
                "cost_label": compact_len({"manifest_ref": ref, "behavior": behavior}),
                "cpu": compact_len(
                    {"manifest_ref": ref, "cpu_limit_millicores": 500, "behavior": behavior}
                ),
            }
            for s in ("inject", "cost_label", "cpu"):
                actual = body["steps"][s]["request_body_bytes"]
                check(
                    f"T1 pad={pad} {s}: 请求字节 == 紧凑 JSON 实算({expected_req[s]})",
                    actual == expected_req[s],
                    f"actual={actual}",
                )
            # 精确推算响应体字节
            expected_resp = {
                "inject": compact_len({"manifest_ref": ref, "sidecar": SIDECAR_NAME}),
                "cost_label": compact_len({"allowed": True, "reason": "cost-center=cc-1234"}),
                "cpu": compact_len(
                    {
                        "allowed": True,
                        "total_cpu_millicores": 350,
                        "limit_millicores": 500,
                        "containers": [
                            {"name": "app", "cpu_request_millicores": 250},
                            {"name": SIDECAR_NAME, "cpu_request_millicores": 100},
                        ],
                        "reason": "CPU requests 合计 350m <= 上限 500m",
                    }
                ),
            }
            for s in ("inject", "cost_label", "cpu"):
                actual = body["steps"][s]["response_body_bytes"]
                check(
                    f"T1 pad={pad} {s}: 响应字节 == 紧凑 JSON 实算({expected_resp[s]})",
                    actual == expected_resp[s],
                    f"actual={actual}",
                )

        print("  字节序列(按 pad=%s):" % pad_sizes)
        for s in ("inject", "cost_label", "cpu"):
            print(f"    {s:11s} request_bytes={series[s]['req']} response_bytes={series[s]['resp']}")
        print(f"    {'/rehearse edge':11s} request_bytes={series['inject']['edge_req']}")
        for s in ("inject", "cost_label", "cpu"):
            check(f"T1 {s}: 请求字节不随清单大小变化(极差=0)", max(series[s]["req"]) - min(series[s]["req"]) == 0,
                  f"series={series[s]['req']}")
            check(f"T1 {s}: 响应字节不随清单大小变化(极差=0)", max(series[s]["resp"]) - min(series[s]["resp"]) == 0,
                  f"series={series[s]['resp']}")
            check(f"T1 {s}: 回调请求体始终很小(<512B)", max(series[s]["req"]) < 512, f"max={max(series[s]['req'])}")
            check(f"T1 {s}: 回调响应体始终很小(<2048B)", max(series[s]["resp"]) < 2048, f"max={max(series[s]['resp'])}")
        check("T1 入口 /rehearse 请求体确实随清单显著增大(>300KB 差)",
              max(series["inject"]["edge_req"]) - min(series["inject"]["edge_req"]) > 300_000,
              f"edge={series['inject']['edge_req']}")

        # ------------------------------------------------------------------ #
        print("\n== T2 通过时交回完整清单, 未改动字段逐字返回 ==")
        big_pod = make_pod(200_000, marker="VERBATIM-MARKER-7f3a")
        r = await client.post(
            "/rehearse",
            json={"pod": big_pod, "cpu_limit_millicores": 500, "timeout_ms": 5000},
        )
        body = r.json()
        check("T2 预演通过", body.get("accepted") is True, str(body)[:400])
        final = body.get("final_manifest")
        expected_final = expected_injected(big_pod, 100)
        check("T2 final_manifest 与「原清单+仅追加边车」深度相等", final == expected_final,
              "差异: " + json.dumps({"got": final, "want": expected_final}, ensure_ascii=False)[:800])
        check("T2 超大注解原样保留(200000 字符)",
              final is not None and len(final["metadata"]["annotations"]["big-annotation"]) == 200_000
              and final["metadata"]["annotations"]["selfcheck-marker"] == "VERBATIM-MARKER-7f3a")
        check("T2 超大环境变量原样保留",
              final is not None and final["spec"]["containers"][0]["env"][1]["value"] == "B" * 200_000)
        check("T2 无关字段(uid/resourceVersion/namespace)原样返回",
              final is not None and final["metadata"]["uid"] == big_pod["metadata"]["uid"]
              and final["metadata"]["resourceVersion"] == "12345"
              and final["metadata"]["namespace"] == "prod")

        # ------------------------------------------------------------------ #
        print("\n== T3 CPU 按注入后的清单裁定 ==")
        pod_over = make_pod(100, app_cpu="400m", marker="CPU-OVER")
        t0 = time.monotonic()
        r = await client.post("/rehearse", json={
            "pod": pod_over, "cpu_limit_millicores": 500, "timeout_ms": 5000,
            "sidecar_cpu_request_millicores": 150,
        })
        body = r.json()
        t3a_ms = (time.monotonic() - t0) * 1000
        cpu_step = body["steps"]["cpu"]
        check("T3a 400m app + 150m sidecar > 500 -> 拒收", body.get("accepted") is False, str(body)[:400])
        check("T3a cpu 步骤 rejected 且合计 550",
              cpu_step.get("status") == "rejected" and cpu_step.get("total_cpu_millicores") == 550,
              str(cpu_step))
        check("T3a reasons 含 cpu_rejected", any(x.startswith("cpu_rejected") for x in body["reasons"]),
              str(body["reasons"]))
        check("T3a 拒收时不带 final_manifest", "final_manifest" not in body)

        pod_boundary = make_pod(100, app_cpu="350m", marker="CPU-BOUND")
        r = await client.post("/rehearse", json={
            "pod": pod_boundary, "cpu_limit_millicores": 500, "timeout_ms": 5000,
            "sidecar_cpu_request_millicores": 150,
        })
        body = r.json()
        check("T3b 350+150=500 恰好等于上限 -> 通过", body.get("accepted") is True, str(body)[:400])
        check("T3b cpu 合计 500 且 ok",
              body["steps"]["cpu"].get("status") == "ok"
              and body["steps"]["cpu"].get("total_cpu_millicores") == 500,
              str(body["steps"]["cpu"]))
        print(f"  (T3a 实测往返耗时 {t3a_ms:.0f}ms)")

        # ------------------------------------------------------------------ #
        print("\n== T4 沿用原故障规则与计时/字节记录 ==")
        # 4a 成本标签明确拒绝
        pod_no_label = make_pod(0, cost_center=None, marker="NO-COST")
        r = await client.post("/rehearse", json={
            "pod": pod_no_label, "cpu_limit_millicores": 500, "timeout_ms": 5000})
        body = r.json()
        check("T4a 缺 cost-center -> 拒收", body.get("accepted") is False, str(body)[:300])
        check("T4a cost_label=rejected, cpu=ok",
              body["steps"]["cost_label"]["status"] == "rejected"
              and body["steps"]["cpu"]["status"] == "ok", str(body["steps"]))

        # 4b 成本标签超时 -> 告警但放行, 且不等待 1500ms
        t0 = time.monotonic()
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="COST-TIMEOUT"), "cpu_limit_millicores": 500, "timeout_ms": 400,
            "callback_behavior": {"cost_label": {"delay_ms": 1500}}})
        wall = (time.monotonic() - t0) * 1000
        body = r.json()
        cs = body["steps"]["cost_label"]
        check("T4b 成本标签超时 -> 仍放行", body.get("accepted") is True, str(body)[:400])
        check("T4b 有 cost_label_validation_timeout 告警",
              any("cost_label_validation_timeout" in w for w in body["warnings"]), str(body["warnings"]))
        check("T4b step 状态 timeout 且 response_bytes=None",
              cs["status"] == "timeout" and cs["response_body_bytes"] is None and cs["request_body_bytes"] > 0,
              str(cs))
        check("T4b 总耗时按 400ms 时限而非 1500ms 延迟(实测 wall=%.0fms)" % wall, wall < 1200, f"wall={wall:.0f}")

        # 4c CPU 超时 -> 拒收
        t0 = time.monotonic()
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="CPU-TIMEOUT"), "cpu_limit_millicores": 500, "timeout_ms": 400,
            "callback_behavior": {"cpu": {"delay_ms": 1500}}})
        wall = (time.monotonic() - t0) * 1000
        body = r.json()
        cs = body["steps"]["cpu"]
        check("T4c CPU 超时 -> 拒收", body.get("accepted") is False, str(body)[:400])
        check("T4c reasons 含 cpu_validation_timeout",
              any("cpu_validation_timeout" in x for x in body["reasons"]), str(body["reasons"]))
        check("T4c cpu step timeout / response_bytes=None",
              cs["status"] == "timeout" and cs["response_body_bytes"] is None, str(cs))
        check("T4c 不等待 1500ms(实测 wall=%.0fms)" % wall, wall < 1200, f"wall={wall:.0f}")

        # 4d CPU fail=500 -> 拒收; 完整错误回包字节数与直连实测一致
        r_direct = await client.post("/callbacks/validate/cpu", json={
            "pod": make_pod(0, marker="CPU-FAIL-DIRECT"), "cpu_limit_millicores": 500,
            "behavior": {"fail": True}})
        direct_err_bytes = len(r_direct.content)
        check("T4d 直连 cpu fail 返回 500", r_direct.status_code == 500, f"status={r_direct.status_code}")
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="CPU-FAIL"), "cpu_limit_millicores": 500, "timeout_ms": 5000,
            "callback_behavior": {"cpu": {"fail": True}}})
        body = r.json()
        cs = body["steps"]["cpu"]
        check("T4d CPU 500 -> 拒收", body.get("accepted") is False
              and cs["status"] == "failed" and "HTTP 500" in cs["detail"], str(cs))
        check("T4d 错误完整回包也记录响应字节且与直连实测一致(%d)" % direct_err_bytes,
              cs["response_body_bytes"] == direct_err_bytes and cs["response_body_bytes"] > 0,
              f"step={cs.get('response_body_bytes')} direct={direct_err_bytes}")

        # 4e inject fail -> 拒收, 其余 skipped
        r_direct = await client.post("/callbacks/inject", json={
            "pod": make_pod(0, marker="INJ-FAIL-DIRECT"), "behavior": {"fail": True}})
        inject_err_bytes = len(r_direct.content)
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="INJ-FAIL"), "cpu_limit_millicores": 500, "timeout_ms": 5000,
            "callback_behavior": {"inject": {"fail": True}}})
        body = r.json()
        ist = body["steps"]["inject"]
        check("T4e inject 500 -> 拒收", body.get("accepted") is False
              and ist["status"] == "failed" and "HTTP 500" in ist["detail"], str(ist))
        check("T4e inject 错误回包字节与直连一致(%d)" % inject_err_bytes,
              ist["response_body_bytes"] == inject_err_bytes,
              f"step={ist.get('response_body_bytes')} direct={inject_err_bytes}")
        check("T4e 注入失败后两项校验 skipped",
              body["steps"]["cost_label"]["status"] == "skipped" and body["steps"]["cpu"]["status"] == "skipped",
              str(body["steps"]))

        # 4f inject 超时 -> 拒收, 其余 skipped, 不等待延迟
        t0 = time.monotonic()
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="INJ-TIMEOUT"), "cpu_limit_millicores": 500, "timeout_ms": 400,
            "callback_behavior": {"inject": {"delay_ms": 1500}}})
        wall = (time.monotonic() - t0) * 1000
        body = r.json()
        check("T4f inject 超时 -> 拒收", body.get("accepted") is False
              and body["steps"]["inject"]["status"] == "timeout", str(body["steps"]))
        check("T4f 其余步骤 skipped",
              body["steps"]["cost_label"]["status"] == "skipped" and body["steps"]["cpu"]["status"] == "skipped")
        check("T4f 不等待 1500ms(实测 wall=%.0fms)" % wall, wall < 1200, f"wall={wall:.0f}")

        # 4g 成本标签 fail=500 -> 仅告警放行
        r = await client.post("/rehearse", json={
            "pod": make_pod(0, marker="COST-FAIL"), "cpu_limit_millicores": 500, "timeout_ms": 5000,
            "callback_behavior": {"cost_label": {"fail": True}}})
        body = r.json()
        cs = body["steps"]["cost_label"]
        check("T4g 成本标签 500 -> 仍放行且告警", body.get("accepted") is True
              and any("cost_label_validation_failed" in w for w in body["warnings"])
              and cs["status"] == "failed" and cs["response_body_bytes"] > 0, str(body)[:400])

        # ------------------------------------------------------------------ #
        print("\n== T5 三个回调旧格式直连兼容 + 字节随清单增长 ==")
        legacy_sizes: dict[int, tuple[int, int]] = {}
        for pad in (64, 100_000):
            pod = make_pod(pad, marker=f"LEGACY-{pad}")
            r = await client.post("/callbacks/inject", json={
                "pod": pod, "sidecar_cpu_request_millicores": 100, "behavior": {"delay_ms": 0, "fail": False}})
            check(f"T5 inject 旧格式 pad={pad} 200", r.status_code == 200, r.text[:200])
            data = r.json()
            req_b = len(r.request.content or b"")
            resp_b = len(r.content)
            legacy_sizes[pad] = (req_b, resp_b)
            check(f"T5 inject 旧格式响应仍含完整 pod 与 sidecar 字段",
                  set(data.keys()) == {"pod", "sidecar"} and data["sidecar"] == SIDECAR_NAME
                  and len(data["pod"]["metadata"]["annotations"]["big-annotation"]) == pad
                  and data["pod"]["spec"]["containers"][-1]["name"] == SIDECAR_NAME,
                  f"keys={list(data.keys())}")
            r2 = await client.post("/callbacks/validate/cost-label", json={"pod": pod})
            check(f"T5 cost-label 旧格式 pad={pad}", r2.status_code == 200 and r2.json()["allowed"] is True, r2.text[:200])
            r3 = await client.post("/callbacks/validate/cpu",
                                   json={"pod": pod, "cpu_limit_millicores": 500})
            cdata = r3.json()
            check(f"T5 cpu 旧格式按原始(未注入)清单合计 250",
                  r3.status_code == 200 and cdata["total_cpu_millicores"] == 250 and cdata["allowed"] is True,
                  str(cdata)[:200])
        print(f"  旧格式 inject 字节: pad=64 -> {legacy_sizes[64]}; pad=100000 -> {legacy_sizes[100_000]}")
        check("T5 旧格式 inject 请求字节随清单增长 >150KB",
              legacy_sizes[100_000][0] - legacy_sizes[64][0] > 150_000, str(legacy_sizes))
        check("T5 旧格式 inject 响应字节随清单增长 >150KB",
              legacy_sizes[100_000][1] - legacy_sizes[64][1] > 150_000, str(legacy_sizes))

        # 句柄格式入参校验
        r = await client.post("/callbacks/validate/cpu", json={"cpu_limit_millicores": 1})
        check("T5 回调既无 pod 也无 manifest_ref -> 422", r.status_code == 422, f"status={r.status_code}")
        r = await client.post("/callbacks/validate/cpu", json={
            "pod": make_pod(0), "manifest_ref": "mref-both", "cpu_limit_millicores": 1})
        check("T5 pod 与 manifest_ref 同时提供 -> 422", r.status_code == 422, f"status={r.status_code}")
        r = await client.post("/callbacks/validate/cpu", json={
            "manifest_ref": "mref-does-not-exist", "cpu_limit_millicores": 1})
        check("T5 未知 manifest_ref -> 404", r.status_code == 404, f"status={r.status_code} body={r.text[:200]}")

        # ------------------------------------------------------------------ #
        print("\n== T6 预演结束即释放临时清单(句柄失效 + 仓库计数归 0) ==")
        r = await client.post("/rehearse", json={
            "pod": make_pod(50_000, marker="CLEANUP"), "cpu_limit_millicores": 500, "timeout_ms": 3000})
        ref = r.json()["steps"]["inject"]["manifest_ref"]
        r = await client.post("/callbacks/validate/cost-label", json={"manifest_ref": ref})
        check("T6 响应返回后该 ref 已释放 -> 直连回调 404", r.status_code == 404, f"status={r.status_code}")
        check("T6 仓库留存计数为 0", await store_count(client) == 0, f"count={await store_count(client)}")

        # ------------------------------------------------------------------ #
        print("\n== T7 同名 Pod 并发: 独立清单/句柄/总时限 ==")
        # 7a 三个同名 Pod 同时 CPU 超时(各自带不同大小的标记清单)
        n_conc = 3
        conc_pods = [
            make_pod(pad, name="same-name-concurrent", marker=f"CONC-TIMEOUT-{i}-{uuid.uuid4().hex[:8]}")
            for i, pad in enumerate((0, 60_000, 150_000))
        ]

        async def conc_timeout(idx: int, pod: dict) -> dict:
            t0 = time.monotonic()
            rr = await client.post("/rehearse", json={
                "pod": pod, "cpu_limit_millicores": 500, "timeout_ms": 600,
                "callback_behavior": {"cpu": {"delay_ms": 2000}}})
            return {"idx": idx, "wall": (time.monotonic() - t0) * 1000, "resp": rr.json()}

        t0 = time.monotonic()
        results = await asyncio.gather(*(conc_timeout(i, p) for i, p in enumerate(conc_pods)))
        wall_all = (time.monotonic() - t0) * 1000
        refs_conc = []
        for res in results:
            b = res["resp"]
            refs_conc.append(b["steps"]["inject"]["manifest_ref"])
            cs = b["steps"]["cpu"]
            check(f"T7a#{res['idx']} 同名并发 CPU 超时 -> 拒收",
                  b.get("accepted") is False
                  and any("cpu_validation_timeout" in x for x in b["reasons"])
                  and cs["status"] == "timeout",
                  json.dumps(b, ensure_ascii=False)[:400])
            check(f"T7a#{res['idx']} 按自身 600ms 时限返回(elapsed={b.get('elapsed_ms')}ms, wall={res['wall']:.0f}ms)",
                  b.get("timeout_ms") == 600 and res["wall"] < 1500, f"wall={res['wall']:.0f}")
            # 不同大小清单下, 并发中的紧凑回调字节仍恒定
            reqs = [b["steps"][s]["request_body_bytes"] for s in ("inject", "cost_label", "cpu")]
            check(f"T7a#{res['idx']} 并发回调请求字节仍为定长小值 {reqs}",
                  all(x < 512 for x in reqs), str(reqs))
        check("T7a 三个并发使用互不相同的 manifest_ref", len(set(refs_conc)) == n_conc, str(refs_conc))
        check("T7a 并发整体在 ~1.5s 内完成(而非 3x2s 串行)", wall_all < 1500, f"wall_all={wall_all:.0f}ms")
        check("T7a 响应刚返回时仓库计数为 0", await store_count(client) == 0, f"count={await store_count(client)}")
        print("  等待 2.5s 让迟到回调结束, 再确认无迟到写入残留 ...")
        await asyncio.sleep(2.5)
        check("T7a 迟到回包结束后仓库计数仍为 0(无重新留存/泄漏)",
              await store_count(client) == 0, f"count={await store_count(client)}")

        # 7b 同名但 CPU 结论相反的两个请求并发, 验证清单互不串用
        marker_x = f"ISOLATION-X-{uuid.uuid4().hex}"
        marker_y = f"ISOLATION-Y-{uuid.uuid4().hex}"
        pod_x = make_pod(5_000, name="same-name-concurrent", app_cpu="400m", marker=marker_x)
        pod_y = make_pod(5_000, name="same-name-concurrent", app_cpu="450m", marker=marker_y)

        async def conc_verdict(pod: dict, sidecar_cpu: int, limit: int) -> dict:
            rr = await client.post("/rehearse", json={
                "pod": pod, "cpu_limit_millicores": limit, "timeout_ms": 5000,
                "sidecar_cpu_request_millicores": sidecar_cpu})
            return rr.json()

        bx, by = await asyncio.gather(conc_verdict(pod_x, 100, 500), conc_verdict(pod_y, 100, 500))
        check("T7b X(400+100=500) 并发下通过", bx.get("accepted") is True, json.dumps(bx, ensure_ascii=False)[:400])
        check("T7b Y(450+100=550) 并发下拒收且合计 550",
              by.get("accepted") is False and by["steps"]["cpu"].get("total_cpu_millicores") == 550,
              json.dumps(by["steps"]["cpu"], ensure_ascii=False)[:300])
        fx = json.dumps(bx.get("final_manifest"), ensure_ascii=False)
        fy = json.dumps(by, ensure_ascii=False)
        check("T7b X 的完整清单只含 X 标记、不含 Y 标记",
              marker_x in fx and marker_y not in fx, "标记串用!")
        check("T7b Y 的拒收响应不携带 X 的清单标记", marker_x not in fy, "跨请求串用!")
        check("T7b X 最终清单容器 CPU 为 app 400 + sidecar 100",
              [c["resources"]["requests"]["cpu"] for c in bx["final_manifest"]["spec"]["containers"]] == ["400m", "100m"],
              str(bx["final_manifest"]["spec"]["containers"]))
        check("T7b 结束后仓库计数为 0", await store_count(client) == 0, f"count={await store_count(client)}")

        # ------------------------------------------------------------------ #
        print("\n== 汇总 ==")
        print(f"检查项 {checks_total}, 通过 {checks_total - checks_failed}, 失败 {checks_failed}")
        if failure_messages:
            print("\n失败明细:")
            for m in failure_messages:
                print(" -", m)
            return 1
        print("ALL SELF-CHECKS PASSED")
        return 0


if __name__ == "__main__":
    try:
        rc = asyncio.run(main())
    except Exception as exc:  # noqa: BLE001
        print(f"自测脚本异常: {type(exc).__name__}: {exc}")
        rc = 2
    sys.exit(rc)

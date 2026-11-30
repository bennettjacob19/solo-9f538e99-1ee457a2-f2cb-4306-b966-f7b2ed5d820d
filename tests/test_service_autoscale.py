"""Service 弹性伸缩端到端演练：真实 uvicorn 子进程 + HTTP 验证。

核对场景（单副本并发上限均为 2）：
1. 从零弹起：发试单 → 按模板自动建副本、自动触发原依赖探测、双就绪接单；
   每笔试单至多实发一次，可查接单 UID 与 HTTP 回执；无单时缩到零。
2. 派单不等待：就绪副本有余量立即派单，不等启动中的副本。
3. 缩容恢复：两副本各剩一笔慢单时触发缩容，再同时补两笔慢单，
   未退出且仍就绪的待回收副本恢复原 UID，在旧单结束前各接一笔。
4. 伸缩副本只接 Service 派单；单独登记的 Pod 照常接单。
5. 启动中副本计入副本总上限；排队+在途都计入需求。

运行：
    /tmp/deps-venv/bin/python3 -m pytest -s tests/test_service_autoscale.py
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
PORT = 8124
BASE = f"http://127.0.0.1:{PORT}"


@pytest.fixture(scope="session")
def server():
    env = os.environ | {
        "APP_BASE_URL": BASE,
        "MAX_PROBE_CONCURRENCY": "2",
        "PYTHONPATH": str(ROOT),
    }
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        for _ in range(100):
            try:
                httpx.get(f"{BASE}/healthz", timeout=1)
                break
            except Exception:
                if proc.poll() is not None:
                    raise RuntimeError(
                        "uvicorn 提前退出:\n" + proc.stdout.read())
                time.sleep(0.1)
        else:
            proc.terminate()
            raise RuntimeError("server did not start")
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.fixture(autouse=True)
def reset(server):
    httpx.post(f"{BASE}/admin/reset", timeout=5)
    yield


class Client:
    def __init__(self):
        self.c = httpx.Client(base_url=BASE, timeout=30)

    def cfg_dep(self, name, delay_ms=0, status=200):
        return self.c.post(f"/mock/deps/{name}/config",
                           json={"delay_ms": delay_ms, "status": status}).json()

    def create_service(self, name="web", limit=2, max_replicas=2,
                       deps=None, timeout=2.0, ready=True):
        body = {
            "name": name,
            "max_replicas": max_replicas,
            "max_concurrent_per_replica": limit,
            "template": {
                "dependencies": deps if deps is not None
                else [{"name": "redis"}],
                "timeout_seconds": timeout,
                "container_ready": ready,
            },
        }
        r = self.c.post("/services", json=body)
        assert r.status_code == 201, r.text
        return r.json()

    def service(self, name="web"):
        return self.c.get(f"/services/{name}").json()

    def submit(self, process_ms, count=1, name="web"):
        r = self.c.post(f"/services/{name}/orders",
                        json={"process_ms": process_ms, "count": count})
        assert r.status_code == 201, r.text
        return r.json()["orders"]

    def orders(self, name="web"):
        return self.c.get(f"/services/{name}/orders").json()

    def pods(self):
        return self.c.get("/pods").json()

    def rounds(self, name):
        return self.c.get("/rounds", params={"pod": name}).json()

    def reg(self, name, deps, timeout=2.0, ready=False):
        return self.c.post("/pods", json={
            "name": name, "dependencies": deps,
            "timeout_seconds": timeout, "container_ready": ready}).json()

    def probe(self, name):
        return self.c.post(f"/pods/{name}/probe").json()

    def biz(self, name):
        r = self.c.post(f"/pods/{name}/business")
        return r.status_code, (r.json() if r.content else None)


@pytest.fixture
def cl():
    return Client()


def wait_for(cond, timeout=10.0, interval=0.05, what=""):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        value = cond()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"wait_for 超时: {what}")


# --------------------------------------------------------------------------- #
def test_scale_from_zero_auto_probe_and_back_to_zero(cl):
    """从零弹起：自动建副本、自动探测、双就绪接单、至多实发一次、无单缩到零。"""
    cl.cfg_dep("redis", delay_ms=0, status=200)
    svc = cl.create_service()  # 单副本并发上限 2，副本总上限 2
    assert svc["desired_replicas"] == 0 and svc["replicas"] == []

    cl.submit(process_ms=300)
    # 无需手动探测：副本自动按模板启动并就绪
    svc = wait_for(
        lambda: (lambda s: s if s["replicas"]
                 and s["replicas"][0]["state"] == "READY" else None)(
            cl.service()),
        what="副本自动就绪")
    rep = svc["replicas"][0]
    assert rep["name"] == "web-r1"
    assert rep["container_ready"] is True and rep["gate"] == "OPEN"
    assert svc["desired_replicas"] == 1

    # 试单完成：接单 UID、HTTP 回执、实发次数可查
    order = wait_for(
        lambda: (lambda os: os[0] if os and os[0]["state"] == "DONE"
                 else None)(cl.orders()),
        what="试单完成")
    assert order["replica_name"] == "web-r1"
    assert order["serving_uid"] == rep["uid"]
    assert order["attempts"] == 1                      # 至多实发一次
    assert order["receipt"]["http_status"] == 200      # HTTP 回执
    assert order["receipt"]["body"]["process_ms"] == 300
    assert order["dispatched_at"] and order["finished_at"]

    # 自动触发的原依赖探测有档案且生效
    rounds = cl.rounds("web-r1")
    assert rounds and rounds[0]["applied"] is True
    assert rounds[0]["passed"] is True

    # 无单 → 缩到零：副本退出、Pod 删除
    svc = wait_for(
        lambda: (lambda s: s if s["replicas"][0]["state"] == "EXITED"
                 else None)(cl.service()),
        what="副本退出")
    assert svc["desired_replicas"] == 0
    assert svc["live_replicas"] == 0
    assert all(p["name"] != "web-r1" for p in cl.pods())
    print("\n[1] 从零弹起→自动探测→接单（实发一次、回执可查）→无单缩到零 ✔")


def test_dispatch_uses_ready_spare_without_waiting(cl):
    """就绪副本有余量就派单，无须等启动中的副本。"""
    cl.cfg_dep("redis", delay_ms=600, status=200)  # 探测慢，副本启动慢
    cl.create_service(max_replicas=3)
    cl.submit(process_ms=2000)  # o1：慢单撑起需求
    wait_for(
        lambda: (lambda s: s if s["replicas"]
                 and s["replicas"][0]["state"] == "READY" else None)(
            cl.service()),
        what="r1 就绪")

    # 需求 1 在途 + 2 排队 = 3 → 期望 2 → 新建 r2（STARTING，探测要 600ms）
    cl.submit(process_ms=2000, count=2)
    svc = cl.service()
    states = {r["name"]: r["state"] for r in svc["replicas"]}
    assert states == {"web-r1": "READY", "web-r2": "STARTING"}
    assert svc["demand"] == 3 and svc["desired_replicas"] == 2

    orders = cl.orders()
    # r1 有余量：o2 立即派给 r1，不等 r2 启动；r1 满（上限 2）后 o3 排队
    assert orders[1]["state"] == "DISPATCHED"
    assert orders[1]["replica_name"] == "web-r1"
    assert orders[2]["state"] == "QUEUED"

    # r2 就绪后 o3 派给 r2
    o3 = wait_for(
        lambda: (lambda os: os[2] if os[2]["state"] == "DISPATCHED"
                 else None)(cl.orders()),
        what="o3 派单")
    assert o3["replica_name"] == "web-r2"
    print("[2] 就绪副本有余量即派单，不等启动中的副本 ✔")


def test_scale_down_then_restore_original_uid(cl):
    """两副本各剩一笔慢单时触发缩容；同时补两笔慢单，
    未退出且仍就绪的待回收副本恢复原 UID，在旧单结束前各接一笔。"""
    cl.cfg_dep("redis", delay_ms=0, status=200)
    cl.create_service(max_replicas=2)  # 单副本并发上限 2，副本总上限 2

    # 两慢两快交替：两个副本最终各剩一笔慢单
    cl.submit(process_ms=2500)  # o1 慢
    cl.submit(process_ms=150)   # o2 快
    cl.submit(process_ms=150)   # o3 快
    cl.submit(process_ms=2500)  # o4 慢

    # 两个副本就绪且各接两笔（单副本并发上限 2）
    svc = wait_for(
        lambda: (lambda s: s
                 if len(s["replicas"]) == 2
                 and all(r["state"] == "READY" and r["inflight"] == 2
                         for r in s["replicas"]) else None)(cl.service()),
        what="两副本各接两笔")
    uid_by_name = {r["name"]: r["uid"] for r in svc["replicas"]}
    assert svc["demand"] == 4 and svc["desired_replicas"] == 2

    # 快单跑完 → 每副本各剩一笔慢单 → 需求 2 → 期望 1 → 一个副本转待回收
    svc = wait_for(
        lambda: (lambda s: s if any(r["state"] == "DRAINING"
                                    for r in s["replicas"]) else None)(
            cl.service()),
        what="出现待回收副本")
    draining = [r for r in svc["replicas"] if r["state"] == "DRAINING"]
    ready = [r for r in svc["replicas"] if r["state"] == "READY"]
    assert len(draining) == 1 and len(ready) == 1
    assert draining[0]["inflight"] == 1 and ready[0]["inflight"] == 1
    assert svc["demand"] == 2 and svc["desired_replicas"] == 1
    draining_uid = draining[0]["uid"]

    # 同时补两笔慢单 → 需求 4 → 期望 2 → 恢复待回收副本（原 UID）
    new_orders = cl.submit(process_ms=2500, count=2)
    # 派单与提交同步完成：响应里已可见接单情况
    assert all(o["state"] == "DISPATCHED" for o in new_orders)
    new_uids = sorted(o["serving_uid"] for o in new_orders)
    assert new_uids == sorted(uid_by_name.values())  # 两个原 UID 各接一笔
    assert draining_uid in new_uids                  # 待回收副本原 UID 接单

    svc = cl.service()
    assert svc["demand"] == 4 and svc["desired_replicas"] == 2
    live = [r for r in svc["replicas"] if r["state"] != "EXITED"]
    assert len(live) == 2  # 没有新建第三副本：待回收副本计入副本总上限
    restored = next(r for r in live if r["uid"] == draining_uid)
    assert restored["state"] == "READY" and restored["restore_count"] == 1
    assert all(r["inflight"] == 2 for r in live)

    # 新单是在旧慢单结束前接的：旧慢单仍在途
    orders = cl.orders()
    old_slow = [o for o in orders[:4] if o["process_ms"] == 2500]
    assert len(old_slow) == 2
    assert all(o["state"] == "DISPATCHED" for o in old_slow)
    for o in orders[4:]:
        assert o["dispatched_at"] is not None

    # 全部跑完：每笔恰好实发一次、回执 200；随后无单缩到零
    final = wait_for(
        lambda: (lambda os: os if all(o["state"] == "DONE" for o in os)
                 else None)(cl.orders()),
        timeout=15, what="全部试单完成")
    assert all(o["attempts"] == 1 for o in final)
    assert all(o["receipt"]["http_status"] == 200 for o in final)
    wait_for(
        lambda: (lambda s: s if all(r["state"] == "EXITED"
                                    for r in s["replicas"]) else None)(
            cl.service()),
        what="全部副本退出")
    assert all(p["name"] not in uid_by_name for p in cl.pods())
    print("[3] 缩容→补单→待回收副本恢复原 UID，旧单结束前各接一笔 ✔")


def test_managed_replica_only_takes_service_orders(cl):
    """伸缩副本只接 Service 派单；单独登记的 Pod 照常接单。"""
    cl.cfg_dep("redis", delay_ms=0, status=200)
    cl.create_service()
    cl.submit(process_ms=800)
    svc = wait_for(
        lambda: (lambda s: s if s["replicas"] else None)(cl.service()),
        what="副本创建")
    pod_name = svc["replicas"][0]["name"]

    # 直接对伸缩副本试发业务请求 → 409 拒收
    code, body = cl.biz(pod_name)
    assert code == 409
    assert "Service" in str(body) and "派单" in str(body)

    # 单独登记的 Pod 照常走双就绪判定并接单
    cl.reg("solo", [], timeout=1.0, ready=True)
    cl.probe("solo")
    code, body = cl.biz("solo")
    assert code == 200 and body["serving_uid"]
    print("[4] 伸缩副本只接 Service 派单，单独登记 Pod 照常接单 ✔")


def test_starting_replicas_count_toward_total_cap(cl):
    """启动中副本计入副本总上限；排队+在途都计入需求；单副本并发上限 2。"""
    cl.cfg_dep("redis", delay_ms=700, status=200)  # 探测慢，副本停在启动中
    cl.create_service(max_replicas=2)
    cl.submit(process_ms=3000, count=4)  # 需求 4 → 期望 2
    svc = cl.service()
    assert svc["desired_replicas"] == 2
    assert len(svc["replicas"]) == 2
    assert all(r["state"] == "STARTING" for r in svc["replicas"])
    assert svc["queued"] == 4  # 未双就绪不派单

    # 再补 4 笔：需求 8 → ceil(8/2)=4，但副本总上限 2（启动中也计入）→ 不新建
    cl.submit(process_ms=3000, count=4)
    svc = cl.service()
    assert svc["demand"] == 8 and svc["desired_replicas"] == 2
    assert len(svc["replicas"]) == 2

    # 就绪后每副本在途不超过单副本并发上限 2，其余继续排队
    svc = wait_for(
        lambda: (lambda s: s
                 if all(r["state"] == "READY" and r["inflight"] == 2
                        for r in s["replicas"]) else None)(cl.service()),
        what="两副本就绪并接满")
    assert svc["queued"] == 4 and svc["inflight"] == 4
    print("[5] 启动中副本计入总上限；需求=排队+在途；单副本并发上限 2 ✔")

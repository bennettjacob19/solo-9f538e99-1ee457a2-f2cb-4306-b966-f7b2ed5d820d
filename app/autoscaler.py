"""Service 弹性伸缩控制器。

核心语义：

- 需求 = 排队中的试单 + 实发未结束的试单；
  期望副本数 = ceil(需求 / 单副本并发上限)，最多取副本总上限，无单时为 0。
- 启动中（STARTING）与待回收（DRAINING）的副本都计入副本总上限。
- 新副本按 Pod 模板登记，并自动触发一轮原有的依赖探测；
  容器与 gate 双就绪（READY）才接单。
- 派单不等待：任何就绪副本有余量即派单，排队单不为启动中的副本空等。
- 缩容：多余副本转 DRAINING（先停收新单），在途请求跑完才退出（删除 Pod）。
- 需求回升：未退出且仍就绪的 DRAINING 副本恢复原 UID 直接接单，
  有空位即可接新单；恢复不够且未达总上限时才新建副本。
- 每笔试单至多实发一次：QUEUED→DISPATCHED 只发生一次，失败不重试。
- 伸缩副本只接 Service 派单（/pods/{name}/business 对其拒收）。

调和（reconcile）全程同步执行、只在事件循环内被调用，状态变更与任务
调度之间没有 await，因此不需要额外的异步锁。
"""
from __future__ import annotations

import asyncio
import time
from typing import Awaitable, Callable

import httpx

from .models import (
    GateStatus,
    Order,
    OrderState,
    Pod,
    Replica,
    ReplicaState,
    Service,
    ServiceCreateRequest,
    now_ts,
)
from .store import Store


class ServiceManager:
    def __init__(self, store: Store, base_url: str,
                 probe_trigger: Callable[[str], Awaitable[None]]):
        self.store = store
        self.base_url = base_url.rstrip("/")
        # 回调：按 Pod 名触发一轮原有的依赖探测（main._run_round）
        self.probe_trigger = probe_trigger

    # ------------------------------------------------------------------ #
    # 配置与查询
    # ------------------------------------------------------------------ #
    def create_service(self, body: ServiceCreateRequest) -> Service:
        svc = Service(
            name=body.name,
            template=body.template,
            max_replicas=body.max_replicas,
            max_concurrent_per_replica=body.max_concurrent_per_replica,
        )
        with self.store.lock:
            self.store.services[svc.name] = svc
        return svc

    def _replica_ready(self, replica: Replica) -> bool:
        """容器与 gate 双就绪才可接单。"""
        pod = self.store.pods.get(replica.name)
        return (pod is not None and pod.container_ready
                and pod.gate == GateStatus.OPEN)

    # ------------------------------------------------------------------ #
    # 试单入口
    # ------------------------------------------------------------------ #
    def submit_orders(self, service: Service, process_ms: int,
                      count: int) -> list[Order]:
        orders = []
        with self.store.lock:
            for _ in range(count):
                order = Order(self.store.next_order_id(),
                              service.name, process_ms)
                service.orders.append(order)
                orders.append(order)
        self.reconcile(service)
        return orders

    # ------------------------------------------------------------------ #
    # 调和：算需求 → 伸缩 → 退出 → 派单
    # ------------------------------------------------------------------ #
    def reconcile(self, service: Service) -> None:
        with self.store.lock:
            demand = len(service.queued_orders()) + len(service.inflight_orders())
            limit = service.max_concurrent_per_replica
            desired = (0 if demand == 0
                       else min(service.max_replicas, -(-demand // limit)))
            service.last_demand = demand
            service.last_desired = desired

            active = [r for r in service.replicas
                      if r.state in (ReplicaState.STARTING, ReplicaState.READY)]
            draining = [r for r in service.replicas
                        if r.state == ReplicaState.DRAINING]

            if desired > len(active):
                need = desired - len(active)
                # 需求回升：优先恢复未退出且仍就绪的待回收副本（原 UID 接单）
                for r in sorted(draining, key=lambda x: x.seq):
                    if need == 0:
                        break
                    if self._replica_ready(r):
                        r.state = ReplicaState.READY
                        r.restore_count += 1
                        r.drained_at = None
                        need -= 1
                # 启动中 + 待回收副本都计入副本总上限
                total = len(active) + len(draining)
                create = min(need, service.max_replicas - total)
                for _ in range(max(0, create)):
                    self._create_replica_locked(service)
            elif desired < len(active):
                excess = len(active) - desired
                # 先回收在途少的；并列时回收较新的副本
                victims = sorted(
                    active,
                    key=lambda r: (service.replica_inflight(r.name), -r.seq),
                )[:excess]
                for r in victims:
                    r.state = ReplicaState.DRAINING  # 先停收新单
                    r.drained_at = now_ts()

            # 待回收副本在途跑完才退出（删除对应 Pod）
            for r in service.replicas:
                if (r.state == ReplicaState.DRAINING
                        and service.replica_inflight(r.name) == 0):
                    r.state = ReplicaState.EXITED
                    r.exited_at = now_ts()
                    self.store.pods.pop(r.name, None)

            self._dispatch_locked(service)

    def _dispatch_locked(self, service: Service) -> None:
        """就绪副本有余量就派单，无须等其他副本启动；FIFO。"""
        limit = service.max_concurrent_per_replica
        for order in service.queued_orders():
            candidates = [
                r for r in service.replicas
                if r.state == ReplicaState.READY
                and service.replica_inflight(r.name) < limit
                and self._replica_ready(r)
            ]
            if not candidates:
                break
            # 在途最少者优先，并列按创建顺序
            candidates.sort(key=lambda r: (service.replica_inflight(r.name),
                                           r.seq))
            replica = candidates[0]
            order.state = OrderState.DISPATCHED
            order.replica_name = replica.name
            order.serving_uid = replica.uid  # 实际接单的（原）UID
            order.attempts += 1              # 唯一的实发
            order.dispatched_at = now_ts()
            asyncio.get_running_loop().create_task(
                self._run_order(service, order))

    # ------------------------------------------------------------------ #
    # 副本生命周期
    # ------------------------------------------------------------------ #
    def _create_replica_locked(self, service: Service) -> Replica:
        service.replica_seq += 1
        seq = service.replica_seq
        name = f"{service.name}-r{seq}"
        tpl = service.template
        pod = Pod(
            name=name,
            dependencies=list(tpl.dependencies),
            timeout_seconds=tpl.timeout_seconds,
            container_ready=tpl.container_ready,
            managed_by=service.name,  # 伸缩副本：只接 Service 派单
        )
        self.store.pods[name] = pod
        replica = Replica(seq=seq, name=name, uid=pod.uid)
        service.replicas.append(replica)
        # 新副本按模板启动后，自动触发一轮原有的依赖探测
        asyncio.get_running_loop().create_task(
            self._probe_then_ready(service, pod))
        return replica

    async def _probe_then_ready(self, service: Service, pod: Pod) -> None:
        try:
            # reset 后同名新 Pod 不是本任务的目标，不为它探测
            if self.store.pods.get(pod.name) is pod:
                await self.probe_trigger(pod.name)
        except Exception:
            pass  # 探测异常不致死；可手动 POST /pods/{name}/probe 重探
        finally:
            # 只有本任务所属的 Service 仍是当前注册对象时才调和，
            # 避免 reset 前的在途任务污染 reset 后的同名新 Service
            if self.store.get_service(service.name) is service:
                self.on_pod_readiness_changed(pod.name)

    def on_pod_readiness_changed(self, pod_name: str) -> None:
        """探测结束或容器就绪状态变化后回调：STARTING→READY 并重新派单。"""
        pod = self.store.get_pod(pod_name)
        if pod is None or not pod.managed_by:
            return
        service = self.store.get_service(pod.managed_by)
        if service is None:
            return
        replica = next((r for r in service.replicas if r.name == pod_name),
                       None)
        if (replica is not None
                and replica.state == ReplicaState.STARTING
                and self._replica_ready(replica)):
            replica.state = ReplicaState.READY
            replica.ready_at = now_ts()
        self.reconcile(service)

    # ------------------------------------------------------------------ #
    # 试单实发（至多一次）
    # ------------------------------------------------------------------ #
    async def _run_order(self, service: Service, order: Order) -> None:
        # order 对象在派单时捕获，实发至多一次；reset 前的在途任务
        # 完成时只改写已失效的旧对象，不触碰 reset 后的同名新 Service
        start = time.monotonic()
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.post(
                    f"{self.base_url}/mock/business",
                    json={"process_ms": order.process_ms},
                )
            try:
                body = resp.json()
            except Exception:
                body = resp.text
            order.receipt = {
                "http_status": resp.status_code,
                "body": body,
                "elapsed_ms": round((time.monotonic() - start) * 1000, 3),
            }
            order.state = (OrderState.DONE
                           if 200 <= resp.status_code < 300
                           else OrderState.FAILED)
        except Exception as exc:  # 连接错误等；不重试
            order.receipt = {
                "http_status": None,
                "error": f"{type(exc).__name__}: {exc}",
                "elapsed_ms": round((time.monotonic() - start) * 1000, 3),
            }
            order.state = OrderState.FAILED
        order.finished_at = now_ts()
        if self.store.get_service(service.name) is service:
            self.reconcile(service)  # 在途减少 → 可能触发缩容/退出/派单

    # ------------------------------------------------------------------ #
    # 展示
    # ------------------------------------------------------------------ #
    def service_to_dict(self, service: Service) -> dict:
        limit = service.max_concurrent_per_replica
        replicas = []
        for r in service.replicas:
            pod = self.store.pods.get(r.name)
            inflight = service.replica_inflight(r.name)
            replicas.append({
                "seq": r.seq,
                "name": r.name,
                "uid": r.uid,
                "state": r.state.value,
                "inflight": inflight,
                "spare_capacity": (max(0, limit - inflight)
                                   if r.state == ReplicaState.READY else 0),
                "container_ready": pod.container_ready if pod else None,
                "gate": pod.gate.value if pod else None,
                "acceptable": (r.state == ReplicaState.READY
                               and self._replica_ready(r)),
                "restore_count": r.restore_count,
                "created_at": r.created_at,
                "ready_at": r.ready_at,
                "drained_at": r.drained_at,
                "exited_at": r.exited_at,
            })
        return {
            "name": service.name,
            "max_replicas": service.max_replicas,
            "max_concurrent_per_replica": limit,
            "template": service.template.model_dump(),
            "demand": service.last_demand,
            "desired_replicas": service.last_desired,
            "queued": len(service.queued_orders()),
            "inflight": len(service.inflight_orders()),
            "live_replicas": sum(1 for r in service.replicas
                                 if r.state != ReplicaState.EXITED),
            "replicas": replicas,
            "created_at": service.created_at,
        }

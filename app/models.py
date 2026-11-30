"""内存数据模型与请求/响应结构。

所有状态只保存在进程内存中，重启即清空，符合本地演练定位。
"""
from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


def now_ts() -> float:
    """墙钟时间戳，仅用于展示。"""
    return time.time()


def new_uid() -> str:
    return uuid.uuid4().hex


class GateStatus(str, Enum):
    PENDING = "PENDING"  # 从未探测
    OPEN = "OPEN"        # 最近一轮（当前 UID）全部依赖在时限内通过
    CLOSED = "CLOSED"    # 最近一轮存在失败/超时


class DepState(str, Enum):
    PENDING = "PENDING"
    OK = "OK"
    TIMEOUT = "TIMEOUT"
    UNEXPECTED_STATUS = "UNEXPECTED_STATUS"
    ERROR = "ERROR"


# --------------------------------------------------------------------------- #
# 依赖描述
# --------------------------------------------------------------------------- #
class DepSpec(BaseModel):
    name: str = Field(..., min_length=1, description="依赖名称，对应 /mock/deps/{name}")
    url: Optional[str] = Field(
        None, description="完整 URL；留空时使用本服务的 /mock/deps/{name}"
    )
    method: str = Field("GET", description="HTTP 方法")
    expect_status: int = Field(200, description="判定通过的 HTTP 状态码")
    timeout_seconds: Optional[float] = Field(
        None, gt=0, description="单依赖等待时限；留空使用 Pod 级时限"
    )

    def resolved_url(self) -> str:
        return self.url or f"/mock/deps/{self.name}"

    def key(self) -> str:
        """同一端点（方法+URL）的归并键。"""
        return f"{self.method.upper()} {self.resolved_url()}"


# --------------------------------------------------------------------------- #
# Pod / 轮次 / 发包记录
# --------------------------------------------------------------------------- #
class Pod:
    def __init__(self, name: str, dependencies: list[DepSpec],
                 timeout_seconds: float, container_ready: bool,
                 uid: Optional[str] = None,
                 managed_by: Optional[str] = None):
        self.name = name
        self.uid = uid or new_uid()
        self.dependencies = dependencies
        self.timeout_seconds = timeout_seconds
        self.container_ready = container_ready
        self.gate: GateStatus = GateStatus.PENDING
        self.current_round_id: Optional[int] = None
        self.registered_at = now_ts()
        self.updated_at = now_ts()
        # 历史 UID 档案（同名替换产生）
        self.history: list[dict] = []
        # 非空表示这是 Service 的伸缩副本：只接 Service 派单
        self.managed_by = managed_by

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "uid": self.uid,
            "container_ready": self.container_ready,
            "gate": self.gate.value,
            "current_round_id": self.current_round_id,
            "timeout_seconds": self.timeout_seconds,
            "dependencies": [d.model_dump() for d in self.dependencies],
            "managed_by": self.managed_by,
            "registered_at": self.registered_at,
            "updated_at": self.updated_at,
            "history": self.history,
        }


class DepResult:
    def __init__(self, name: str, key: str, state: DepState,
                 elapsed_ms: float, http_status: Optional[int] = None,
                 detail: str = "", timeout_seconds: float = 0.0):
        self.name = name
        self.key = key
        self.state = state
        self.elapsed_ms = round(elapsed_ms, 3)
        self.http_status = http_status
        self.detail = detail
        self.timeout_seconds = timeout_seconds

    def to_dict(self) -> dict:
        return self.__dict__ | {"state": self.state.value}


class Round:
    """一轮探测的不可变档案。"""

    def __init__(self, round_id: int, pod_name: str, pod_uid: str,
                 timeout_seconds: float):
        self.id = round_id
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.timeout_seconds = timeout_seconds
        self.started_at = now_ts()
        self.deadline = self.started_at + timeout_seconds
        self.dep_results: list[DepResult] = []
        self.passed = False
        self.gate_after: Optional[GateStatus] = None
        # 轮次结束时该 UID 是否仍为当前 UID；旧轮结果不得改写当前条件
        self.applied = False
        self.note = ""
        self.finished_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "pod_name": self.pod_name,
            "pod_uid": self.pod_uid,
            "timeout_seconds": self.timeout_seconds,
            "started_at": self.started_at,
            "deadline": self.deadline,
            "finished_at": self.finished_at,
            "duration_ms": round((self.finished_at - self.started_at) * 1000, 3)
            if self.finished_at else None,
            "dep_results": [r.to_dict() for r in self.dep_results],
            "passed": self.passed,
            "gate_after": self.gate_after.value if self.gate_after else None,
            "applied": self.applied,
            "note": self.note,
        }


class Waiter:
    """一次实发请求的等待者（某个 Pod 的某一轮）。"""

    def __init__(self, pod_name: str, pod_uid: str, round_id: int,
                 dep_name: str, timeout_seconds: float):
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.round_id = round_id
        self.dep_name = dep_name
        self.timeout_seconds = timeout_seconds

    def to_dict(self) -> dict:
        return self.__dict__


class ProbeRecord:
    """一次实际发出的 HTTP 探测包；被归并的等待不会产生新记录。"""

    def __init__(self, seq: int, key: str, method: str, url: str,
                 first_waiter: Waiter):
        self.seq = seq
        self.key = key
        self.method = method
        self.url = url
        self.created_at = now_ts()  # 入队（登记记录）时间
        self.started_at: Optional[float] = None  # 拿到并发名额、真正发包的时间
        self.finished_at: Optional[float] = None
        self.elapsed_ms: Optional[float] = None
        self.http_status: Optional[int] = None
        self.error: Optional[str] = None
        self.waiters: list[Waiter] = [first_waiter]
        self.coalesced = False  # 是否有后来的等待者搭车

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "key": self.key,
            "method": self.method,
            "url": self.url,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "wait_before_send_ms": round((self.started_at - self.created_at) * 1000, 3)
            if self.started_at else None,
            "elapsed_ms": self.elapsed_ms,
            "http_status": self.http_status,
            "error": self.error,
            "coalesced": self.coalesced,
            "waiter_count": len(self.waiters),
            "waiters": [w.to_dict() for w in self.waiters],
        }


class BusinessRecord:
    def __init__(self, seq: int, pod_name: str, pod_uid: str,
                 accepted: bool, detail: str, elapsed_ms: float):
        self.seq = seq
        self.pod_name = pod_name
        self.pod_uid = pod_uid
        self.accepted = accepted
        self.detail = detail
        self.elapsed_ms = round(elapsed_ms, 3)
        self.at = now_ts()

    def to_dict(self) -> dict:
        return self.__dict__


# --------------------------------------------------------------------------- #
# API 请求体
# --------------------------------------------------------------------------- #
class PodRegisterRequest(BaseModel):
    name: str = Field(..., min_length=1)
    dependencies: list[DepSpec] = Field(default_factory=list)
    timeout_seconds: float = Field(2.0, gt=0, description="本轮探测等待时限")
    container_ready: bool = False
    uid: Optional[str] = Field(None, description="可选，外部指定 UID")


class ContainerReadyRequest(BaseModel):
    ready: bool


class DepMockConfigRequest(BaseModel):
    delay_ms: int = Field(0, ge=0, description="响应前固定延迟")
    status: int = Field(200, ge=100, le=599, description="返回的 HTTP 状态码")


class ProbeRequest(BaseModel):
    pass


# --------------------------------------------------------------------------- #
# Service 弹性伸缩：Pod 模板 + 副本 + 试单
# --------------------------------------------------------------------------- #
class PodTemplate(BaseModel):
    """Service 新副本的启动模板（与手动登记 Pod 相同的字段）。"""
    dependencies: list[DepSpec] = Field(default_factory=list)
    timeout_seconds: float = Field(2.0, gt=0, description="本轮探测等待时限")
    container_ready: bool = Field(True, description="新副本的容器就绪状态")


class ServiceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1)
    max_replicas: int = Field(..., ge=1, le=100,
                              description="副本总上限（启动中与待回收副本都计入）")
    max_concurrent_per_replica: int = Field(
        ..., ge=1, le=1000, description="单副本并发上限（同时在途的试单数）")
    template: PodTemplate = Field(default_factory=PodTemplate)


class OrderSubmitRequest(BaseModel):
    process_ms: int = Field(100, ge=0, le=60000,
                            description="模拟后端处理时长（毫秒）")
    count: int = Field(1, ge=1, le=200, description="本次提交的试单笔数")


class WorkMockRequest(BaseModel):
    process_ms: int = Field(10, ge=0, le=60000,
                            description="模拟后端处理时长（毫秒）")


class ReplicaState(str, Enum):
    STARTING = "STARTING"    # 已按模板创建，探测/就绪未完成；计入副本总上限
    READY = "READY"          # 容器与 gate 双就绪，可接单
    DRAINING = "DRAINING"    # 待回收：停收新单，在途跑完才退出；计入副本总上限
    EXITED = "EXITED"        # 已退出（Pod 已删除），仅留档案


class OrderState(str, Enum):
    QUEUED = "QUEUED"          # 排队中（计入需求）
    DISPATCHED = "DISPATCHED"  # 已实发、未结束（计入需求）
    DONE = "DONE"
    FAILED = "FAILED"


class Replica:
    """Service 管理的一个伸缩副本，与 store.pods 中的同名 Pod 一一对应。"""

    def __init__(self, seq: int, name: str, uid: str):
        self.seq = seq
        self.name = name
        self.uid = uid  # 副本存续期间 UID 不变；恢复接单时沿用原 UID
        self.state: ReplicaState = ReplicaState.STARTING
        self.created_at = now_ts()
        self.ready_at: Optional[float] = None
        self.drained_at: Optional[float] = None
        self.exited_at: Optional[float] = None
        self.restore_count = 0  # 待回收中被恢复接单的次数


class Order:
    """一笔试单。QUEUED→DISPATCHED 只发生一次，实发至多一次，不重试。"""

    def __init__(self, order_id: int, service: str, process_ms: int):
        self.id = order_id
        self.service = service
        self.process_ms = process_ms
        self.state: OrderState = OrderState.QUEUED
        self.replica_name: Optional[str] = None
        self.serving_uid: Optional[str] = None  # 实际接单的副本 UID
        self.attempts = 0  # 实发次数，至多 1
        self.receipt: Optional[dict] = None  # HTTP 回执
        self.queued_at = now_ts()
        self.dispatched_at: Optional[float] = None
        self.finished_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "service": self.service,
            "process_ms": self.process_ms,
            "state": self.state.value,
            "replica_name": self.replica_name,
            "serving_uid": self.serving_uid,
            "attempts": self.attempts,
            "receipt": self.receipt,
            "queued_at": self.queued_at,
            "dispatched_at": self.dispatched_at,
            "finished_at": self.finished_at,
        }


class Service:
    """一份 Pod 模板 + 单副本并发上限 + 副本总上限的弹性伸缩配置。"""

    def __init__(self, name: str, template: PodTemplate,
                 max_replicas: int, max_concurrent_per_replica: int):
        self.name = name
        self.template = template
        self.max_replicas = max_replicas
        self.max_concurrent_per_replica = max_concurrent_per_replica
        self.replicas: list[Replica] = []
        self.orders: list[Order] = []
        self.replica_seq = 0
        self.last_demand = 0
        self.last_desired = 0
        self.created_at = now_ts()

    def queued_orders(self) -> list[Order]:
        return [o for o in self.orders if o.state == OrderState.QUEUED]

    def inflight_orders(self) -> list[Order]:
        return [o for o in self.orders if o.state == OrderState.DISPATCHED]

    def replica_inflight(self, replica_name: str) -> int:
        return sum(1 for o in self.orders
                   if o.state == OrderState.DISPATCHED
                   and o.replica_name == replica_name)

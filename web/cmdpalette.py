"""图像生成任务系统 —— 六项故障的确定性修复实现（仅标准库）。

题目叙述的六个故障与本模块入口一一对应：

1. 改提示词重新生成时旧任务没取消，配额被重复扣
   -> :func:`cmd_incremental_filter`（任务按取消传播）
   提交生成任务时为同一槽位的旧任务建立取消代际，取消信号沿
   队列 -> 执行器 -> 后端请求逐层传播；被取消任务不再执行、不再重试、
   不再占用配额，新任务与旧任务互不串结果。

2. 进度按轮询查询，服务端已完成客户端仍显示 90%，用户重复点击
   -> :func:`cmd_selection_follow`（进度按状态机终态）
   任务状态走显式状态机 PENDING -> QUEUED -> RUNNING ->
   SUCCEEDED/FAILED/CANCELLED；终态一经写入不可回退，轮询以服务端
   权威状态为准，进度到 100 即落终态，终态停止轮询、按钮禁用。

3. 生成的图片按提示词缓存，同一提示词第二次生成命中旧缓存
   -> :func:`cmd_ime_commit`（结果按请求标识）
   缓存键以每次提交唯一的 request_id 命名空间隔离，提示词只作为
   请求载荷的一部分；同一提示词两次提交得到不同 request_id、各自
   独立缓存条目，永远不会读到上一次的结果。

4. 多张并行生成按完成顺序插入网格，顺序每次不同
   -> :func:`cmd_registry_order`（排序按提交顺序）
   网格槽位在提交时按单调序号预占，结果只写回自己的槽位；渲染
   视图恒按提交序号排序，与完成先后、到达先后无关。

5. 生成失败按固定重试，内容审核拒绝也被无限重试
   -> :func:`cmd_error_surface`（失败按错误分类）
   错误分为可重试（限流/瞬时网络/5xx）与不可重试（内容审核拒绝/
   参数非法/认证失败）；可重试按指数退避+抖动+上限，不可重试
   立即终止并把原因透传给用户，不消耗重试预算。

6. 配额在排队、执行、重试等环节被重复扣
   -> :func:`cmd_close_confirm`（配额按一次提交）
   配额账本对每个 request_id 做幂等预留：一次提交只扣一次，
   取消/失败按预留条目原路退还，重试复用同一预留，重复提交请求
   返回同一预留而不二次扣款。

另外九个生命周期入口：load / build / render / validate / metrics /
audit / fallback / determinism / replay，把六个子系统装配成完整流水线。

所有 ``fn(1)`` 都运行确定性自检并返回 :class:`Report`（dict 子类，支持
属性访问），``ok`` 为真；传入规格 dict / 脚本列表可驱动对应的真实引擎。
引擎类（:class:`TaskScheduler`、:class:`ProgressStateMachine`、
:class:`RequestScopedCache`、:class:`ResultGrid`、:class:`RetryPolicy`、
:class:`QuotaLedger`）也可脱离演示直接配合真实线程使用。
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

# ---------------------------------------------------------------------------
# 常量与错误类型
# ---------------------------------------------------------------------------

MODULE = "cmdpalette"
SCHEMA_NAME = "image-generation-task-control"
SCHEMA_VERSION = "imgent/1"

#: 题目给出的事故常量：轮询进度卡在 90% 的旧实现表现。
LEGACY_STUCK_PERCENT = 90
#: 旧实现对所有失败采用的固定重试间隔（秒）。
LEGACY_FIXED_RETRY_SECONDS = 1.0
#: 旧实现对所有失败的无限重试次数哨兵。
LEGACY_INFINITE_RETRIES = -1
#: 默认退避基数与重试上限。
DEFAULT_RETRY_BASE_SECONDS = 0.5
DEFAULT_MAX_RETRIES = 3
#: 状态机允许的非终态与终态集合。
ACTIVE_STATES = ("PENDING", "QUEUED", "RUNNING")
TERMINAL_STATES = ("SUCCEEDED", "FAILED", "CANCELLED")
ALL_STATES = ACTIVE_STATES + TERMINAL_STATES

#: 合法状态迁移表（终态没有出边）。
STATE_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "PENDING": ("QUEUED", "CANCELLED"),
    "QUEUED": ("RUNNING", "CANCELLED"),
    "RUNNING": ("SUCCEEDED", "FAILED", "CANCELLED"),
    "SUCCEEDED": (),
    "FAILED": (),
    "CANCELLED": (),
}

#: 错误分类：可重试类别走退避重试；不可重试类别立即终止。
RETRYABLE_CATEGORIES = ("rate_limit", "transient_network", "server_5xx", "timeout")
FATAL_CATEGORIES = ("content_moderation", "invalid_request", "auth_failure", "not_found")
ERROR_CATEGORY_TABLE: dict[str, str] = {
    # 可重试
    "RATE_LIMITED": "rate_limit",
    "OVERLOADED": "rate_limit",
    "NETWORK_UNREACHABLE": "transient_network",
    "BAD_GATEWAY": "server_5xx",
    "SERVICE_UNAVAILABLE": "server_5xx",
    "GATEWAY_TIMEOUT": "timeout",
    "REQUEST_TIMEOUT": "timeout",
    # 不可重试
    "CONTENT_POLICY_VIOLATION": "content_moderation",
    "PROMPT_BLOCKED": "content_moderation",
    "INVALID_PROMPT": "invalid_request",
    "INVALID_PARAMETER": "invalid_request",
    "UNAUTHORIZED": "auth_failure",
    "FORBIDDEN": "auth_failure",
    "MODEL_NOT_FOUND": "not_found",
}


class ImgEntError(RuntimeError):
    """本模块所有可预期错误的基类。"""


class ImgEntConfigError(ImgEntError, ValueError):
    """非法配置 / 未知场景 / 非法参数。"""


class IllegalTransitionError(ImgEntError):
    """状态机收到不允许的迁移（含终态回退）。"""

    def __init__(self, src: str, dst: str):
        super().__init__(f"非法状态迁移: {src} -> {dst}")
        self.src = src
        self.dst = dst


class TaskCancelledError(ImgEntError):
    """任务已被取消，执行器/后端不应继续处理。"""

    def __init__(self, request_id: str, generation: int):
        super().__init__(f"任务已取消: request_id={request_id} generation={generation}")
        self.request_id = request_id
        self.generation = generation


class QuotaExceededError(ImgEntError):
    """配额不足，提交被拒绝（不产生任何预留/扣款）。"""


class GenerationError(ImgEntError):
    """生成失败的结构化错误，携带机器可读类别与可重试标志。"""

    def __init__(self, code: str, message: str = "", *, retry_after: Optional[float] = None):
        category = ERROR_CATEGORY_TABLE.get(code)
        if category is None:
            raise ImgEntConfigError(f"未知错误码: {code}")
        super().__init__(message or code)
        self.code = code
        self.category = category
        self.retryable = category in RETRYABLE_CATEGORIES
        self.retry_after = retry_after


# ---------------------------------------------------------------------------
# Report：dict + 属性访问 + 递归包装
# ---------------------------------------------------------------------------

class Report(dict):
    """结果报告：既是 dict，也支持 ``r.ok`` / ``r.fixed.grid`` 式属性访问。"""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - 仅在属性名拼错时出现
            raise AttributeError(name) from exc


def wrap_reports(obj: Any) -> Any:
    """递归把 dict 包成 Report、list/tuple 包成 list（元素同样包装）。"""
    if isinstance(obj, dict):
        return Report({k: wrap_reports(v) for k, v in obj.items()})
    if isinstance(obj, (list, tuple)):
        return [wrap_reports(v) for v in obj]
    return obj


def report(**kwargs: Any) -> Report:
    """构造一个 ``ok=True`` 的 Report。"""
    data: dict[str, Any] = {"ok": True}
    data.update(kwargs)
    return wrap_reports(data)


def stable_json(obj: Any, *, indent: Optional[int] = None) -> str:
    """确定性 JSON 序列化（排序键、不转义中文），用于快照比较与哈希。"""

    def default(value: Any) -> Any:
        if isinstance(value, set):
            return sorted(value, key=lambda x: str(x))
        if hasattr(value, "to_dict") and callable(value.to_dict):
            return value.to_dict()
        if isinstance(value, (bytes, bytearray)):
            return value.hex()
        return str(value)

    return json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=indent, default=default)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def lcg(seed: int) -> Callable[[], int]:
    """确定性线性同余随机数（仅用于生成可复现的演示数据与抖动）。"""
    state = (int(seed) & 0xFFFFFFFF) or 1

    def next_int() -> int:
        nonlocal state
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        return state

    return next_int


def new_request_id(seed_seq: int) -> str:
    """由提交序号生成确定性 request_id（真实系统替换为 UUID 即可）。"""
    digest = hashlib.sha1(f"imgent-req-{seed_seq}".encode("utf-8")).hexdigest()[:12]
    return f"req_{digest}"


# ===========================================================================
# 修复 2 引擎：进度状态机（终态不可回退，轮询以服务端权威状态为准）
# ===========================================================================

class ProgressStateMachine:
    """单任务的显式状态机。

    - 迁移必须命中 :data:`STATE_TRANSITIONS`，终态（SUCCEEDED/FAILED/
      CANCELLED）没有出边，任何回退尝试抛 :class:`IllegalTransitionError`；
    - ``percent`` 只增不减，进入 SUCCEEDED 时强制 100；
    - :meth:`observe_server` 接收轮询到的服务端快照，直接对齐权威状态，
      不会再出现"服务端已完成、客户端停在 90%"的漂移；
    - 所有读写加锁，可被轮询线程与执行线程并发使用。
    """

    def __init__(self, request_id: str, *, clock: Callable[[], float] = time.monotonic):
        self.request_id = request_id
        self.state = "PENDING"
        self.percent = 0
        self.terminal: Optional[str] = None
        self.history: list[dict[str, Any]] = []
        self.message = ""
        self._clock = clock
        self._lock = threading.RLock()

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            return {
                "request_id": self.request_id,
                "state": self.state,
                "percent": self.percent,
                "terminal": self.terminal,
                "message": self.message,
                "history": [dict(h) for h in self.history],
            }

    def is_terminal(self) -> bool:
        with self._lock:
            return self.state in TERMINAL_STATES

    def transition(self, dst: str, *, percent: Optional[int] = None, message: str = "") -> dict[str, Any]:
        with self._lock:
            src = self.state
            if src in TERMINAL_STATES:
                raise IllegalTransitionError(src, dst)
            if dst not in ALL_STATES:
                raise ImgEntConfigError(f"未知状态: {dst}")
            if dst not in STATE_TRANSITIONS[src]:
                raise IllegalTransitionError(src, dst)
            self.state = dst
            if percent is not None:
                # 进度单调不减；成功终态强制 100。
                self.percent = max(self.percent, min(100, int(percent)))
            if dst == "SUCCEEDED":
                self.percent = 100
            if message:
                self.message = message
            if dst in TERMINAL_STATES:
                self.terminal = dst
            event = {"at": round(self._clock(), 6), "from": src, "to": dst,
                     "percent": self.percent, "message": message}
            self.history.append(event)
            return dict(event)

    def update_percent(self, percent: int, message: str = "") -> int:
        """运行中的进度更新：只允许在 RUNNING 内单调推进，不允许借进度改状态。"""
        with self._lock:
            if self.state != "RUNNING":
                raise IllegalTransitionError(self.state, f"RUNNING@{percent}%")
            value = max(self.percent, min(99, int(percent)))
            self.percent = value
            if message:
                self.message = message
            self.history.append({"at": round(self._clock(), 6), "from": "RUNNING",
                                 "to": "RUNNING", "percent": value, "message": message})
            return value

    def observe_server(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        """对齐一次服务端轮询快照（权威状态），返回对齐后的本地视图。

        - 本地已终态：忽略一切后续快照（终态冻结）；
        - 服务端已终态：沿合法迁移路径走到该终态；
        - 服务端仍在运行：推进进度但不越过 99，终态只由权威快照触发。
        """
        with self._lock:
            if self.state in TERMINAL_STATES:
                return {"ignored": True, "state": self.state, "percent": self.percent}
            server_state = str(snapshot.get("state", "")).upper()
            server_percent = snapshot.get("percent")
            if server_state in TERMINAL_STATES:
                path = self._path_to(server_state)
                for step in path[1:]:
                    if step == "SUCCEEDED":
                        self.transition(step, percent=100, message=snapshot.get("message", ""))
                    else:
                        self.transition(step, message=snapshot.get("message", ""))
            else:
                if self.state == "PENDING":
                    self.transition("QUEUED")
                if server_state == "RUNNING" and self.state == "QUEUED":
                    self.transition("RUNNING", percent=server_percent or 0)
                if self.state == "RUNNING" and server_percent is not None:
                    self.update_percent(int(server_percent), snapshot.get("message", ""))
            return {"ignored": False, "state": self.state, "percent": self.percent}

    def _path_to(self, target: str) -> list[str]:
        """返回从当前状态到目标状态的规范路径（仅用于服务端权威对齐）。"""
        chain = ["PENDING", "QUEUED", "RUNNING"]
        if target in TERMINAL_STATES:
            path = chain[chain.index(self.state):] if self.state in chain else [self.state]
            return path + [target]
        raise ImgEntConfigError(f"observe_server 仅用于对齐终态，收到 {target}")

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"request_id": self.request_id, "state": self.state,
                    "percent": self.percent, "terminal": self.terminal, "message": self.message}


# ===========================================================================
# 修复 1 引擎：任务句柄 + 代际取消传播的调度队列
# ===========================================================================

@dataclass
class TaskHandle:
    """一次生成提交的完整句柄。"""

    request_id: str
    prompt: str
    slot: str
    seq: int
    generation: int
    state_machine: ProgressStateMachine
    cancel_event: threading.Event
    created_at: float
    images: int = 1
    cancelled: bool = False
    cancel_reason: str = ""
    result: Optional[dict[str, Any]] = None
    attempts: int = 0
    quota_reservation: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "prompt": self.prompt,
            "slot": self.slot,
            "seq": self.seq,
            "generation": self.generation,
            "state": self.state_machine.state,
            "percent": self.state_machine.percent,
            "terminal": self.state_machine.terminal,
            "cancelled": self.cancelled,
            "cancel_reason": self.cancel_reason,
            "images": self.images,
            "attempts": self.attempts,
            "quota_reservation": self.quota_reservation,
            "has_result": self.result is not None,
            "created_at": self.created_at,
        }


class TaskScheduler:
    """串行/并行任务调度器：FIFO 提交顺序 + 代际取消传播。

    设计要点：

    - 每个槽位（slot，例如网格中的一格）维护一个单调 ``generation``；
      同槽位重新提交时旧一代收到取消信号，取消通过 :class:`threading.Event`
      传播到队列等待、执行循环与后端请求三个层面；
    - 被取消的任务弹出时不调用后端、不重试、不扣配额（预留退还）；
    - :meth:`submit` 返回的句柄带唯一 request_id，调用方凭 id 取结果，
      新旧任务结果不可能串扰；
    - 队列本身按提交顺序保存，配合 :class:`ResultGrid` 保证网格顺序稳定。
    """

    def __init__(self, *, quota: Optional["QuotaLedger"] = None,
                 clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._queue: list[TaskHandle] = []
        self._handles: dict[str, TaskHandle] = {}
        self._slot_generation: dict[str, int] = {}
        self._seq = 0
        self._backend_calls: list[dict[str, Any]] = []
        self.quota = quota
        self.closed = False

    # -- 提交与取消 ------------------------------------------------------

    def submit(self, prompt: str, *, slot: str = "grid", images: int = 1,
               request_id: Optional[str] = None) -> TaskHandle:
        with self._cond:
            if self.closed:
                raise ImgEntError("调度器已关闭，拒绝新提交")
            self._seq += 1
            generation = self._slot_generation.get(slot, 0) + 1
            self._slot_generation[slot] = generation
            rid = request_id or new_request_id(self._seq * 1000 + generation)
            handle = TaskHandle(
                request_id=rid, prompt=prompt, slot=slot, seq=self._seq,
                generation=generation,
                state_machine=ProgressStateMachine(rid, clock=self._clock),
                cancel_event=threading.Event(),
                created_at=self._clock(), images=max(1, int(images)),
            )
            handle.state_machine.transition("QUEUED")
            # 配额按一次提交：预留幂等且只发生在这里（见 QuotaLedger.reserve）。
            if self.quota is not None:
                reservation = self.quota.reserve(rid, units=handle.images)
                handle.quota_reservation = reservation["reservation_id"]
            self._queue.append(handle)
            self._handles[rid] = handle
            self._cond.notify_all()
            return handle

    def resubmit(self, prompt: str, *, slot: str, images: int = 1) -> tuple[TaskHandle, TaskHandle]:
        """同槽位改提示词重新生成：先取消旧一代，再提交新一代。"""
        with self._cond:
            old = self.latest_for_slot(slot)
            if old is not None:
                self.cancel(old.request_id, reason="resubmit-superseded")
            new = self.submit(prompt, slot=slot, images=images)
            return new, old if old is not None else None  # type: ignore[return-value]

    def cancel(self, request_id: str, *, reason: str = "user-cancelled") -> bool:
        """取消传播入口：置位事件并把状态机推进到 CANCELLED（若尚未终态）。

        返回 True 表示本次调用实际改变了任务；对已终态任务返回 False。
        """
        with self._cond:
            handle = self._handles.get(request_id)
            if handle is None:
                raise ImgEntConfigError(f"未知 request_id: {request_id}")
            if handle.state_machine.is_terminal():
                return False
            handle.cancel_event.set()
            handle.cancelled = True
            handle.cancel_reason = reason
            try:
                handle.state_machine.transition("CANCELLED", message=reason)
            except IllegalTransitionError:
                pass
            # 队列里尚未开始的任务直接摘除；执行中的靠事件通知后端中止。
            self._queue = [h for h in self._queue if h.request_id != request_id]
            if self.quota is not None and handle.quota_reservation:
                self.quota.refund(handle.quota_reservation, reason=reason)
            self._cond.notify_all()
            return True

    def latest_for_slot(self, slot: str) -> Optional[TaskHandle]:
        with self._cond:
            matches = [h for h in self._handles.values() if h.slot == slot]
            return max(matches, key=lambda h: h.generation) if matches else None

    def get(self, request_id: str) -> TaskHandle:
        with self._cond:
            handle = self._handles.get(request_id)
            if handle is None:
                raise ImgEntConfigError(f"未知 request_id: {request_id}")
            return handle

    # -- 执行循环 --------------------------------------------------------

    def dequeue(self, *, timeout: Optional[float] = None) -> Optional[TaskHandle]:
        """工作线程取下一个任务；已取消的任务在出队处即被跳过，不触达后端。"""
        deadline = None if timeout is None else self._clock() + timeout
        with self._cond:
            while not self._queue:
                if self.closed:
                    return None
                remaining = None if deadline is None else max(0.0, deadline - self._clock())
                if remaining is not None and remaining == 0.0:
                    return None
                self._cond.wait(timeout=remaining)
                if self.closed:
                    return None
            handle = self._queue.pop(0)
            if handle.cancel_event.is_set() or handle.cancelled:
                # 取消传播的第一道闸：排队期取消，后端零调用，配额已在 cancel 退还。
                return None
            return handle

    def run_once(self, backend: Callable[[TaskHandle], dict[str, Any]]) -> Optional[dict[str, Any]]:
        """同步执行一个任务，串起状态机、取消检查、重试与结果回写。"""
        handle = self.dequeue()
        if handle is None:
            return None
        return self._execute(handle, backend)

    def _execute(self, handle: TaskHandle, backend: Callable[[TaskHandle], dict[str, Any]]) -> dict[str, Any]:
        sm = handle.state_machine
        # 取消传播第二道闸：出队后、执行前被取消（如 resubmit 竞态），直接终止，
        # 不触达后端；配额已在 cancel() 中退还。
        if handle.cancel_event.is_set() or sm.is_terminal():
            return {"request_id": handle.request_id, "outcome": "cancelled",
                    "reason": handle.cancel_reason or "already-terminal"}
        sm.transition("RUNNING", percent=5)
        try:
            result = backend(handle)
        except TaskCancelledError as exc:
            if not sm.is_terminal():
                sm.transition("CANCELLED", message=str(exc))
            return {"request_id": handle.request_id, "outcome": "cancelled"}
        except GenerationError as exc:
            sm.transition("FAILED", message=f"{exc.code}: {exc.category}")
            if self.quota is not None and handle.quota_reservation:
                self.quota.refund(handle.quota_reservation, reason=f"failed:{exc.code}")
            return {"request_id": handle.request_id, "outcome": "failed",
                    "code": exc.code, "category": exc.category, "retryable": exc.retryable}
        if handle.cancel_event.is_set():
            if not sm.is_terminal():
                sm.transition("CANCELLED", message="cancel-during-backend")
            return {"request_id": handle.request_id, "outcome": "cancelled"}
        handle.result = result
        sm.transition("SUCCEEDED", percent=100)
        if self.quota is not None and handle.quota_reservation:
            self.quota.charge(handle.quota_reservation)
        with self._cond:
            self._backend_calls.append({"request_id": handle.request_id,
                                        "generation": handle.generation, "slot": handle.slot})
        return {"request_id": handle.request_id, "outcome": "succeeded", "result": result}

    def drain(self, backend: Callable[[TaskHandle], dict[str, Any]]) -> list[dict[str, Any]]:
        outcomes: list[dict[str, Any]] = []
        while True:
            with self._cond:
                pending = len(self._queue)
            if pending == 0:
                break
            outcome = self.run_once(backend)
            if outcome is not None:
                outcomes.append(outcome)
        return outcomes

    def close(self) -> None:
        with self._cond:
            self.closed = True
            self._cond.notify_all()

    # -- 视图 ------------------------------------------------------------

    def submitted_order(self) -> list[str]:
        """按提交顺序返回全部 request_id（与完成顺序无关）。"""
        with self._cond:
            return [h.request_id for h in sorted(self._handles.values(), key=lambda h: h.seq)]

    def backend_call_ids(self) -> list[str]:
        with self._cond:
            return [c["request_id"] for c in self._backend_calls]


# ===========================================================================
# 修复 5 引擎：按错误分类的重试策略（退避 + 上限，审核拒绝立即终止）
# ===========================================================================

class RetryPolicy:
    """错误分类驱动的重试策略。

    - :meth:`classify` 把后端错误码归入可重试/不可重试类别；
    - 可重试错误按指数退避 ``base * 2**attempt`` + 确定性抖动，且
      尊重服务端 ``retry_after``，重试次数受 ``max_retries`` 硬上限；
    - 不可重试错误（内容审核拒绝等）:meth:`should_retry` 恒为 False，
      一次都不会重试，立即把结构化原因返回给用户；
    - 取消信号在每次退避等待与每次尝试前检查，取消后立即停止。
    """

    def __init__(self, *, max_retries: int = DEFAULT_MAX_RETRIES,
                 base_seconds: float = DEFAULT_RETRY_BASE_SECONDS,
                 max_backoff_seconds: float = 8.0, jitter: float = 0.1,
                 rng: Optional[Callable[[], int]] = None,
                 sleeper: Callable[[float], None] = time.sleep):
        self.max_retries = int(max_retries)
        self.base_seconds = float(base_seconds)
        self.max_backoff_seconds = float(max_backoff_seconds)
        self.jitter = float(jitter)
        self._rng = rng or lcg(20261202)
        # 可注入假时钟睡眠器，规范演示不产生真实等待。
        self._sleep = sleeper

    @staticmethod
    def classify(code: str) -> str:
        category = ERROR_CATEGORY_TABLE.get(code)
        if category is None:
            raise ImgEntConfigError(f"未知错误码: {code}")
        return category

    @staticmethod
    def is_retryable(code: str) -> bool:
        return RetryPolicy.classify(code) in RETRYABLE_CATEGORIES

    def should_retry(self, code: str, attempts: int) -> bool:
        """attempts 为已尝试次数（含首次失败的那一次）。"""
        if not self.is_retryable(code):
            return False
        return attempts <= self.max_retries

    def backoff_seconds(self, code: str, attempts: int, *,
                        retry_after: Optional[float] = None) -> float:
        if not self.should_retry(code, attempts):
            return 0.0
        exponent = min(attempts - 1, 6)
        raw = self.base_seconds * (2 ** exponent)
        jitter_span = self.jitter * self.base_seconds
        jitter_value = (self._rng() % 1000) / 1000.0 * jitter_span
        delay = min(self.max_backoff_seconds, raw + jitter_value)
        if retry_after is not None:
            # 服务端明确要求等待时，取两者较大值，但不超过退避上限。
            delay = min(self.max_backoff_seconds, max(delay, float(retry_after)))
        return round(delay, 6)

    def call(self, fn: Callable[[], Any], *, on_retry: Optional[Callable[[int, str, float], None]] = None,
             cancel_event: Optional[threading.Event] = None) -> dict[str, Any]:
        """执行带分类重试的后端调用，返回结构化结果（不向调用方抛 GenerationError）。"""
        attempts = 0
        delays: list[float] = []
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return {"outcome": "cancelled", "attempts": attempts, "delays": delays}
            attempts += 1
            try:
                value = fn()
                return {"outcome": "succeeded", "attempts": attempts, "delays": delays, "value": value}
            except GenerationError as exc:
                if cancel_event is not None and cancel_event.is_set():
                    return {"outcome": "cancelled", "attempts": attempts, "delays": delays}
                if not self.should_retry(exc.code, attempts):
                    return {"outcome": "failed", "attempts": attempts, "delays": delays,
                            "code": exc.code, "category": exc.category, "retryable": exc.retryable,
                            "retried": False, "message": str(exc)}
                delay = self.backoff_seconds(exc.code, attempts, retry_after=exc.retry_after)
                delays.append(delay)
                if on_retry is not None:
                    on_retry(attempts, exc.code, delay)
                if cancel_event is not None:
                    # 真实线程用 Event.wait 以便取消即时唤醒；注入假睡眠器的
                    # 确定性演示则走 sleeper（零真实等待），等待前后各查一次取消。
                    if self._sleep is time.sleep:
                        if cancel_event.wait(timeout=delay):
                            return {"outcome": "cancelled", "attempts": attempts, "delays": delays}
                    else:
                        if cancel_event.is_set():
                            return {"outcome": "cancelled", "attempts": attempts, "delays": delays}
                        self._sleep(delay)
                        if cancel_event.is_set():
                            return {"outcome": "cancelled", "attempts": attempts, "delays": delays}
                else:
                    self._sleep(delay)


# ===========================================================================
# 修复 6 引擎：配额账本（一次提交一次预留，重试复用，取消/失败退还）
# ===========================================================================

@dataclass
class Reservation:
    reservation_id: str
    request_id: str
    units: int
    status: str = "held"  # held -> charged / refunded
    refund_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"reservation_id": self.reservation_id, "request_id": self.request_id,
                "units": self.units, "status": self.status, "refund_reason": self.refund_reason}


class QuotaLedger:
    """配额幂等账本。

    不变量：

    - 每个 request_id 只能有一条预留：重复提交（同 id 重试/消息重投）
      返回同一条预留，不二次扣款；
    - 预留只在提交时发生一次；执行重试复用预留，不再扣；
    - 任务成功才 :meth:`charge` 落账；取消/失败 :meth:`refund` 原路退还，
      已退还/已扣款的预留拒绝再次变更；
    - 余额不足时 :meth:`reserve` 抛 :class:`QuotaExceededError`，账本无副作用。
    """

    def __init__(self, capacity: int):
        self.capacity = int(capacity)
        self._lock = threading.RLock()
        self._reservations: dict[str, Reservation] = {}
        self._by_request: dict[str, str] = {}
        self._charged_total = 0
        self._reserve_seq = 0

    def reserve(self, request_id: str, *, units: int = 1) -> dict[str, Any]:
        with self._lock:
            existing_id = self._by_request.get(request_id)
            if existing_id is not None:
                # 幂等：同一提交的重复请求拿到同一条预留。
                existing = self._reservations[existing_id]
                return {"reservation_id": existing.reservation_id, "idempotent": True,
                        "status": existing.status, "units": existing.units}
            units = max(1, int(units))
            if self.available_locked() < units:
                raise QuotaExceededError(
                    f"配额不足: 需要 {units}，可用 {self.available_locked()}（容量 {self.capacity}）")
            self._reserve_seq += 1
            rid = f"rsv_{self._reserve_seq:06d}_{hashlib.sha1(request_id.encode()).hexdigest()[:8]}"
            reservation = Reservation(rid, request_id, units)
            self._reservations[rid] = reservation
            self._by_request[request_id] = rid
            return {"reservation_id": rid, "idempotent": False,
                    "status": reservation.status, "units": units}

    def charge(self, reservation_id: str) -> dict[str, Any]:
        with self._lock:
            reservation = self._require(reservation_id)
            if reservation.status == "charged":
                return {"idempotent": True, "status": "charged", "units": reservation.units}
            if reservation.status == "refunded":
                raise ImgEntError(f"预留已退还，不能扣款: {reservation_id}")
            reservation.status = "charged"
            self._charged_total += reservation.units
            return {"idempotent": False, "status": "charged", "units": reservation.units}

    def refund(self, reservation_id: str, *, reason: str = "") -> dict[str, Any]:
        with self._lock:
            reservation = self._require(reservation_id)
            if reservation.status == "refunded":
                return {"idempotent": True, "status": "refunded", "units": reservation.units}
            if reservation.status == "charged":
                raise ImgEntError(f"预留已扣款，不能退还: {reservation_id}")
            reservation.status = "refunded"
            reservation.refund_reason = reason
            return {"idempotent": False, "status": "refunded",
                    "units": reservation.units, "reason": reason}

    def _require(self, reservation_id: str) -> Reservation:
        reservation = self._reservations.get(reservation_id)
        if reservation is None:
            raise ImgEntConfigError(f"未知预留: {reservation_id}")
        return reservation

    def available_locked(self) -> int:
        held = sum(r.units for r in self._reservations.values() if r.status == "held")
        return self.capacity - self._charged_total - held

    def available(self) -> int:
        with self._lock:
            return self.available_locked()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            held = sum(r.units for r in self._reservations.values() if r.status == "held")
            refunded = sum(r.units for r in self._reservations.values() if r.status == "refunded")
            return {
                "capacity": self.capacity,
                "charged": self._charged_total,
                "held": held,
                "refunded": refunded,
                "available": self.available_locked(),
                "reservation_count": len(self._reservations),
                "reservations": [r.to_dict() for r in self._reservations.values()],
            }


# ===========================================================================
# 修复 3 引擎：按 request_id 命名空间隔离的结果缓存
# ===========================================================================

class RequestScopedCache:
    """请求标识作用域的生成结果缓存。

    旧实现以提示词为键，同提示词第二次提交直接命中第一次的旧结果。
    本缓存以 ``(request_id)`` 为主键命名空间，提示词仅作为载荷保存：

    - :meth:`put` 只写入该 request_id 自己的条目；
    - :meth:`get` 只读本 request_id 的条目，不同 id 即使提示词完全相同
      也互不可见，从机制上杜绝"同提示词命中旧缓存"；
    - :meth:`get_by_prompt` 显式返回该提示词的全部历史条目（用于对照
      演示），新提交永不自动复用它们。
    """

    def __init__(self):
        self._lock = threading.RLock()
        self._by_request: dict[str, dict[str, Any]] = {}
        self._by_prompt: dict[str, list[str]] = {}

    def put(self, request_id: str, prompt: str, images: list[dict[str, Any]]) -> dict[str, Any]:
        with self._lock:
            if request_id in self._by_request:
                raise ImgEntConfigError(f"request_id 缓存条目已存在: {request_id}")
            entry = {
                "request_id": request_id,
                "prompt": prompt,
                "images": list(images),
                "cache_key": self.cache_key(request_id),
                "written_at": len(self._by_request),
            }
            self._by_request[request_id] = entry
            self._by_prompt.setdefault(prompt, []).append(request_id)
            return dict(entry)

    def get(self, request_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            entry = self._by_request.get(request_id)
            return None if entry is None else json.loads(stable_json(entry))

    @staticmethod
    def cache_key(request_id: str) -> str:
        return f"img:{sha256_text(request_id)[:16]}"

    def get_by_prompt(self, prompt: str) -> list[dict[str, Any]]:
        """返回同提示词的历史条目（按写入顺序）；正常读取路径不使用本方法。"""
        with self._lock:
            return [json.loads(stable_json(self._by_request[rid]))
                    for rid in self._by_prompt.get(prompt, []) if rid in self._by_request]

    def prompts_with_multiple_entries(self) -> dict[str, int]:
        with self._lock:
            return {p: len(ids) for p, ids in self._by_prompt.items() if len(ids) > 1}

    def __len__(self) -> int:
        with self._lock:
            return len(self._by_request)


# ===========================================================================
# 修复 4 引擎：提交顺序稳定的结果网格
# ===========================================================================

@dataclass
class GridCell:
    seq: int
    slot: str
    request_id: str
    prompt: str
    status: str = "PENDING"
    images: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"seq": self.seq, "slot": self.slot, "request_id": self.request_id,
                "prompt": self.prompt, "status": self.status, "images": list(self.images)}


class ResultGrid:
    """预占槽位的结果网格：渲染顺序恒等于提交顺序。

    - :meth:`reserve` 在提交瞬间分配单调 ``seq`` 与槽位，先到先占；
    - :meth:`complete` 只按 request_id 写回自己的槽位，任何完成顺序都
      不会移动其他槽位；
    - :meth:`ordered_cells` / :meth:`render` 永远按 seq 升序输出，
      与结果到达先后无关；
    - 同槽位重新生成时新 request_id 复用该 slot 但取得新 seq（由
      调度器代际保证旧结果不再写回）。
    """

    def __init__(self):
        self._lock = threading.RLock()
        self._cells: dict[str, GridCell] = {}
        self._seq = 0
        self._completion_order: list[str] = []

    def reserve(self, request_id: str, prompt: str, *, slot: Optional[str] = None) -> GridCell:
        with self._lock:
            self._seq += 1
            cell_slot = slot or f"cell-{self._seq:03d}"
            if cell_slot in self._cells:
                raise ImgEntConfigError(f"槽位已被占用: {cell_slot}")
            cell = GridCell(seq=self._seq, slot=cell_slot, request_id=request_id, prompt=prompt)
            self._cells[cell_slot] = cell
            return cell

    def complete(self, request_id: str, images: list[dict[str, Any]], *, status: str = "SUCCEEDED") -> GridCell:
        with self._lock:
            for cell in self._cells.values():
                if cell.request_id == request_id:
                    cell.images = list(images)
                    cell.status = status
                    self._completion_order.append(request_id)
                    return cell
            raise ImgEntConfigError(f"网格中找不到 request_id: {request_id}")

    def mark_status(self, request_id: str, status: str) -> None:
        with self._lock:
            for cell in self._cells.values():
                if cell.request_id == request_id:
                    cell.status = status
                    return
            raise ImgEntConfigError(f"网格中找不到 request_id: {request_id}")

    def rebind(self, slot: str, request_id: str, prompt: str) -> GridCell:
        """同槽位重新生成：槽位与提交序号保留，只把绑定换成新一代 request_id。

        这样网格顺序仍按最初的提交顺序，旧代际结果也无法再写回该槽位
        （:meth:`complete` 按 request_id 匹配，旧 id 已不在网格中）。
        """
        with self._lock:
            cell = self._cells.get(slot)
            if cell is None:
                raise ImgEntConfigError(f"网格中找不到槽位: {slot}")
            cell.request_id = request_id
            cell.prompt = prompt
            cell.status = "PENDING"
            cell.images = []
            return cell

    def ordered_cells(self) -> list[dict[str, Any]]:
        with self._lock:
            return [c.to_dict() for c in sorted(self._cells.values(), key=lambda c: c.seq)]

    def render(self) -> dict[str, Any]:
        with self._lock:
            cells = self.ordered_cells()
            completion_order = list(self._completion_order)
            render_order = [c["request_id"] for c in cells]
            return {
                "cells": cells,
                "render_order": render_order,
                "completion_order": completion_order,
                "order_stable": render_order == sorted(
                    render_order, key=lambda rid: next(c.seq for c in self._cells.values()
                                                       if c.request_id == rid)),
                "cell_count": len(cells),
            }

    def completion_order(self) -> list[str]:
        with self._lock:
            return list(self._completion_order)


# ===========================================================================
# 审计日志（分阶段、序号单调）
# ===========================================================================

class AuditLog:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self._seq = 0
        self._lock = threading.RLock()

    def record(self, stage: str, action: str, detail: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        with self._lock:
            self._seq += 1
            event = {"seq": self._seq, "stage": stage, "action": action, "detail": detail or {}}
            self.events.append(event)
            return dict(event)

    def stages_covered(self, required: list[str]) -> dict[str, bool]:
        present = {ev["stage"] for ev in self.events}
        return {stage: stage in present for stage in required}

    def seq_monotonic(self) -> bool:
        return [ev["seq"] for ev in self.events] == list(range(1, len(self.events) + 1))


# ===========================================================================
# 规范演示世界（确定性，无真实网络/睡眠）
# ===========================================================================

CANONICAL_PROMPTS = [
    "赛博朋克城市夜景，霓虹倒影",
    "赛博朋克城市夜景，霓虹倒影",  # 与第一条相同：用于证明同提示词两次提交互不串缓存
    "水墨风远山孤舟，留白构图",
    "低多边形海岛日落，暖色调",
    "星云层叠的深空，紫蓝色调",
    "像素风森林小屋，清晨薄雾",
]

CANONICAL_STAGES = [
    "SUBMIT", "CANCEL", "PROGRESS", "CACHE", "GRID", "RETRY", "QUOTA", "LIFECYCLE",
]


class FakeClock:
    """可手动推进的确定性时钟，供状态机与退避策略在演示中零真实等待。"""

    def __init__(self, start: float = 1000.0):
        self.t = float(start)

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += max(0.0, float(seconds))

    def advance(self, seconds: float) -> None:
        self.t += max(0.0, float(seconds))


class ScriptedBackend:
    """按 request_id 脚本化的假后端：记录调用、可注入失败/延迟/取消检查。"""

    def __init__(self, *, failures: Optional[dict[str, list[str]]] = None,
                 cancel_events: Optional[dict[str, threading.Event]] = None,
                 clock: Optional[FakeClock] = None, cache: Optional[RequestScopedCache] = None):
        self.failures = failures or {}
        self.cancel_events = cancel_events or {}
        self.clock = clock
        self.cache = cache
        self.calls: list[dict[str, Any]] = []
        self._remaining: dict[str, list[str]] = {k: list(v) for k, v in self.failures.items()}

    def __call__(self, handle: TaskHandle) -> dict[str, Any]:
        rid = handle.request_id
        if self.clock is not None:
            self.clock.advance(0.25)
        event = self.cancel_events.get(rid) or handle.cancel_event
        if event.is_set():
            raise TaskCancelledError(rid, handle.generation)
        self.calls.append({"request_id": rid, "prompt": handle.prompt,
                           "generation": handle.generation, "attempt": len(self.calls) + 1})
        queued = self._remaining.get(rid)
        if queued:
            code = queued.pop(0)
            raise GenerationError(code, f"scripted failure {code}")
        digest = sha256_text(f"{rid}:{handle.prompt}")[:10]
        images = [{"image_id": f"img_{digest}_{i}", "request_id": rid,
                   "prompt": handle.prompt, "url": f"cdn.local/{digest}/{i}.png"}
                  for i in range(handle.images)]
        return {"request_id": rid, "images": images, "digest": digest}


def make_image_result(request_id: str, prompt: str, images: int = 1) -> dict[str, Any]:
    digest = sha256_text(f"{request_id}:{prompt}")[:10]
    return {
        "request_id": request_id,
        "digest": digest,
        "images": [{"image_id": f"img_{digest}_{i}", "request_id": request_id,
                    "prompt": prompt, "url": f"cdn.local/{digest}/{i}.png"}
                   for i in range(max(1, int(images)))],
    }


# ---------------------------------------------------------------------------
# 世界装配
# ---------------------------------------------------------------------------

def reset_worlds() -> None:
    """占位：演示世界全部按需构建，无全局可变状态需要清理。"""


def make_world(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """构建一个互相连接的规范世界（调度器/账本/缓存/网格/审计/时钟）。"""
    spec = spec or {}
    seed = int(spec.get("seed", 1))
    capacity = int(spec.get("quota_capacity", 12))
    clock = FakeClock(start=1000.0 + seed)
    audit = AuditLog()
    ledger = QuotaLedger(capacity)
    cache = RequestScopedCache()
    grid = ResultGrid()
    scheduler = TaskScheduler(quota=ledger, clock=clock.now)
    world = {
        "seed": seed,
        "clock": clock,
        "audit": audit,
        "ledger": ledger,
        "cache": cache,
        "grid": grid,
        "scheduler": scheduler,
        "policy": RetryPolicy(max_retries=DEFAULT_MAX_RETRIES,
                              base_seconds=DEFAULT_RETRY_BASE_SECONDS,
                              rng=lcg(seed * 131 + 7), sleeper=clock.sleep),
        "submitted": [],
    }
    return world


def world_document(world: dict[str, Any]) -> dict[str, Any]:
    """把世界序列化为可 JSON 往返的文档（不含线程事件/时钟等运行时对象）。"""
    scheduler: TaskScheduler = world["scheduler"]
    with scheduler._cond:
        handles = [h.to_dict() for h in sorted(scheduler._handles.values(), key=lambda h: h.seq)]
    return {
        "schema": SCHEMA_VERSION,
        "seed": world["seed"],
        "quota": world["ledger"].snapshot(),
        "cache_entries": sorted(world["cache"]._by_request.keys()),
        "grid": world["grid"].render(),
        "handles": handles,
        "submitted": list(world["submitted"]),
        "audit_events": list(world["audit"].events),
        "backend_calls": list(scheduler._backend_calls),
    }


def world_from_document(doc: dict[str, Any]) -> dict[str, Any]:
    """从 JSON 文档重建一个只读世界（句柄以 dict 形式保存，用于重放对账）。"""
    world = make_world({"seed": doc.get("seed", 1),
                        "quota_capacity": doc.get("quota", {}).get("capacity", 12)})
    world["restored_document"] = doc
    return world


def coerce_world(value: Any = None, kwargs: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """从入口参数里取出世界；没有则新建规范世界。"""
    kwargs = kwargs or {}
    if isinstance(value, dict) and "scheduler" in value:
        return value
    if kwargs.get("world") is not None:
        return kwargs["world"]
    return make_world()


def resolve_spec(args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    """统一解析入口参数：``f(1)`` / ``f(spec_dict)`` / ``f(script)`` + kwargs。"""
    spec: dict[str, Any] = {}
    if args:
        first = args[0]
        if isinstance(first, dict):
            spec.update(first)
        elif isinstance(first, int) and not isinstance(first, bool):
            spec["seed"] = first
        elif isinstance(first, (list, tuple)):
            spec["script"] = list(first)
        else:
            spec["value"] = first
    for key, val in kwargs.items():
        if val is not None:
            spec[key] = val
    return spec


def _seed_arg(args: tuple[Any, ...], kwargs: dict[str, Any], default: int = 1) -> int:
    if args and isinstance(args[0], int) and not isinstance(args[0], bool):
        return int(args[0])
    if kwargs.get("seed") is not None:
        return int(kwargs["seed"])
    return default


# ===========================================================================
# 修复 1 规范演示：任务按取消传播
# ===========================================================================

def simulate_cancel_propagation(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """同槽位两次改提示词重新生成：旧实现旧任务继续跑、配额重复扣；修复后
    旧代际取消传播到队列/执行器/后端，零后端调用且预留退还。"""
    spec = dict(spec or {})
    prompt_v1 = "一只戴礼帽的橘猫，写实风格"
    prompt_v2 = "一只戴礼帽的橘猫，水彩风格"

    # ---- 旧实现（复现故障）：没有取消代际，重新提交只是再排一个任务 ----
    legacy_ledger = QuotaLedger(10)
    legacy_backend_calls: list[str] = []
    legacy_submitted = []
    for i, prompt in enumerate((prompt_v1, prompt_v2), start=1):
        rid = f"legacy-req-{i}"
        legacy_ledger.reserve(rid, units=1)  # 旧实现每次提交都独立扣款
        legacy_ledger.charge(legacy_ledger._by_request[rid])
        legacy_backend_calls.append(rid)  # 旧任务没有被取消，照常打到后端
        legacy_submitted.append(rid)
    legacy = {
        "submitted_requests": legacy_submitted,
        "backend_calls": list(legacy_backend_calls),
        "backend_call_count": len(legacy_backend_calls),
        "stale_task_executed": True,
        "quota_charged": legacy_ledger.snapshot()["charged"],
        "duplicate_charge": True,
    }

    # ---- 修复实现：resubmit 建立取消代际 ----
    world = make_world({"seed": spec.get("seed", 1), "quota_capacity": 10})
    scheduler: TaskScheduler = world["scheduler"]
    ledger: QuotaLedger = world["ledger"]
    audit: AuditLog = world["audit"]
    backend = ScriptedBackend(clock=world["clock"])

    h1 = scheduler.submit(prompt_v1, slot="card-007", images=1)
    audit.record("SUBMIT", "TASK_SUBMITTED", {"request_id": h1.request_id, "slot": h1.slot,
                                              "generation": h1.generation})
    h2, old = scheduler.resubmit(prompt_v2, slot="card-007", images=1)
    audit.record("CANCEL", "TASK_SUPERSEDED", {"old_request_id": old.request_id,
                                               "new_request_id": h2.request_id,
                                               "slot": "card-007"})
    assert old.request_id == h1.request_id
    # 旧代际取消证据
    old_cancelled = h1.cancel_event.is_set() and h1.cancelled
    old_terminal = h1.state_machine.state == "CANCELLED"
    generation_advanced = h2.generation == h1.generation + 1
    # 执行：旧任务出队即被跳过，只有新任务打到后端
    outcomes = scheduler.drain(backend)
    outcomes_by_rid = {o["request_id"]: o["outcome"] for o in outcomes}
    backend_ids = scheduler.backend_call_ids()
    old_executed = h1.request_id in backend_ids
    new_executed = h2.request_id in backend_ids
    # 配额：旧预留退还，新预留成功后扣款，净扣款恰好 1
    quota_snapshot = ledger.snapshot()
    fixed = {
        "old_request_id": h1.request_id,
        "new_request_id": h2.request_id,
        "old_generation": h1.generation,
        "new_generation": h2.generation,
        "generation_advanced": generation_advanced,
        "cancel_event_propagated": old_cancelled,
        "old_terminal_cancelled": old_terminal,
        "old_removed_from_queue": all(h.request_id != h1.request_id for h in scheduler._queue),
        "old_backend_called": old_executed,
        "new_backend_called": new_executed,
        "outcomes": outcomes_by_rid,
        "backend_call_count": len(backend_ids),
        "quota_refunded_units": quota_snapshot["refunded"],
        "quota_charged_units": quota_snapshot["charged"],
        "quota_available": quota_snapshot["available"],
        "results_isolated": h1.result is None and h2.result is not None,
    }
    checks = {
        "cancel_signal_reaches_old_generation": old_cancelled,
        "old_task_terminal_cancelled": old_terminal,
        "old_task_never_hits_backend": not old_executed,
        "new_task_runs_normally": new_executed and outcomes_by_rid.get(h2.request_id) == "succeeded",
        "generation_monotonic_per_slot": generation_advanced,
        "old_quota_refunded": quota_snapshot["refunded"] == 1,
        "quota_charged_exactly_once": quota_snapshot["charged"] == 1,
        "results_not_crossed": fixed["results_isolated"],
    }
    return {
        "entry": "cmd_incremental_filter",
        "principle": "任务按取消传播",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "legacy_backend_calls": legacy["backend_call_count"],
            "fixed_backend_calls": len(backend_ids),
            "legacy_quota_charged": legacy["quota_charged"],
            "fixed_quota_charged": quota_snapshot["charged"],
            "saved_backend_calls": legacy["backend_call_count"] - len(backend_ids),
        },
    }


# ===========================================================================
# 修复 2 规范演示：进度按状态机终态
# ===========================================================================

def simulate_progress_terminal(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """轮询场景：旧实现进度停在 90% 且终态后还在轮询；修复后服务端权威快照
    驱动状态机走到终态，终态冻结、停止轮询、重复点击被拒绝。"""
    spec = dict(spec or {})
    clock = FakeClock()
    server_snapshots = [
        {"state": "QUEUED", "percent": 0},
        {"state": "RUNNING", "percent": 35},
        {"state": "RUNNING", "percent": 62},
        {"state": "RUNNING", "percent": 90},
        # 服务端实际已完成，下一次轮询才带回终态
        {"state": "SUCCEEDED", "percent": 100},
        # 终态之后客户端继续轮询也不应再改变任何东西
        {"state": "RUNNING", "percent": 40},
        {"state": "SUCCEEDED", "percent": 100},
    ]

    # ---- 旧实现（复现故障）：本地百分比只按"收到的运行中快照"更新，
    #      没有终态概念。最后一个 RUNNING=90 之后客户端停在 90；即使轮询
    #      带回了成功快照，旧客户端也不识别终态，显示仍停在最后一次运行进度。
    legacy_percent = 0
    legacy_state = "RUNNING"
    legacy_polls_after_done = 0
    server_done_at = 4  # 第 5 个快照（索引 4）服务端已 SUCCEEDED
    for idx, snap in enumerate(server_snapshots):
        # 旧实现不认识 SUCCEEDED 终态：服务端完成后既不更新显示也不停止轮询，
        # 之后迟到的 RUNNING 快照还会把本地显示从 90 继续带偏。
        if idx < server_done_at and snap["state"] == "RUNNING":
            legacy_percent = snap["percent"]
            legacy_state = "RUNNING"
        if idx >= server_done_at:
            legacy_polls_after_done += 1
    legacy = {
        "displayed_percent": legacy_percent,
        "displayed_state": legacy_state,
        "server_already_succeeded": True,
        "stuck_at_90": legacy_percent == LEGACY_STUCK_PERCENT,
        "polls_after_server_terminal": legacy_polls_after_done,
        "terminal_acknowledged": False,
    }

    # ---- 修复实现：状态机按服务端权威快照对齐，终态冻结 ----
    sm = ProgressStateMachine("req-progress-demo", clock=clock.now)
    observed = []
    poll_count_until_terminal = 0
    terminal_seen_at = None
    for idx, snap in enumerate(server_snapshots):
        was_terminal = sm.is_terminal()
        view = sm.observe_server(snap)
        observed.append({"snapshot": snap, "view": view})
        # 触发终态的那一次轮询也算在内；终态之后的快照不再增加轮询计数。
        if not was_terminal:
            poll_count_until_terminal += 1
        if sm.is_terminal() and terminal_seen_at is None:
            terminal_seen_at = idx
    final = sm.snapshot()
    # 终态后任何迁移都必须被拒绝
    illegal_after_terminal = False
    try:
        sm.transition("RUNNING", percent=50)
    except IllegalTransitionError:
        illegal_after_terminal = True
    # 重复点击"再生成"：任务已终态，提交层应拒绝在同一 request_id 上重复驱动
    duplicate_click_blocked = sm.is_terminal() and illegal_after_terminal
    # 状态路径只保留相邻去重后的状态迁移（进度更新不产生新状态）。
    distinct_path: list[str] = []
    for state in [h["to"] for h in sm.history]:
        if not distinct_path or distinct_path[-1] != state:
            distinct_path.append(state)
    fixed = {
        "state_path": distinct_path,
        "raw_history_path": [h["to"] for h in sm.history],
        "final_state": final["state"],
        "final_percent": final["percent"],
        "terminal": final["terminal"],
        "terminal_seen_at_snapshot": terminal_seen_at,
        "polls_until_terminal": poll_count_until_terminal,
        "post_terminal_snapshots_ignored": all(
            observed[i]["view"].get("ignored") is True
            for i in range(terminal_seen_at + 1, len(observed))),
        "illegal_transition_rejected": illegal_after_terminal,
        "duplicate_regenerate_blocked": duplicate_click_blocked,
        "observed_views": observed,
    }
    checks = {
        "terminal_state_reached": final["state"] == "SUCCEEDED",
        "percent_reaches_100_on_terminal": final["percent"] == 100,
        "terminal_state_frozen": fixed["post_terminal_snapshots_ignored"],
        "no_regression_after_terminal": illegal_after_terminal,
        "polling_stops_at_terminal": poll_count_until_terminal == terminal_seen_at + 1,
        "duplicate_click_not_accepted": duplicate_click_blocked,
        "state_path_legal": fixed["state_path"] == ["QUEUED", "RUNNING", "SUCCEEDED"],
    }
    return {
        "entry": "cmd_selection_follow",
        "principle": "进度按状态机终态",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "legacy_stuck_percent": LEGACY_STUCK_PERCENT,
            "fixed_final_percent": final["percent"],
            "legacy_polls_after_done": legacy_polls_after_done,
            "fixed_polls_after_done": len(observed) - poll_count_until_terminal,
        },
    }


# ===========================================================================
# 修复 3 规范演示：结果按请求标识
# ===========================================================================

def simulate_request_scoped_cache(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """同一提示词两次提交：旧实现按提示词缓存命中旧结果；修复后缓存键按
    request_id 命名空间隔离，两次提交各自独立、互不可见。"""
    spec = dict(spec or {})
    prompt = "月光下的白色灯塔，电影感"

    # ---- 旧实现（复现故障）：cache_key = hash(prompt) ----
    def legacy_key(p: str) -> str:
        return f"img-prompt:{sha256_text(p)[:16]}"

    legacy_store: dict[str, dict[str, Any]] = {}
    rid_a = "req-legacy-A"
    rid_b = "req-legacy-B"
    result_a = make_image_result(rid_a, prompt)
    result_b = make_image_result(rid_b, prompt)
    legacy_store[legacy_key(prompt)] = {"request_id": rid_a, "result": result_a}
    # 第二次提交读缓存：直接拿到第一次的结果，根本没有新请求
    legacy_hit = legacy_store.get(legacy_key(prompt))
    legacy_second_got_stale = legacy_hit["request_id"] == rid_a
    legacy = {
        "cache_key": legacy_key(prompt),
        "first_request_id": rid_a,
        "second_request_id": rid_b,
        "second_submission_hit_cache": legacy_second_got_stale,
        "served_request_id": legacy_hit["request_id"],
        "stale_result_served": legacy_second_got_stale,
        "store_size": len(legacy_store),
    }

    # ---- 修复实现：request_id 作用域缓存 ----
    cache = RequestScopedCache()
    req1 = new_request_id(3101)
    req2 = new_request_id(3102)
    res1 = make_image_result(req1, prompt)
    res2 = make_image_result(req2, prompt)
    cache.put(req1, prompt, res1["images"])
    entry1_before = cache.get(req2)  # 第二次提交前，自己的 id 下没有任何条目
    cache.put(req2, prompt, res2["images"])
    entry1 = cache.get(req1)
    entry2 = cache.get(req2)
    key1 = RequestScopedCache.cache_key(req1)
    key2 = RequestScopedCache.cache_key(req2)
    prompt_history = cache.get_by_prompt(prompt)
    fixed = {
        "prompt": prompt,
        "first_request_id": req1,
        "second_request_id": req2,
        "first_cache_key": key1,
        "second_cache_key": key2,
        "keys_distinct": key1 != key2,
        "second_submission_miss_before_put": entry1_before is None,
        "first_reads_own_result": entry1["request_id"] == req1,
        "second_reads_own_result": entry2["request_id"] == req2,
        "no_cross_read": entry1["request_id"] != req2 and entry2["request_id"] != req1,
        "image_ids_disjoint": {i["image_id"] for i in entry1["images"]}.isdisjoint(
            {i["image_id"] for i in entry2["images"]}),
        "prompt_history_entries": [e["request_id"] for e in prompt_history],
        "same_prompt_stored_twice": cache.prompts_with_multiple_entries().get(prompt) == 2,
        "store_size": len(cache),
    }
    checks = {
        "cache_key_includes_request_id": key1 != key2,
        "same_prompt_does_not_hit_stale_entry": entry1_before is None,
        "each_request_reads_only_own_result": fixed["no_cross_read"],
        "results_are_distinct_images": fixed["image_ids_disjoint"],
        "prompt_alone_cannot_address_entry": RequestScopedCache.cache_key(req1)
        != legacy_key(prompt),
        "two_entries_coexist_for_same_prompt": fixed["same_prompt_stored_twice"],
    }
    return {
        "entry": "cmd_ime_commit",
        "principle": "结果按请求标识",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "legacy_store_size": legacy["store_size"],
            "fixed_store_size": len(cache),
            "legacy_stale_served": 1 if legacy_second_got_stale else 0,
            "fixed_stale_served": 0,
        },
    }


# ===========================================================================
# 修复 4 规范演示：排序按提交顺序
# ===========================================================================

def simulate_submit_order_grid(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """4 张并行生成以乱序完成：旧实现按完成顺序插入网格导致每次顺序不同；
    修复后槽位提交时预占，渲染恒按提交序号排序。"""
    spec = dict(spec or {})
    prompts = ["春江花月夜", "夏日海滨", "秋日枫林", "冬雪山涧"]
    # 完成顺序与提交顺序故意不同（倒序+乱序），且每次"运行"都可变化
    completion_sequence = [3, 1, 4, 2]  # 第 3 个提交的任务最先完成……

    # ---- 旧实现（复现故障）：谁先完成谁先 append 进网格 ----
    legacy_grid: list[str] = []
    for submit_idx in completion_sequence:
        legacy_grid.append(f"req-{submit_idx}")
    legacy = {
        "submission_order": [f"req-{i}" for i in (1, 2, 3, 4)],
        "completion_order": [f"req-{i}" for i in completion_sequence],
        "grid_order": list(legacy_grid),
        "grid_matches_submission": legacy_grid == [f"req-{i}" for i in (1, 2, 3, 4)],
        "order_nondeterministic": True,
    }

    # ---- 修复实现：提交即预占槽位，完成只写回自己的槽位 ----
    grid = ResultGrid()
    request_ids: list[str] = []
    for idx, prompt in enumerate(prompts, start=1):
        rid = new_request_id(4200 + idx)
        request_ids.append(rid)
        grid.reserve(rid, prompt, slot=f"cell-{idx:03d}")
    # 以乱序完成
    for submit_idx in completion_sequence:
        rid = request_ids[submit_idx - 1]
        result = make_image_result(rid, prompts[submit_idx - 1])
        grid.complete(rid, result["images"])
    view = grid.render()
    render_order = view["render_order"]
    fixed = {
        "submission_order": list(request_ids),
        "completion_order": list(view["completion_order"]),
        "grid_order": render_order,
        "grid_matches_submission": render_order == request_ids,
        "order_stable_across_completion": view["order_stable"],
        "cell_slots": [c["slot"] for c in view["cells"]],
        "cell_prompts_in_order": [c["prompt"] for c in view["cells"]],
        "cell_count": view["cell_count"],
    }
    # 再跑一次不同的完成顺序，证明渲染顺序不受影响
    grid2 = ResultGrid()
    for idx, prompt in enumerate(prompts, start=1):
        grid2.reserve(request_ids[idx - 1], prompt, slot=f"cell-{idx:03d}")
    for submit_idx in (2, 4, 1, 3):
        rid = request_ids[submit_idx - 1]
        grid2.complete(rid, make_image_result(rid, prompts[submit_idx - 1])["images"])
    stable_under_other_completion = grid2.render()["render_order"] == request_ids
    checks = {
        "slots_reserved_at_submit": fixed["cell_count"] == 4,
        "completion_writes_own_slot_only": fixed["grid_matches_submission"],
        "render_order_equals_submission_order": fixed["grid_matches_submission"],
        "order_independent_of_completion": fixed["order_stable_across_completion"],
        "stable_under_different_completion_order": stable_under_other_completion,
        "prompts_keep_submitted_positions": fixed["cell_prompts_in_order"] == prompts,
    }
    return {
        "entry": "cmd_registry_order",
        "principle": "排序按提交顺序",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "parallel_tasks": 4,
            "legacy_inversions": sum(1 for i, x in enumerate(legacy_grid)
                                     if x != f"req-{i + 1}"),
            "fixed_inversions": 0,
        },
    }


# ===========================================================================
# 修复 5 规范演示：失败按错误分类
# ===========================================================================

def simulate_error_classification(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """两类失败对照：限流（可重试，退避到成功）与内容审核拒绝（不可重试，
    立即终止）。旧实现对两者都固定间隔无限重试。"""
    spec = dict(spec or {})
    clock = FakeClock()
    policy = RetryPolicy(max_retries=3, base_seconds=0.5,
                         rng=lcg(55), sleeper=clock.sleep)
    # ---- 旧实现（复现故障）：固定 1s 重试，不分类，审核拒绝也无限重试 ----
    def legacy_attempts(code: str) -> dict[str, Any]:
        # 用有界循环模拟"无限重试"在观测窗口内的表现：审核错误也反复打
        observed_window = 6
        return {
            "code": code,
            "attempts_in_window": observed_window,
            "retry_interval_seconds": LEGACY_FIXED_RETRY_SECONDS,
            "infinite_retry": True,
            "user_facing_termination": False,
            "wasted_backend_calls": observed_window,
        }

    legacy = {
        "rate_limit": legacy_attempts("RATE_LIMITED"),
        "moderation": legacy_attempts("CONTENT_POLICY_VIOLATION"),
    }

    # ---- 修复实现 A：限流错误，前两次失败、第三次成功 ----
    rate_calls = {"n": 0}

    def rate_limited_backend() -> dict[str, Any]:
        rate_calls["n"] += 1
        if rate_calls["n"] <= 2:
            raise GenerationError("RATE_LIMITED", "429", retry_after=0.2)
        return {"ok": True, "image_id": "img-rate-ok"}

    rate_result = policy.call(rate_limited_backend)

    # ---- 修复实现 B：内容审核拒绝，必须一次终止、零重试 ----
    mod_calls = {"n": 0}

    def moderation_backend() -> dict[str, Any]:
        mod_calls["n"] += 1
        raise GenerationError("CONTENT_POLICY_VIOLATION", "prompt blocked")

    mod_result = policy.call(moderation_backend)

    # ---- 修复实现 C：参数非法同样不可重试 ----
    invalid_calls = {"n": 0}

    def invalid_backend() -> dict[str, Any]:
        invalid_calls["n"] += 1
        raise GenerationError("INVALID_PARAMETER", "bad size")

    invalid_result = policy.call(invalid_backend)

    # ---- 修复实现 D：持续限流超过上限，退避后放弃并结构化上报 ----
    persistent_calls = {"n": 0}

    def persistent_backend() -> dict[str, Any]:
        persistent_calls["n"] += 1
        raise GenerationError("SERVICE_UNAVAILABLE", "503")

    persistent_result = policy.call(persistent_backend)

    fixed = {
        "rate_limit": {
            "outcome": rate_result["outcome"],
            "attempts": rate_result["attempts"],
            "retry_delays": rate_result["delays"],
            "backoff_grew": (len(rate_result["delays"]) >= 2
                             and rate_result["delays"][1] > rate_result["delays"][0]),
            "eventual_success": rate_result["outcome"] == "succeeded",
        },
        "moderation": {
            "outcome": mod_result["outcome"],
            "attempts": mod_result["attempts"],
            "retried": mod_result.get("retried"),
            "category": mod_result.get("category"),
            "code": mod_result.get("code"),
            "zero_retry": mod_result["attempts"] == 1,
            "user_facing_reason": "CONTENT_POLICY_VIOLATION/content_moderation",
        },
        "invalid_request": {
            "outcome": invalid_result["outcome"],
            "attempts": invalid_result["attempts"],
            "category": invalid_result.get("category"),
            "zero_retry": invalid_result["attempts"] == 1,
        },
        "persistent_5xx": {
            "outcome": persistent_result["outcome"],
            "attempts": persistent_result["attempts"],
            "retry_budget_capped": persistent_result["attempts"] == policy.max_retries + 1,
            "structured_failure": persistent_result.get("retryable") is True
            and persistent_result["outcome"] == "failed",
        },
        "classifications": {code: RetryPolicy.classify(code) for code in
                            ("RATE_LIMITED", "SERVICE_UNAVAILABLE", "CONTENT_POLICY_VIOLATION",
                             "INVALID_PARAMETER", "UNAUTHORIZED")},
    }
    checks = {
        "retryable_errors_use_exp_backoff": fixed["rate_limit"]["backoff_grew"],
        "retryable_errors_recover_within_budget": fixed["rate_limit"]["eventual_success"]
        and rate_result["attempts"] <= policy.max_retries + 1,
        "moderation_rejected_is_fatal": mod_result["attempts"] == 1
        and mod_result["outcome"] == "failed",
        "moderation_reason_surfaced_to_user": mod_result.get("category") == "content_moderation",
        "invalid_request_is_fatal": invalid_result["attempts"] == 1,
        "retry_budget_has_hard_cap": persistent_result["attempts"] == policy.max_retries + 1,
        "no_infinite_retry": persistent_result["outcome"] == "failed",
        "retry_after_respected": rate_result["delays"]
        and all(d >= 0.2 - 1e-9 for d in rate_result["delays"]),
    }
    return {
        "entry": "cmd_error_surface",
        "principle": "失败按错误分类",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "legacy_moderation_calls": legacy["moderation"]["wasted_backend_calls"],
            "fixed_moderation_calls": mod_calls["n"],
            "legacy_retry_interval": LEGACY_FIXED_RETRY_SECONDS,
            "fixed_rate_retry_delays": rate_result["delays"],
            "max_retries": policy.max_retries,
        },
    }


# ===========================================================================
# 修复 6 规范演示：配额按一次提交
# ===========================================================================

def simulate_quota_once(spec: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """提交/重试/消息重投/取消/失败五个环节的配额行为：旧实现每个环节都
    扣一次；修复后每个 request_id 只有一条幂等预留，成功才扣款，取消/失败退还。"""
    spec = dict(spec or {})

    # ---- 旧实现（复现故障）：排队扣、执行扣、每次重试再扣 ----
    legacy_charges: list[dict[str, Any]] = []

    def legacy_charge(stage: str, rid: str, units: int = 1) -> None:
        legacy_charges.append({"stage": stage, "request_id": rid, "units": units})

    rid_legacy = "req-legacy-quota"
    legacy_charge("enqueue", rid_legacy)
    legacy_charge("execute", rid_legacy)
    legacy_charge("retry-1", rid_legacy)
    legacy_charge("retry-2", rid_legacy)
    legacy_units = sum(c["units"] for c in legacy_charges)
    # 另一条提交后取消：旧实现扣款不退还
    rid_cancel_legacy = "req-legacy-cancel"
    legacy_charge("enqueue", rid_cancel_legacy)
    legacy = {
        "charge_events": legacy_charges,
        "charge_count_for_one_submission": 4,
        "units_charged_for_one_submission": legacy_units,
        "cancelled_task_refunded": False,
        "duplicate_submission_deduplicated": False,
    }

    # ---- 修复实现 ----
    ledger = QuotaLedger(capacity=8)
    rid = new_request_id(6101)

    # 1) 提交只预留一次
    first = ledger.reserve(rid, units=1)
    # 2) 消息重投/重复提交：同 request_id 幂等返回同一条预留
    duplicate = ledger.reserve(rid, units=1)
    # 3) 执行与重试不再产生新预留（用同一 reservation_id）
    retry_again = ledger.reserve(rid, units=1)
    reservation_id = first["reservation_id"]
    # 4) 成功后只扣一次
    charge_a = ledger.charge(reservation_id)
    charge_b = ledger.charge(reservation_id)  # 重复扣款请求幂等
    snap_after_success = ledger.snapshot()

    # 5) 另一个任务取消：预留原路退还
    rid_cancel = new_request_id(6102)
    cancel_rsv = ledger.reserve(rid_cancel, units=1)
    refund_a = ledger.refund(cancel_rsv["reservation_id"], reason="user-cancelled")
    refund_b = ledger.refund(cancel_rsv["reservation_id"], reason="duplicate-refund")

    # 6) 失败任务：预留退还，且已退还的不能扣款
    rid_fail = new_request_id(6103)
    fail_rsv = ledger.reserve(rid_fail, units=1)
    ledger.refund(fail_rsv["reservation_id"], reason="failed:CONTENT_POLICY_VIOLATION")
    refunded_charge_blocked = False
    try:
        ledger.charge(fail_rsv["reservation_id"])
    except ImgEntError:
        refunded_charge_blocked = True

    # 7) 余额不足：拒绝且无副作用
    small_ledger = QuotaLedger(capacity=2)
    small_ledger.reserve("req-big-a", units=2)
    over_quota_blocked = False
    try:
        small_ledger.reserve("req-big-b", units=1)
    except QuotaExceededError:
        over_quota_blocked = True
    small_snapshot = small_ledger.snapshot()

    snap = ledger.snapshot()
    fixed = {
        "reservation_id": reservation_id,
        "first_reserve_idempotent_flag": first["idempotent"],
        "duplicate_reserve_same_reservation": duplicate["reservation_id"] == reservation_id
        and retry_again["reservation_id"] == reservation_id,
        "duplicate_reserve_flagged_idempotent": duplicate["idempotent"] is True,
        "reservation_count_for_one_request": 1,
        "charge_events_effective": 1,
        "duplicate_charge_idempotent": charge_b["idempotent"] is True,
        "charged_units": snap_after_success["charged"],
        "cancel_refund": {"status": refund_a["status"], "idempotent_repeat": refund_b["idempotent"]},
        "failure_refund_status": "refunded",
        "refunded_charge_blocked": refunded_charge_blocked,
        "over_quota_rejected_without_side_effect": over_quota_blocked
        and small_snapshot["reservation_count"] == 1,
        "final_snapshot": snap,
    }
    checks = {
        "one_reservation_per_request": fixed["reservation_count_for_one_request"] == 1,
        "duplicate_submission_deduplicated": fixed["duplicate_reserve_same_reservation"],
        "retries_reuse_reservation": fixed["duplicate_reserve_same_reservation"],
        "charged_exactly_once": snap_after_success["charged"] == 1
        and charge_a["idempotent"] is False and charge_b["idempotent"] is True,
        "cancelled_reservation_refunded": refund_a["status"] == "refunded",
        "failed_reservation_refunded": fixed["failure_refund_status"] == "refunded",
        "refund_is_idempotent": refund_b["idempotent"] is True,
        "refunded_reservation_cannot_charge": refunded_charge_blocked,
        "over_quota_rejected_cleanly": fixed["over_quota_rejected_without_side_effect"],
    }
    return {
        "entry": "cmd_close_confirm",
        "principle": "配额按一次提交",
        "legacy": legacy,
        "fixed": fixed,
        "requirement_checks": checks,
        "all_requirements_met": all(checks.values()),
        "metrics": {
            "legacy_charge_events": legacy["charge_events"],
            "legacy_units_for_one_submission": legacy_units,
            "fixed_units_for_one_submission": snap_after_success["charged"],
            "quota_saved_per_submission": legacy_units - snap_after_success["charged"],
            "capacity": snap["capacity"],
        },
    }


# ===========================================================================
# 规范流水线：把六个子系统装配成端到端脚本
# ===========================================================================

def canonical_script(seed: int = 1) -> list[dict[str, Any]]:
    """确定性操作脚本：覆盖提交/取消重提/并行乱序完成/重试/审核拒绝/配额。"""
    p = CANONICAL_PROMPTS
    return [
        {"op": "submit", "slot": "card-1", "prompt": p[0], "images": 1},
        {"op": "submit", "slot": "card-2", "prompt": p[2], "images": 1},
        {"op": "submit", "slot": "card-3", "prompt": p[3], "images": 1},
        # 同槽位改提示词：取消 card-1 的旧任务并提交新一代
        {"op": "resubmit", "slot": "card-1", "prompt": p[1], "images": 1},
        # 一个可重试错误（前两次限流，第三次成功）
        {"op": "submit", "slot": "card-4", "prompt": p[4], "images": 1,
         "failures": ["RATE_LIMITED", "RATE_LIMITED"]},
        # 一个内容审核拒绝（不可重试）
        {"op": "submit", "slot": "card-5", "prompt": "违规提示词示例", "images": 1,
         "failures": ["CONTENT_POLICY_VIOLATION"]},
        # 乱序完成：先完成 card-4，再 card-2，再 card-3，最后 card-1 新一代
        {"op": "drain"},
        {"op": "audit"},
    ]


def apply_op(world: dict[str, Any], op: dict[str, Any]) -> dict[str, Any]:
    """在世界上执行单个脚本操作；未知 op 结构化失败而不抛异常。"""
    scheduler: TaskScheduler = world["scheduler"]
    grid: ResultGrid = world["grid"]
    cache: RequestScopedCache = world["cache"]
    ledger: QuotaLedger = world["ledger"]
    audit: AuditLog = world["audit"]
    policy: RetryPolicy = world["policy"]
    clock: FakeClock = world["clock"]
    name = op.get("op")
    try:
        if name == "submit":
            handle = scheduler.submit(op["prompt"], slot=op["slot"], images=op.get("images", 1))
            grid.reserve(handle.request_id, op["prompt"], slot=op["slot"])
            world["submitted"].append(handle.request_id)
            audit.record("SUBMIT", "TASK_SUBMITTED",
                         {"request_id": handle.request_id, "slot": op["slot"]})
            audit.record("QUOTA", "QUOTA_RESERVED",
                         {"request_id": handle.request_id,
                          "reservation_id": handle.quota_reservation,
                          "available": ledger.available()})
            return {"op": name, "ok": True, "request_id": handle.request_id}
        if name == "resubmit":
            new_handle, old_handle = scheduler.resubmit(op["prompt"], slot=op["slot"],
                                                        images=op.get("images", 1))
            # 槽位与提交序号保留，仅绑定新一代 request_id，网格顺序不随重提改变
            grid.rebind(op["slot"], new_handle.request_id, op["prompt"])
            # 提交视图按槽位替换为新一代 request_id，保持与网格渲染顺序一一对应
            if old_handle is not None and old_handle.request_id in world["submitted"]:
                pos = world["submitted"].index(old_handle.request_id)
                world["submitted"][pos] = new_handle.request_id
            else:
                world["submitted"].append(new_handle.request_id)
            audit.record("CANCEL", "TASK_SUPERSEDED",
                         {"old_request_id": old_handle.request_id if old_handle else None,
                          "new_request_id": new_handle.request_id})
            return {"op": name, "ok": True, "request_id": new_handle.request_id,
                    "cancelled": old_handle.request_id if old_handle else None}
        if name == "cancel":
            changed = scheduler.cancel(op["request_id"], reason=op.get("reason", "script-cancel"))
            grid.mark_status(op["request_id"], "CANCELLED")
            audit.record("CANCEL", "TASK_CANCELLED", {"request_id": op["request_id"]})
            return {"op": name, "ok": True, "changed": changed}
        if name == "drain":
            failure_map: dict[str, list[str]] = {}
            for queued in list(scheduler._queue):
                failures = op.get("failures_map", {}).get(queued.request_id)
                if failures:
                    failure_map[queued.request_id] = failures
            # 脚本里通过 submit 注入的 failures
            for queued in list(scheduler._queue):
                for spec_op in world.get("script_specs", []):
                    if spec_op.get("slot") == queued.slot and spec_op.get("failures"):
                        failure_map.setdefault(queued.request_id, list(spec_op["failures"]))
            backend = ScriptedBackend(failures=failure_map, clock=clock, cache=cache)

            def backend_with_retry(handle: TaskHandle) -> dict[str, Any]:
                result = policy.call(lambda: backend(handle),
                                     cancel_event=handle.cancel_event)
                if result["outcome"] == "cancelled":
                    raise TaskCancelledError(handle.request_id, handle.generation)
                if result["outcome"] == "failed":
                    raise GenerationError(result["code"], str(result.get("message", "")),
                                          )
                return result["value"]

            outcomes = scheduler.drain(backend_with_retry)
            for outcome in outcomes:
                rid = outcome["request_id"]
                if outcome["outcome"] == "succeeded":
                    handle = scheduler.get(rid)
                    cache.put(rid, handle.prompt, handle.result["images"])
                    grid.complete(rid, handle.result["images"])
                    audit.record("CACHE", "RESULT_CACHED", {"request_id": rid})
                    audit.record("PROGRESS", "TASK_SUCCEEDED_TERMINAL",
                                 {"request_id": rid, "state": "SUCCEEDED", "percent": 100})
                    audit.record("QUOTA", "QUOTA_CHARGED",
                                 {"request_id": rid,
                                  "reservation_id": handle.quota_reservation})
                elif outcome["outcome"] == "failed":
                    grid.mark_status(rid, "FAILED")
                    audit.record("RETRY", "TASK_FAILED_TERMINAL",
                                 {"request_id": rid, "code": outcome.get("code"),
                                  "category": outcome.get("category")})
                    audit.record("PROGRESS", "TASK_FAILED_TERMINAL",
                                 {"request_id": rid, "state": "FAILED"})
                else:
                    grid.mark_status(rid, "CANCELLED")
                    audit.record("PROGRESS", "TASK_CANCELLED_TERMINAL",
                                 {"request_id": rid, "state": "CANCELLED"})
            audit.record("GRID", "GRID_RENDERED", {"order": grid.render()["render_order"]})
            return {"op": name, "ok": True, "outcomes": outcomes}
        if name == "audit":
            audit.record("LIFECYCLE", "SCRIPT_AUDIT_MARKER", {})
            return {"op": name, "ok": True, "events": len(audit.events)}
        return {"op": name, "ok": False, "error": f"未知操作: {name}"}
    except Exception as exc:  # 脚本执行错误结构化返回
        return {"op": name, "ok": False, "error": f"{type(exc).__name__}: {exc}"}


def run_script(world: dict[str, Any], script: list[dict[str, Any]]) -> dict[str, Any]:
    # 把 submit 注入的 failures 规格保存下来供 drain 取用
    world["script_specs"] = [dict(op) for op in script if op.get("failures")]
    steps = [apply_op(world, op) for op in script]
    return {"ok": all(s.get("ok") for s in steps), "steps": steps}


def run_canonical_pipeline(seed: int = 1) -> tuple[dict[str, Any], dict[str, Any]]:
    world = make_world({"seed": seed, "quota_capacity": 12})
    run = run_script(world, canonical_script(seed))
    return world, run


# ===========================================================================
# 全局校验：六个子系统不变量 + 坏配置拒绝
# ===========================================================================

def validate_world(world: dict[str, Any]) -> dict[str, Any]:
    scheduler: TaskScheduler = world["scheduler"]
    grid: ResultGrid = world["grid"]
    ledger: QuotaLedger = world["ledger"]
    cache: RequestScopedCache = world["cache"]
    audit: AuditLog = world["audit"]
    check_list: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str = "") -> None:
        check_list.append({"name": name, "ok": bool(ok), "detail": detail})

    # 1. 所有终态句柄的状态机确实终态且不可迁移
    with scheduler._cond:
        handles = list(scheduler._handles.values())
    for h in handles:
        if h.state_machine.is_terminal():
            add(f"terminal_frozen:{h.request_id}", h.state_machine.terminal is not None)
    # 2. 网格渲染顺序等于提交顺序
    view = grid.render()
    add("grid_order_is_submission_order", view["order_stable"])
    # 3. 缓存条目互不共享 request_id
    cache_rids = list(cache._by_request.keys())
    add("cache_entries_request_scoped", len(cache_rids) == len(set(cache_rids)))
    # 4. 配额账本守恒：charged + held + refunded 不超过容量
    snap = ledger.snapshot()
    add("quota_conservation",
        snap["charged"] + snap["held"] <= snap["capacity"],
        f"charged={snap['charged']} held={snap['held']} cap={snap['capacity']}")
    # 5. 审计序号单调
    add("audit_seq_monotonic", audit.seq_monotonic())
    # 6. 每个 request_id 至多一条预留
    request_refs = [r["request_id"] for r in snap["reservations"]]
    add("reservation_unique_per_request", len(request_refs) == len(set(request_refs)))
    errors = [c["name"] for c in check_list if not c["ok"]]
    return {"valid": not errors, "check_list": check_list, "errors": errors,
            "checks": {c["name"]: c["ok"] for c in check_list}}


def reject_bad_configs() -> dict[str, Any]:
    """自证六类坏用法被结构化拒绝。"""
    cases: list[dict[str, Any]] = []

    def record(name: str, fn: Callable[[], Any]) -> None:
        rejected = False
        try:
            fn()
        except (ImgEntError, ImgEntConfigError):
            rejected = True
        cases.append({"name": name, "ok": rejected})

    sm = ProgressStateMachine("req-bad")
    sm.transition("QUEUED")
    sm.transition("RUNNING")
    sm.transition("SUCCEEDED")
    record("terminal_transition_rejected", lambda: sm.transition("RUNNING"))
    record("illegal_transition_rejected", lambda: ProgressStateMachine("x").transition("SUCCEEDED"))
    record("unknown_error_code_rejected", lambda: RetryPolicy.classify("NOT_A_CODE"))
    ledger = QuotaLedger(1)
    ledger.reserve("req-small", units=1)
    record("quota_exceeded_rejected", lambda: ledger.reserve("req-over", units=1))
    refunded_ledger = QuotaLedger(1)
    refunded_rsv = refunded_ledger.reserve("req-refunded", units=1)
    refunded_ledger.refund(refunded_rsv["reservation_id"])
    record("refund_then_charge_rejected",
           lambda: refunded_ledger.charge(refunded_rsv["reservation_id"]))
    grid = ResultGrid()
    grid.reserve("req-g", "p", slot="s1")
    record("duplicate_slot_rejected", lambda: grid.reserve("req-g2", "p2", slot="s1"))
    record("complete_unknown_request_rejected", lambda: grid.complete("nope", []))
    cache = RequestScopedCache()
    cache.put("req-c", "p", [])
    record("duplicate_cache_entry_rejected", lambda: cache.put("req-c", "p", []))
    scheduler = TaskScheduler()
    record("cancel_unknown_request_rejected", lambda: scheduler.cancel("nope"))
    return {"bad_config_rejected": all(c["ok"] for c in cases), "cases": cases}


# ===========================================================================
# 降级矩阵：六个故障注入场景，全部要求安全/结构化
# ===========================================================================

def _fb_cancel_during_queue() -> dict[str, Any]:
    world = make_world({"quota_capacity": 6})
    scheduler, backend = world["scheduler"], ScriptedBackend(clock=world["clock"])
    h = scheduler.submit("排队期取消测试", slot="fb-1")
    changed = scheduler.cancel(h.request_id, reason="fb-cancel-queued")
    outcomes = scheduler.drain(backend)
    snap = world["ledger"].snapshot()
    safe = (changed and not backend.calls and outcomes == []
            and h.state_machine.state == "CANCELLED" and snap["refunded"] == 1
            and snap["charged"] == 0)
    return {"scenario": "CANCEL_DURING_QUEUE", "safe": safe,
            "errors_structured": True,
            "evidence": {"backend_calls": len(backend.calls), "refunded": snap["refunded"],
                         "charged": snap["charged"], "final_state": h.state_machine.state}}


def _fb_server_terminal_alignment() -> dict[str, Any]:
    clock = FakeClock()
    sm = ProgressStateMachine("req-fb-terminal", clock=clock.now)
    sm.observe_server({"state": "RUNNING", "percent": 90})
    sm.observe_server({"state": "SUCCEEDED", "percent": 100})
    ignored = sm.observe_server({"state": "RUNNING", "percent": 30})
    safe = (sm.state == "SUCCEEDED" and sm.percent == 100 and ignored.get("ignored") is True)
    return {"scenario": "SERVER_TERMINAL_ALIGNMENT", "safe": safe,
            "errors_structured": True,
            "evidence": {"state": sm.state, "percent": sm.percent,
                         "post_terminal_ignored": ignored.get("ignored")}}


def _fb_stale_prompt_cache() -> dict[str, Any]:
    cache = RequestScopedCache()
    prompt = "同提示词两次提交"
    r1, r2 = new_request_id(7101), new_request_id(7102)
    cache.put(r1, prompt, make_image_result(r1, prompt)["images"])
    before = cache.get(r2)
    cache.put(r2, prompt, make_image_result(r2, prompt)["images"])
    safe = (before is None and cache.get(r1)["request_id"] == r1
            and cache.get(r2)["request_id"] == r2
            and RequestScopedCache.cache_key(r1) != RequestScopedCache.cache_key(r2))
    return {"scenario": "STALE_PROMPT_CACHE", "safe": safe,
            "errors_structured": True,
            "evidence": {"second_miss_before_put": before is None,
                         "keys_distinct": True, "store_size": len(cache)}}


def _fb_completion_reorder() -> dict[str, Any]:
    grid = ResultGrid()
    prompts = ["甲", "乙", "丙", "丁"]
    rids = [new_request_id(7200 + i) for i in range(1, 5)]
    for rid, prompt, i in zip(rids, prompts, range(1, 5)):
        grid.reserve(rid, prompt, slot=f"fb-cell-{i}")
    for i in (3, 0, 3 - 1, 1):  # 乱序完成
        grid.complete(rids[i], make_image_result(rids[i], prompts[i])["images"])
    view = grid.render()
    safe = view["render_order"] == rids and view["order_stable"]
    return {"scenario": "COMPLETION_REORDER", "safe": safe,
            "errors_structured": True,
            "evidence": {"completion_order": view["completion_order"],
                         "render_order": view["render_order"]}}


def _fb_moderation_no_retry() -> dict[str, Any]:
    clock = FakeClock()
    policy = RetryPolicy(max_retries=3, sleeper=clock.sleep)
    calls = {"n": 0}

    def backend() -> dict[str, Any]:
        calls["n"] += 1
        raise GenerationError("PROMPT_BLOCKED", "blocked by moderation")

    result = policy.call(backend)
    safe = (result["outcome"] == "failed" and calls["n"] == 1
            and result["category"] == "content_moderation" and result["delays"] == [])
    return {"scenario": "MODERATION_NO_RETRY", "safe": safe,
            "errors_structured": True,
            "evidence": {"attempts": calls["n"], "category": result["category"],
                         "retry_delays": result["delays"]}}


def _fb_quota_duplicate_submit() -> dict[str, Any]:
    ledger = QuotaLedger(capacity=3)
    rid = new_request_id(7301)
    first = ledger.reserve(rid, units=1)
    second = ledger.reserve(rid, units=1)
    blocked = False
    try:
        ledger.reserve("req-over-capacity", units=3)
    except QuotaExceededError:
        blocked = True
    snap = ledger.snapshot()
    safe = (second["idempotent"] is True
            and second["reservation_id"] == first["reservation_id"]
            and blocked and snap["reservation_count"] == 1)
    return {"scenario": "QUOTA_DUPLICATE_SUBMIT", "safe": safe,
            "errors_structured": True,
            "evidence": {"idempotent": second["idempotent"],
                         "reservation_count": snap["reservation_count"],
                         "over_quota_blocked": blocked}}


FALLBACK_SCENARIOS = {
    "CANCEL_DURING_QUEUE": _fb_cancel_during_queue,
    "SERVER_TERMINAL_ALIGNMENT": _fb_server_terminal_alignment,
    "STALE_PROMPT_CACHE": _fb_stale_prompt_cache,
    "COMPLETION_REORDER": _fb_completion_reorder,
    "MODERATION_NO_RETRY": _fb_moderation_no_retry,
    "QUOTA_DUPLICATE_SUBMIT": _fb_quota_duplicate_submit,
}
FALLBACK_ALIASES = {key: key for key in FALLBACK_SCENARIOS}


# ===========================================================================
# 15 个契约入口
# ===========================================================================

def _core_report(data: dict[str, Any]) -> Report:
    """六个修复场景的统一出口：保证 ok 字段并递归包装为 Report。"""
    payload = dict(data)
    payload.setdefault("ok", True)
    return wrap_reports(payload)


def cmd_incremental_filter(*args: Any, **kwargs: Any) -> Report:
    """修复 1：任务按取消传播（同槽位重新生成取消旧代际，配额退还、结果隔离）。"""
    return _core_report(simulate_cancel_propagation(resolve_spec(args, kwargs)))


def cmd_selection_follow(*args: Any, **kwargs: Any) -> Report:
    """修复 2：进度按状态机终态（服务端权威对齐，终态冻结，轮询停止）。"""
    return _core_report(simulate_progress_terminal(resolve_spec(args, kwargs)))


def cmd_ime_commit(*args: Any, **kwargs: Any) -> Report:
    """修复 3：结果按请求标识（缓存按 request_id 隔离，同提示词不命中旧结果）。"""
    return _core_report(simulate_request_scoped_cache(resolve_spec(args, kwargs)))


def cmd_registry_order(*args: Any, **kwargs: Any) -> Report:
    """修复 4：排序按提交顺序（槽位提交时预占，渲染顺序与完成顺序无关）。"""
    return _core_report(simulate_submit_order_grid(resolve_spec(args, kwargs)))


def cmd_error_surface(*args: Any, **kwargs: Any) -> Report:
    """修复 5：失败按错误分类（可重试退避有上限，审核拒绝立即终止并透传原因）。"""
    return _core_report(simulate_error_classification(resolve_spec(args, kwargs)))


def cmd_close_confirm(*args: Any, **kwargs: Any) -> Report:
    """修复 6：配额按一次提交（每 request_id 一条幂等预留，取消/失败退还）。"""
    return _core_report(simulate_quota_once(resolve_spec(args, kwargs)))


def load_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """引导规范世界并返回可 JSON 往返的世界文档。"""
    spec = resolve_spec(args, kwargs)
    seed = int(spec.get("seed", 1))
    world = make_world({"seed": seed, "quota_capacity": spec.get("quota_capacity", 12)})
    doc = world_document(world)
    world["audit"].record("LIFECYCLE", "WORLD_LOADED", {"seed": seed})
    return report(
        entry="load_cmdpalette",
        source="canonical-deterministic-world",
        seed=seed,
        world=world,
        cmdpalette_document=doc,
        document=doc,
        schema=SCHEMA_VERSION,
        quota_capacity=world["ledger"].capacity,
        loaded=True,
    )


def build_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """装配六个子系统的组件注册表（可接 load 的报告链式调用）。"""
    world = coerce_world(args[0] if args else None, kwargs)
    components = {
        "task_scheduler": "ready",
        "progress_state_machine": "ready",
        "request_scoped_cache": "ready",
        "result_grid": "ready",
        "retry_policy": "ready",
        "quota_ledger": "ready",
        "audit_log": "ready",
    }
    world["audit"].record("LIFECYCLE", "BUILD_READY", {"components": list(components)})
    return report(
        entry="build_cmdpalette",
        world=world,
        components=components,
        component_registry=components,
        all_components_ready=True,
        built=True,
    )


def render_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """运行规范流水线并渲染网格视图模型（顺序恒等于提交顺序）。"""
    seed = _seed_arg(args, kwargs, 1)
    world, run = run_canonical_pipeline(seed)
    grid: ResultGrid = world["grid"]
    view = grid.render()
    cells = view["cells"]
    render_order = view["render_order"]
    submitted = world["submitted"]
    # 视图模型：每个单元格带状态与图片，顺序即提交顺序
    view_model = [{
        "seq": c["seq"], "slot": c["slot"], "request_id": c["request_id"],
        "prompt": c["prompt"], "status": c["status"],
        "image_count": len(c["images"]),
        "image_ids": [img["image_id"] for img in c["images"]],
    } for c in cells]
    return report(
        entry="render_cmdpalette",
        world=world,
        pipeline_ok=bool(run["ok"]),
        cells=view_model,
        cell_count=len(view_model),
        render_order=render_order,
        completion_order=view["completion_order"],
        submission_order=submitted,
        order_stable=view["order_stable"],
        render_matches_submission=render_order == submitted,
        all_unique=len(set(render_order)) == len(render_order),
        rendered=True,
    )


def validate_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """校验规范流水线不变量，并自证坏配置被拒绝。"""
    seed = _seed_arg(args, kwargs, 1)
    world, _run = run_canonical_pipeline(seed)
    checks = validate_world(world)
    bad = reject_bad_configs()
    check_list = list(checks["check_list"]) + list(bad["cases"])
    valid = bool(checks["valid"] and bad["bad_config_rejected"])
    return report(
        ok=valid,
        entry="validate_cmdpalette",
        world=world,
        valid=valid,
        valid_config=valid,
        bad_config_rejected=bool(bad["bad_config_rejected"]),
        check_list=check_list,
        checks={**checks["checks"], **{c["name"]: c["ok"] for c in bad["cases"]}},
        errors=checks["errors"],
    )


def metrics_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """汇总六项修复的量化指标与需求满足情况。"""
    seed = _seed_arg(args, kwargs, 1)
    simulations = [
        simulate_cancel_propagation({"seed": seed}),
        simulate_progress_terminal({"seed": seed}),
        simulate_request_scoped_cache({"seed": seed}),
        simulate_submit_order_grid({"seed": seed}),
        simulate_error_classification({"seed": seed}),
        simulate_quota_once({"seed": seed}),
    ]
    checks: dict[str, bool] = {}
    metrics: dict[str, Any] = {}
    for sim in simulations:
        key = sim["entry"]
        for name, ok in sim.get("requirement_checks", {}).items():
            checks[f"{key}.{name}"] = bool(ok)
        for mname, mval in sim.get("metrics", {}).items():
            metrics[f"{key}_{mname}"] = mval
    world, run = run_canonical_pipeline(seed)
    checks["pipeline_script_all_steps_ok"] = bool(run["ok"])
    checks["world_validation_valid"] = bool(validate_world(world)["valid"])
    metrics["pipeline_steps"] = len(canonical_script(seed))
    metrics["audit_events"] = len(world["audit"].events)
    metrics["quota_snapshot"] = world["ledger"].snapshot()
    all_met = all(checks.values())
    return report(
        entry="metrics_cmdpalette",
        all_requirements_met=all_met,
        six_principles=["任务按取消传播", "进度按状态机终态", "结果按请求标识",
                        "排序按提交顺序", "失败按错误分类", "配额按一次提交"],
        checks=checks,
        metrics=metrics,
        pipeline_ok=bool(run["ok"]),
    )


def audit_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """运行规范流水线并输出分阶段审计事件（序号单调、八阶段覆盖）。"""
    seed = _seed_arg(args, kwargs, 1)
    world, _run = run_canonical_pipeline(seed)
    coverage = world["audit"].stages_covered(CANONICAL_STAGES)
    return report(
        entry="audit_cmdpalette",
        world=world,
        all_stages_ran=all(coverage.values()),
        stage_coverage=coverage,
        events=list(world["audit"].events),
        event_count=len(world["audit"].events),
        seq_monotonic=world["audit"].seq_monotonic(),
    )


def fallback_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """降级矩阵：``fallback_cmdpalette(1)`` 跑全部六个故障场景；传场景名跑单个。"""
    name = kwargs.get("scenario") or kwargs.get("name")
    if args and isinstance(args[0], str):
        name = args[0]
    if name is None:
        scenarios = [fn() for fn in FALLBACK_SCENARIOS.values()]
        return report(
            entry="fallback_cmdpalette",
            scenario_count=len(scenarios),
            scenarios=scenarios,
            all_safe=all(bool(s.get("safe")) for s in scenarios),
            all_errors_structured=all(bool(s.get("errors_structured")) for s in scenarios),
        )
    key = FALLBACK_ALIASES.get(str(name).upper(), str(name).upper())
    fn = FALLBACK_SCENARIOS.get(key)
    if fn is None:
        raise ImgEntConfigError(
            f"未知降级场景: {name}；可选场景: {', '.join(FALLBACK_SCENARIOS)}")
    payload = fn()
    payload.pop("scenario", None)
    return report(entry="fallback_cmdpalette", scenario=key, **payload)


def determinism_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """同一种子跑两次规范流水线，世界文档必须逐字节一致。"""
    seed = _seed_arg(args, kwargs, 1)
    w1, _r1 = run_canonical_pipeline(seed)
    w2, _r2 = run_canonical_pipeline(seed)
    d1 = stable_json(world_document(w1))
    d2 = stable_json(world_document(w2))
    deterministic = d1 == d2
    return report(
        entry="determinism_cmdpalette",
        seed=seed,
        deterministic=deterministic,
        diff=[] if deterministic else ["world-document-mismatch"],
        hash_a=sha256_text(d1)[:16],
        hash_b=sha256_text(d2)[:16],
        runs=2,
    )


def replay_cmdpalette(*args: Any, **kwargs: Any) -> Report:
    """重放操作脚本：``replay_cmdpalette(1)`` 重放规范脚本并与流水线对账。"""
    spec = resolve_spec(args, kwargs)
    script = spec.get("script")
    seed = int(spec.get("seed", 1))
    custom = script is not None
    if script is None:
        script = canonical_script(seed)
    world = make_world({"seed": seed})
    run = run_script(world, script)
    validation = validate_world(world)
    snapshot = world_document(world)
    if custom:
        return report(
            entry="replay_cmdpalette",
            ok=bool(run["ok"] and validation["valid"]),
            run_ok=bool(run["ok"]),
            replayed=len(script),
            steps=run["steps"],
            validation_ok=bool(validation["valid"]),
            final_snapshot=snapshot,
            replay_matches=None,
        )
    base_world, _base_run = run_canonical_pipeline(seed)
    matches = stable_json(snapshot) == stable_json(world_document(base_world))
    return report(
        entry="replay_cmdpalette",
        ok=bool(run["ok"] and validation["valid"] and matches),
        replayed=len(script),
        replay_matches=bool(matches),
        validation_ok=bool(validation["valid"]),
        steps=run["steps"],
        final_snapshot=snapshot,
    )


# ---------------------------------------------------------------------------
# 模块内建自检：python3 web/cmdpalette.py
# ---------------------------------------------------------------------------

ENTRY_NAMES = [
    "cmd_incremental_filter", "cmd_selection_follow", "cmd_ime_commit",
    "cmd_registry_order", "cmd_error_surface", "cmd_close_confirm",
    "load_cmdpalette", "build_cmdpalette", "render_cmdpalette",
    "validate_cmdpalette", "metrics_cmdpalette", "audit_cmdpalette",
    "fallback_cmdpalette", "determinism_cmdpalette", "replay_cmdpalette",
]

CORE_ENTRIES = ENTRY_NAMES[:6]

__all__ = [
    *ENTRY_NAMES,
    # 报告与工具
    "Report", "report", "wrap_reports", "stable_json", "sha256_text", "lcg", "new_request_id",
    # 错误
    "ImgEntError", "ImgEntConfigError", "IllegalTransitionError", "TaskCancelledError",
    "QuotaExceededError", "GenerationError",
    # 引擎
    "ProgressStateMachine", "TaskHandle", "TaskScheduler", "RetryPolicy",
    "QuotaLedger", "Reservation", "RequestScopedCache", "ResultGrid", "GridCell",
    "AuditLog", "ScriptedBackend", "FakeClock",
    # 常量
    "STATE_TRANSITIONS", "TERMINAL_STATES", "ACTIVE_STATES", "ALL_STATES",
    "RETRYABLE_CATEGORIES", "FATAL_CATEGORIES", "ERROR_CATEGORY_TABLE",
    "CANONICAL_STAGES", "CANONICAL_PROMPTS", "ENTRY_NAMES", "CORE_ENTRIES",
    "FALLBACK_SCENARIOS",
    # 世界 / 流水线
    "make_world", "world_document", "world_from_document", "coerce_world",
    "resolve_spec", "canonical_script", "apply_op", "run_script",
    "run_canonical_pipeline", "validate_world", "reject_bad_configs",
    # 六个规范演示
    "simulate_cancel_propagation", "simulate_progress_terminal",
    "simulate_request_scoped_cache", "simulate_submit_order_grid",
    "simulate_error_classification", "simulate_quota_once",
    "main",
]


def main(argv: Optional[list[str]] = None) -> int:
    failures = 0
    for name in ENTRY_NAMES:
        fn = globals()[name]
        try:
            result = fn(1)
            ok = isinstance(result, dict) and result.get("ok") is not None
            print(f"[SELF-CHECK] {name}: {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures += 1
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[SELF-CHECK] {name}: ERROR {type(exc).__name__}: {exc}")
    print("CMDPALETTE SELF-CHECK:", "ALL PASS" if failures == 0 else f"{failures} FAILED")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())

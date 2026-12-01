#!/usr/bin/env python3
"""图像生成任务系统六项修复的端到端行为自检（不依赖 pytest）。

用法：
    python3 verify_behaviors.py
    python3 -I verify_behaviors.py   # 隔离模式也可（脚本自行把仓库根加入 sys.path）

覆盖：
  0. 15 个入口 f(1) 均返回带 ok 的 dict，且支持属性访问，六个核心入口
     all_requirements_met 为真；
  1. 任务按取消传播：代际取消、排队/执行中两道闸、后端零调用、配额退还、
     真实线程取消传播；
  2. 进度按状态机终态：合法迁移、终态冻结、服务端权威对齐、非法跳变拒绝；
  3. 结果按请求标识：同提示词两次提交缓存互不可见、键含 request_id；
  4. 排序按提交顺序：乱序完成不改变渲染顺序、槽位提交时预占；
  5. 失败按错误分类：审核拒绝零重试、可重试指数退避、硬上限、retry_after；
  6. 配额按一次提交：幂等预留、重试复用、取消/失败退还、超额无副作用；
  7. 九个生命周期入口：文档往返、组件装配、坏配置拒绝、指标、审计覆盖、
     降级矩阵、确定性、规范重放与未知 op。
"""

from __future__ import annotations

import json
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import web.cmdpalette as g  # noqa: E402

failures: list[str] = []
checks_run = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global checks_run
    checks_run += 1
    status = "PASS" if cond else "FAIL"
    if not cond:
        failures.append(f"{name} {detail}")
    print(f"[{status}] {name}" + (f" -- {detail}" if detail and not cond else ""))


ENTRIES = g.ENTRY_NAMES
CORE = g.CORE_ENTRIES

# ---------------------------------------------------------------------------
# 0. 统一契约
# ---------------------------------------------------------------------------

reports = {}
for name in ENTRIES:
    try:
        r = getattr(g, name)(1)
    except Exception as exc:  # noqa: BLE001
        check(f"{name}(1) 不抛异常", False, f"{type(exc).__name__}: {exc}")
        continue
    reports[name] = r
    check(f"{name}(1) 返回 dict", isinstance(r, dict))
    check(f"{name}(1) ok 为真", bool(r.get("ok")), str(r.get("error", "")))
    check(f"{name}(1) 支持属性访问", getattr(r, "ok", None) is not None)

for name in CORE:
    r = reports.get(name)
    if r is None:
        continue
    failed = [k for k, v in r.get("requirement_checks", {}).items() if not v]
    check(f"{name} 六项不变量全部满足",
          r.get("all_requirements_met") is True and not failed, str(failed))
    check(f"{name} 含 legacy/fixed 证据",
          isinstance(r.get("legacy"), dict) and isinstance(r.get("fixed"), dict))

# ---------------------------------------------------------------------------
# 1. 任务按取消传播
# ---------------------------------------------------------------------------

d = reports["cmd_incremental_filter"]
check("cancel 旧实现两任务都打后端", d["legacy"]["backend_call_count"] == 2)
check("cancel 旧实现重复扣费", d["legacy"]["duplicate_charge"] is True)
fx = d["fixed"]
check("cancel 代际递增", fx["generation_advanced"] is True)
check("cancel 事件传播到旧任务", fx["cancel_event_propagated"] is True)
check("cancel 旧任务终态 CANCELLED", fx["old_terminal_cancelled"] is True)
check("cancel 旧任务零后端调用", fx["old_backend_called"] is False)
check("cancel 新任务正常执行", fx["new_backend_called"] is True)
check("cancel 后端调用总数为 1", fx["backend_call_count"] == 1)
check("cancel 旧预留退还 1 单位", fx["quota_refunded_units"] == 1)
check("cancel 净扣费恰好 1", fx["quota_charged_units"] == 1)
check("cancel 新旧结果不串", fx["results_isolated"] is True)

# 引擎级：resubmit 代际
sched = g.TaskScheduler()
h1 = sched.submit("提示词甲", slot="slot-a")
h2, old = sched.resubmit("提示词乙", slot="slot-a")
check("engine resubmit 返回旧句柄", old is h1)
check("engine 代际单调", h2.generation == h1.generation + 1)
check("engine 旧任务事件置位", h1.cancel_event.is_set() and h1.cancelled)
check("engine 旧任务状态 CANCELLED", h1.state_machine.state == "CANCELLED")
check("engine 最新句柄指向新一代", sched.latest_for_slot("slot-a") is h2)

# 引擎级：排队期取消，后端零调用
sched2 = g.TaskScheduler()
a = sched2.submit("a", slot="s1")
b = sched2.submit("b", slot="s2")
sched2.cancel(a.request_id)
calls: list[str] = []
sched2.drain(lambda handle: calls.append(handle.request_id) or {"images": []})
check("engine 排队取消后后端只收到新任务", calls == [b.request_id], str(calls))

# 引擎级：终态取消是 no-op
sched3 = g.TaskScheduler()
h = sched3.submit("x", slot="s1")
sched3.drain(lambda handle: {"images": []})
check("engine 终态取消返回 False", sched3.cancel(h.request_id) is False)
check("engine 终态保持 SUCCEEDED", h.state_machine.state == "SUCCEEDED")

# 引擎级：真实线程里取消传播到执行中的后端
sched4 = g.TaskScheduler()
ht = sched4.submit("长跑", slot="s1")
entered = threading.Event()


def slow_backend(handle):
    entered.set()
    for _ in range(100):
        if handle.cancel_event.wait(timeout=0.01):
            raise g.TaskCancelledError(handle.request_id, handle.generation)
    return {"images": []}


worker = threading.Thread(target=sched4.run_once, args=(slow_backend,))
worker.start()
entered.wait(timeout=2)
sched4.cancel(ht.request_id, reason="thread")
worker.join(timeout=2)
check("engine 线程取消后工作线程退出", not worker.is_alive())
check("engine 线程取消后状态 CANCELLED", ht.state_machine.state == "CANCELLED")

# ---------------------------------------------------------------------------
# 2. 进度按状态机终态
# ---------------------------------------------------------------------------

p = reports["cmd_selection_follow"]
check("progress 旧实现卡在 90", p["legacy"]["stuck_at_90"] is True)
check("progress 旧实现不承认终态", p["legacy"]["terminal_acknowledged"] is False)
pfx = p["fixed"]
check("progress 修复后到达 SUCCEEDED", pfx["final_state"] == "SUCCEEDED")
check("progress 终态百分比 100", pfx["final_percent"] == 100)
check("progress 状态路径合法", pfx["state_path"] == ["QUEUED", "RUNNING", "SUCCEEDED"])
check("progress 终态后快照被忽略", pfx["post_terminal_snapshots_ignored"] is True)
check("progress 终态回退被拒绝", pfx["illegal_transition_rejected"] is True)
check("progress 重复点击被拒", pfx["duplicate_regenerate_blocked"] is True)

sm = g.ProgressStateMachine("v1")
sm.transition("QUEUED")
sm.transition("RUNNING", percent=10)
sm.update_percent(40)
sm.update_percent(35)
check("engine 进度单调不减", sm.percent == 40)
sm.transition("SUCCEEDED")
terminal_rejected = True
for dst in ("RUNNING", "FAILED", "CANCELLED", "QUEUED", "PENDING"):
    try:
        sm.transition(dst)
        terminal_rejected = False
    except g.IllegalTransitionError:
        pass
check("engine 终态所有出边被拒", terminal_rejected)

illegal_skip = False
try:
    g.ProgressStateMachine("v2").transition("SUCCEEDED")
except g.IllegalTransitionError:
    illegal_skip = True
check("engine PENDING->SUCCEEDED 跳变被拒", illegal_skip)

sm3 = g.ProgressStateMachine("v3")
sm3.observe_server({"state": "RUNNING", "percent": 90})
sm3.observe_server({"state": "SUCCEEDED", "percent": 100})
late = sm3.observe_server({"state": "RUNNING", "percent": 10})
check("engine 服务端权威对齐终态", sm3.state == "SUCCEEDED" and sm3.percent == 100)
check("engine 迟到快照 ignored", late.get("ignored") is True)

# ---------------------------------------------------------------------------
# 3. 结果按请求标识
# ---------------------------------------------------------------------------

c = reports["cmd_ime_commit"]
check("cache 旧实现同提示词命中旧结果", c["legacy"]["stale_result_served"] is True)
cfx = c["fixed"]
check("cache 两次提交缓存键不同", cfx["keys_distinct"] is True)
check("cache 第二次提交前未命中", cfx["second_submission_miss_before_put"] is True)
check("cache 两次读取互不串", cfx["no_cross_read"] is True)
check("cache 图片 id 不相交", cfx["image_ids_disjoint"] is True)
check("cache 同提示词存了两个条目", cfx["same_prompt_stored_twice"] is True)

cache = g.RequestScopedCache()
cache.put("r1", "同提示词", [{"image_id": "a"}])
cache.put("r2", "同提示词", [{"image_id": "b"}])
check("engine r1 只读自己", cache.get("r1")["images"][0]["image_id"] == "a")
check("engine r2 只读自己", cache.get("r2")["images"][0]["image_id"] == "b")
check("engine 未知 id 返回 None", cache.get("nope") is None)
dup_rejected = False
try:
    cache.put("r1", "同提示词", [])
except g.ImgEntConfigError:
    dup_rejected = True
check("engine 同 request_id 重复写入被拒", dup_rejected)
check("engine 提示词历史保留两条",
      [e["request_id"] for e in cache.get_by_prompt("同提示词")] == ["r1", "r2"])

# ---------------------------------------------------------------------------
# 4. 排序按提交顺序
# ---------------------------------------------------------------------------

gr = reports["cmd_registry_order"]
check("grid 旧实现顺序与提交不一致", gr["legacy"]["grid_matches_submission"] is False)
check("grid 修复后顺序等于提交顺序", gr["fixed"]["grid_matches_submission"] is True)
check("grid 不同完成顺序下稳定", gr["fixed"]["order_stable_across_completion"] is True)
check("grid 旧实现逆序对数 > 0", gr["metrics"]["legacy_inversions"] > 0)
check("grid 修复后逆序对数 = 0", gr["metrics"]["fixed_inversions"] == 0)

grid = g.ResultGrid()
rids = [f"req-{i}" for i in range(5)]
for i, rid in enumerate(rids):
    grid.reserve(rid, f"p{i}", slot=f"cell-{i}")
for i in (4, 0, 3, 1, 2):
    grid.complete(rids[i], [{"image_id": f"img-{i}"}])
view = grid.render()
check("engine 乱序完成渲染仍按提交", view["render_order"] == rids)
check("engine 完成顺序被单独记录",
      view["completion_order"] == [rids[i] for i in (4, 0, 3, 1, 2)])
slot_rejected = False
try:
    grid.reserve("rx", "p", slot="cell-0")
except g.ImgEntConfigError:
    slot_rejected = True
check("engine 重复槽位被拒", slot_rejected)
unknown_complete = False
try:
    grid.complete("ghost", [])
except g.ImgEntConfigError:
    unknown_complete = True
check("engine 完成未知 request 被拒", unknown_complete)

# ---------------------------------------------------------------------------
# 5. 失败按错误分类
# ---------------------------------------------------------------------------

e = reports["cmd_error_surface"]
check("retry 旧实现审核错误也无限重试", e["legacy"]["moderation"]["infinite_retry"] is True)
efx = e["fixed"]
check("retry 审核拒绝零重试", efx["moderation"]["zero_retry"] is True)
check("retry 审核类别透传", efx["moderation"]["category"] == "content_moderation")
check("retry 限流最终成功", efx["rate_limit"]["eventual_success"] is True)
check("retry 退避递增", efx["rate_limit"]["backoff_grew"] is True)
check("retry 持久失败触顶", efx["persistent_5xx"]["retry_budget_capped"] is True)
check("retry 非法参数零重试", efx["invalid_request"]["zero_retry"] is True)

for code, expected in (("RATE_LIMITED", True), ("SERVICE_UNAVAILABLE", True),
                       ("GATEWAY_TIMEOUT", True), ("CONTENT_POLICY_VIOLATION", False),
                       ("PROMPT_BLOCKED", False), ("UNAUTHORIZED", False)):
    check(f"retry 分类表 {code}", g.RetryPolicy.is_retryable(code) is expected)

unknown_code = False
try:
    g.RetryPolicy.classify("NOT_A_CODE")
except g.ImgEntConfigError:
    unknown_code = True
check("retry 未知错误码被拒", unknown_code)

clock = g.FakeClock()
policy = g.RetryPolicy(max_retries=3, base_seconds=1.0, sleeper=clock.sleep, jitter=0.0)
n = {"n": 0}


def flaky():
    n["n"] += 1
    if n["n"] < 3:
        raise g.GenerationError("BAD_GATEWAY", "502")
    return {"ok": True}


res = policy.call(flaky)
check("engine 可重试错误第三次成功", res["outcome"] == "succeeded" and n["n"] == 3)
check("engine 指数退避 1.0->2.0", res["delays"] == [1.0, 2.0], str(res["delays"]))

cap_policy = g.RetryPolicy(max_retries=2, base_seconds=0.1,
                           sleeper=g.FakeClock().sleep, jitter=0.0)
cap_n = {"n": 0}


def always_fail():
    cap_n["n"] += 1
    raise g.GenerationError("OVERLOADED", "busy")


cap_res = cap_policy.call(always_fail)
check("engine 重试硬上限=首次+2", cap_res["outcome"] == "failed" and cap_n["n"] == 3)

ra_clock = g.FakeClock()
ra_policy = g.RetryPolicy(max_retries=3, base_seconds=0.1, sleeper=ra_clock.sleep, jitter=0.0)
ra_n = {"n": 0}


def retry_after_backend():
    ra_n["n"] += 1
    if ra_n["n"] == 1:
        raise g.GenerationError("RATE_LIMITED", "429", retry_after=2.5)
    return {"ok": True}


ra_res = ra_policy.call(retry_after_backend)
check("engine 尊重 retry_after", ra_res["delays"][0] >= 2.5, str(ra_res["delays"]))

# 取消打断退避
cancel_policy = g.RetryPolicy(max_retries=5, base_seconds=30.0, jitter=0.0)
cancel_event = threading.Event()
timer = threading.Timer(0.05, cancel_event.set)
timer.start()
cancel_res = cancel_policy.call(always_fail, cancel_event=cancel_event)
timer.join()
check("engine 取消打断重试循环", cancel_res["outcome"] == "cancelled")

# ---------------------------------------------------------------------------
# 6. 配额按一次提交
# ---------------------------------------------------------------------------

q = reports["cmd_close_confirm"]
check("quota 旧实现一次提交扣 4 次",
      q["legacy"]["units_charged_for_one_submission"] == 4)
check("quota 旧实现取消不退款", q["legacy"]["cancelled_task_refunded"] is False)
qfx = q["fixed"]
check("quota 重复提交返回同预留", qfx["duplicate_reserve_same_reservation"] is True)
check("quota 净扣费 1", qfx["charged_units"] == 1)
check("quota 取消预留退还", qfx["cancel_refund"]["status"] == "refunded")
check("quota 已退还不能扣款", qfx["refunded_charge_blocked"] is True)
check("quota 超额拒绝无副作用", qfx["over_quota_rejected_without_side_effect"] is True)
check("quota 每次提交省 3 单位", q["metrics"]["quota_saved_per_submission"] == 3)

ledger = g.QuotaLedger(5)
first = ledger.reserve("req-1", units=2)
second = ledger.reserve("req-1", units=2)
check("engine 预留幂等", first["reservation_id"] == second["reservation_id"]
      and second["idempotent"] is True)
check("engine 只建一条预留", ledger.snapshot()["reservation_count"] == 1)
charged = ledger.charge(first["reservation_id"])
charge_again = ledger.charge(first["reservation_id"])
check("engine 扣款只生效一次", charged["idempotent"] is False
      and charge_again["idempotent"] is True)
over = False
try:
    g.QuotaLedger(1).reserve("big", units=2)
except g.QuotaExceededError:
    over = True
check("engine 配额不足抛 QuotaExceededError", over)

# 调度器端到端配额守恒
ledger2 = g.QuotaLedger(3)
es = g.TaskScheduler(quota=ledger2)
x = es.submit("a", slot="s1")
es.submit("b", slot="s2")
es.cancel(x.request_id)
es.drain(lambda handle: {"images": []})
snap = ledger2.snapshot()
check("engine 端到端 charged=1 refunded=1",
      snap["charged"] == 1 and snap["refunded"] == 1, str(snap))
check("engine 配额守恒", snap["charged"] + snap["held"] <= snap["capacity"])

# ---------------------------------------------------------------------------
# 7. 生命周期与流水线
# ---------------------------------------------------------------------------

world, run = g.run_canonical_pipeline(1)
check("pipeline 规范脚本全步骤成功", run["ok"] is True)
check("pipeline 世界校验通过", g.validate_world(world)["valid"] is True)

rv = reports["render_cmdpalette"]
check("lifecycle 渲染顺序等于提交顺序", rv["render_matches_submission"] is True)
check("lifecycle request_id 全唯一", rv["all_unique"] is True)

drain = next(s for s in run["steps"] if s["op"] == "drain")
failed_tasks = [o for o in drain["outcomes"] if o["outcome"] == "failed"]
check("pipeline 审核任务失败且不重试",
      len(failed_tasks) == 1 and failed_tasks[0]["category"] == "content_moderation")
cancelled_handles = [h for h in world["scheduler"]._handles.values()
                     if h.state_machine.state == "CANCELLED"]
check("pipeline 重提取消旧代际", len(cancelled_handles) == 1)
check("pipeline 被取消任务无后端调用",
      cancelled_handles[0].request_id not in world["scheduler"].backend_call_ids())

doc = g.world_document(world)
restored = json.loads(g.stable_json(doc))
check("lifecycle 世界文档 JSON 往返",
      restored["grid"]["render_order"] == doc["grid"]["render_order"])

ld = reports["load_cmdpalette"]
check("lifecycle load 带 schema", ld["cmdpalette_document"]["schema"] == g.SCHEMA_VERSION)
bd = reports["build_cmdpalette"]
check("lifecycle build 七个组件就绪", bd["all_components_ready"] is True
      and len(bd["components"]) == 7)
vd = reports["validate_cmdpalette"]
check("lifecycle 坏配置全被拒绝", vd["bad_config_rejected"] is True and vd["valid"] is True)
mt = reports["metrics_cmdpalette"]
check("lifecycle 指标全部满足", mt["all_requirements_met"] is True
      and len(mt["six_principles"]) == 6)
au = reports["audit_cmdpalette"]
check("lifecycle 八阶段审计覆盖", au["all_stages_ran"] is True and au["seq_monotonic"] is True)
fb = reports["fallback_cmdpalette"]
check("lifecycle 降级矩阵六场景全安全",
      fb["scenario_count"] == 6 and fb["all_safe"] is True)
single = g.fallback_cmdpalette("MODERATION_NO_RETRY")
check("lifecycle 单场景查询", single["safe"] is True and single["scenario"] == "MODERATION_NO_RETRY")
unknown_scenario = False
try:
    g.fallback_cmdpalette("NOPE")
except g.ImgEntConfigError:
    unknown_scenario = True
check("lifecycle 未知降级场景被拒", unknown_scenario)

for seed in (1, 2, 3, 7, 42):
    dr = g.determinism_cmdpalette(seed)
    check(f"lifecycle 确定性种子 {seed}", dr["deterministic"] is True
          and dr["hash_a"] == dr["hash_b"])

rp = reports["replay_cmdpalette"]
check("lifecycle 规范重放对账一致", rp["replay_matches"] is True and rp["ok"] is True)
custom = g.replay_cmdpalette([
    {"op": "submit", "slot": "c1", "prompt": "甲", "images": 1},
    {"op": "submit", "slot": "c2", "prompt": "乙", "images": 1},
    {"op": "drain"},
])
check("lifecycle 自定义脚本重放成功", custom["run_ok"] is True and custom["replayed"] == 3)
bad_replay = g.replay_cmdpalette([{"op": "explode"}])
check("lifecycle 未知 op 结构化失败",
      bad_replay["run_ok"] is False and "未知操作" in bad_replay["steps"][0]["error"])

# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------

print("=" * 78)
if failures:
    print(f"VERIFY FAILED: checks run: {checks_run}, failures: {len(failures)}")
    for item in failures:
        print(" -", item)
    raise SystemExit(1)
print(f"checks run: {checks_run}, failures: 0 / ALL PASS")
raise SystemExit(0)

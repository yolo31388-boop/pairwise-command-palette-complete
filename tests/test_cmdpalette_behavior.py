"""web.cmdpalette 六项修复的行为测试（仓库自带 15 个契约用例之外的深度用例）。

运行：python3 -m pytest -q
全部使用标准库与真实线程，确定性、无外部依赖、秒级完成。

六个修复原则：
  1. 任务按取消传播      cmd_incremental_filter
  2. 进度按状态机终态    cmd_selection_follow
  3. 结果按请求标识      cmd_ime_commit
  4. 排序按提交顺序      cmd_registry_order
  5. 失败按错误分类      cmd_error_surface
  6. 配额按一次提交      cmd_close_confirm
"""

from __future__ import annotations

import threading

import pytest

import web.cmdpalette as m

CORE_ENTRIES = [
    "cmd_incremental_filter",
    "cmd_selection_follow",
    "cmd_ime_commit",
    "cmd_registry_order",
    "cmd_error_surface",
    "cmd_close_confirm",
]
ALL_ENTRIES = m.ENTRY_NAMES


# ---------------------------------------------------------------------------
# 0. 统一契约：15 个入口 f(1) 均返回带 ok 的 dict，且支持属性访问
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", ALL_ENTRIES)
def test_entry_contract_f1(name):
    r = getattr(m, name)(1)
    assert isinstance(r, dict)
    assert r.get("ok") is not None
    assert getattr(r, "ok", None) is not None


@pytest.mark.parametrize("name", CORE_ENTRIES)
def test_core_reports_all_requirements_met(name):
    r = getattr(m, name)(1)
    failed = [k for k, v in r["requirement_checks"].items() if not v]
    assert r["all_requirements_met"] is True, f"{name} failed checks: {failed}"


@pytest.mark.parametrize("name", CORE_ENTRIES)
def test_core_reports_carry_legacy_and_fixed_evidence(name):
    r = getattr(m, name)(1)
    assert isinstance(r["legacy"], dict) and r["legacy"]
    assert isinstance(r["fixed"], dict) and r["fixed"]
    assert r["principle"]


# ---------------------------------------------------------------------------
# 1. 任务按取消传播
# ---------------------------------------------------------------------------

def test_cancel_canonical_story():
    r = m.cmd_incremental_filter(1)
    fx, lg = r["fixed"], r["legacy"]
    # 旧实现：两个任务都打到后端、重复扣费
    assert lg["backend_call_count"] == 2
    assert lg["duplicate_charge"] is True
    # 修复：旧代际取消，只有新任务执行
    assert fx["generation_advanced"] is True
    assert fx["cancel_event_propagated"] is True
    assert fx["old_terminal_cancelled"] is True
    assert fx["old_backend_called"] is False
    assert fx["new_backend_called"] is True
    assert fx["backend_call_count"] == 1
    assert fx["quota_refunded_units"] == 1
    assert fx["quota_charged_units"] == 1
    assert fx["results_isolated"] is True


def test_scheduler_resubmit_generations_and_cancel_event():
    sched = m.TaskScheduler()
    h1 = sched.submit("提示词甲", slot="slot-a")
    h2, old = sched.resubmit("提示词乙", slot="slot-a")
    assert old is h1
    assert h2.generation == h1.generation + 1
    assert h1.cancel_event.is_set() and h1.cancelled
    assert h1.state_machine.state == "CANCELLED"
    assert not h2.cancel_event.is_set()
    assert sched.latest_for_slot("slot-a") is h2


def test_cancelled_queued_task_never_reaches_backend():
    sched = m.TaskScheduler()
    h1 = sched.submit("任务一", slot="s1")
    h2 = sched.submit("任务二", slot="s2")
    assert sched.cancel(h1.request_id) is True
    calls = []

    def backend(handle):
        calls.append(handle.request_id)
        return {"images": []}

    outcomes = sched.drain(backend)
    assert calls == [h2.request_id]
    assert [o["request_id"] for o in outcomes] == [h2.request_id]


def test_cancel_terminal_task_is_noop():
    sched = m.TaskScheduler()
    h = sched.submit("任务", slot="s1")
    sched.drain(lambda handle: {"images": []})
    assert h.state_machine.state == "SUCCEEDED"
    assert sched.cancel(h.request_id) is False
    assert h.state_machine.state == "SUCCEEDED"


def test_cancel_unknown_request_raises():
    with pytest.raises(m.ImgEntConfigError):
        m.TaskScheduler().cancel("does-not-exist")


def test_cancel_propagates_into_running_backend_with_threads():
    """真实线程：执行中的后端通过 cancel_event 观察到取消并中止。"""
    sched = m.TaskScheduler()
    h = sched.submit("长跑任务", slot="s1")
    entered = threading.Event()

    def backend(handle):
        entered.set()
        # 模拟分段生成，每段前检查取消信号
        for _ in range(100):
            if handle.cancel_event.wait(timeout=0.01):
                raise m.TaskCancelledError(handle.request_id, handle.generation)
        return {"images": []}

    worker = threading.Thread(target=sched.run_once, args=(backend,))
    worker.start()
    assert entered.wait(timeout=2)
    assert sched.cancel(h.request_id, reason="thread-test") is True
    worker.join(timeout=2)
    assert not worker.is_alive()
    assert h.state_machine.state == "CANCELLED"


def test_dequeue_returns_none_after_close():
    sched = m.TaskScheduler()
    sched.close()
    assert sched.dequeue(timeout=0.05) is None


# ---------------------------------------------------------------------------
# 2. 进度按状态机终态
# ---------------------------------------------------------------------------

def test_progress_canonical_story():
    r = m.cmd_selection_follow(1)
    fx, lg = r["fixed"], r["legacy"]
    assert lg["stuck_at_90"] is True
    assert lg["terminal_acknowledged"] is False
    assert fx["final_state"] == "SUCCEEDED"
    assert fx["final_percent"] == 100
    assert fx["state_path"] == ["QUEUED", "RUNNING", "SUCCEEDED"]
    assert fx["post_terminal_snapshots_ignored"] is True
    assert fx["illegal_transition_rejected"] is True
    assert fx["duplicate_regenerate_blocked"] is True


def test_state_machine_legal_path_and_terminal_freeze():
    sm = m.ProgressStateMachine("r1")
    sm.transition("QUEUED")
    sm.transition("RUNNING", percent=10)
    sm.update_percent(40)
    sm.update_percent(35)  # 进度不能倒退
    assert sm.percent == 40
    sm.transition("SUCCEEDED")
    assert sm.is_terminal() and sm.percent == 100
    for dst in ("RUNNING", "FAILED", "CANCELLED", "QUEUED", "PENDING"):
        with pytest.raises(m.IllegalTransitionError):
            sm.transition(dst)


def test_state_machine_rejects_illegal_skips():
    sm = m.ProgressStateMachine("r2")
    with pytest.raises(m.IllegalTransitionError):
        sm.transition("RUNNING")  # PENDING 不能直接 RUNNING
    with pytest.raises(m.IllegalTransitionError):
        sm.transition("SUCCEEDED")
    sm.transition("QUEUED")
    with pytest.raises(m.IllegalTransitionError):
        sm.transition("FAILED")  # QUEUED 只能去 RUNNING/CANCELLED


def test_percent_only_updates_while_running():
    sm = m.ProgressStateMachine("r3")
    sm.transition("QUEUED")
    with pytest.raises(m.IllegalTransitionError):
        sm.update_percent(50)


def test_server_snapshot_alignment_reaches_terminal():
    sm = m.ProgressStateMachine("r4")
    sm.observe_server({"state": "RUNNING", "percent": 90})
    assert sm.state == "RUNNING" and sm.percent == 90
    view = sm.observe_server({"state": "SUCCEEDED", "percent": 100})
    assert view["state"] == "SUCCEEDED" and sm.percent == 100
    # 终态后的迟到快照被忽略
    assert sm.observe_server({"state": "RUNNING", "percent": 10})["ignored"] is True


def test_failed_and_cancelled_are_terminal():
    sm1 = m.ProgressStateMachine("r5")
    sm1.transition("QUEUED")
    sm1.transition("RUNNING")
    sm1.transition("FAILED", message="boom")
    assert sm1.terminal == "FAILED" and sm1.is_terminal()
    sm2 = m.ProgressStateMachine("r6")
    sm2.transition("CANCELLED")
    assert sm2.terminal == "CANCELLED" and sm2.is_terminal()


# ---------------------------------------------------------------------------
# 3. 结果按请求标识
# ---------------------------------------------------------------------------

def test_cache_canonical_story():
    r = m.cmd_ime_commit(1)
    fx, lg = r["fixed"], r["legacy"]
    assert lg["stale_result_served"] is True
    assert fx["keys_distinct"] is True
    assert fx["second_submission_miss_before_put"] is True
    assert fx["no_cross_read"] is True
    assert fx["image_ids_disjoint"] is True
    assert fx["same_prompt_stored_twice"] is True


def test_cache_is_keyed_by_request_not_prompt():
    cache = m.RequestScopedCache()
    prompt = "完全相同的提示词"
    r1, r2 = "req-aaa", "req-bbb"
    cache.put(r1, prompt, [{"image_id": "img-1"}])
    cache.put(r2, prompt, [{"image_id": "img-2"}])
    assert cache.get(r1)["images"][0]["image_id"] == "img-1"
    assert cache.get(r2)["images"][0]["image_id"] == "img-2"
    assert cache.get("req-missing") is None
    assert m.RequestScopedCache.cache_key(r1) != m.RequestScopedCache.cache_key(r2)


def test_cache_duplicate_request_id_rejected():
    cache = m.RequestScopedCache()
    cache.put("req-x", "p", [])
    with pytest.raises(m.ImgEntConfigError):
        cache.put("req-x", "p", [])


def test_prompt_history_keeps_both_entries():
    cache = m.RequestScopedCache()
    cache.put("r1", "p", [{"image_id": "a"}])
    cache.put("r2", "p", [{"image_id": "b"}])
    history = cache.get_by_prompt("p")
    assert [e["request_id"] for e in history] == ["r1", "r2"]
    assert cache.prompts_with_multiple_entries() == {"p": 2}


# ---------------------------------------------------------------------------
# 4. 排序按提交顺序
# ---------------------------------------------------------------------------

def test_grid_canonical_story():
    r = m.cmd_registry_order(1)
    fx, lg = r["fixed"], r["legacy"]
    assert lg["grid_matches_submission"] is False
    assert fx["grid_matches_submission"] is True
    assert fx["order_stable_across_completion"] is True
    assert r["metrics"]["fixed_inversions"] == 0
    assert r["metrics"]["legacy_inversions"] > 0


def test_grid_render_order_independent_of_completion():
    grid = m.ResultGrid()
    rids = [f"req-{i}" for i in range(5)]
    for i, rid in enumerate(rids):
        grid.reserve(rid, f"prompt-{i}", slot=f"cell-{i}")
    for i in (4, 0, 3, 1, 2):
        grid.complete(rids[i], [{"image_id": f"img-{i}"}])
    view = grid.render()
    assert view["render_order"] == rids
    assert view["completion_order"] == [rids[i] for i in (4, 0, 3, 1, 2)]
    assert view["order_stable"] is True


def test_grid_duplicate_slot_and_unknown_completion_rejected():
    grid = m.ResultGrid()
    grid.reserve("r1", "p", slot="same")
    with pytest.raises(m.ImgEntConfigError):
        grid.reserve("r2", "p2", slot="same")
    with pytest.raises(m.ImgEntConfigError):
        grid.complete("ghost", [])


def test_grid_cells_carry_submission_sequence():
    grid = m.ResultGrid()
    for seq, rid in enumerate(("r-a", "r-b", "r-c"), start=1):
        grid.reserve(rid, f"p{seq}")
    cells = grid.ordered_cells()
    assert [c["seq"] for c in cells] == [1, 2, 3]
    assert [c["request_id"] for c in cells] == ["r-a", "r-b", "r-c"]


# ---------------------------------------------------------------------------
# 5. 失败按错误分类
# ---------------------------------------------------------------------------

def test_error_classification_canonical_story():
    r = m.cmd_error_surface(1)
    fx, lg = r["fixed"], r["legacy"]
    assert lg["moderation"]["infinite_retry"] is True
    assert fx["moderation"]["zero_retry"] is True
    assert fx["moderation"]["category"] == "content_moderation"
    assert fx["rate_limit"]["eventual_success"] is True
    assert fx["rate_limit"]["backoff_grew"] is True
    assert fx["persistent_5xx"]["retry_budget_capped"] is True
    assert fx["invalid_request"]["zero_retry"] is True


@pytest.mark.parametrize("code,expected", [
    ("RATE_LIMITED", True),
    ("SERVICE_UNAVAILABLE", True),
    ("GATEWAY_TIMEOUT", True),
    ("NETWORK_UNREACHABLE", True),
    ("CONTENT_POLICY_VIOLATION", False),
    ("PROMPT_BLOCKED", False),
    ("INVALID_PROMPT", False),
    ("UNAUTHORIZED", False),
    ("FORBIDDEN", False),
])
def test_retryability_table(code, expected):
    assert m.RetryPolicy.is_retryable(code) is expected


def test_unknown_error_code_rejected():
    with pytest.raises(m.ImgEntConfigError):
        m.RetryPolicy.classify("NOT_A_REAL_CODE")
    with pytest.raises(m.ImgEntConfigError):
        m.GenerationError("NOT_A_REAL_CODE", "x")


def test_moderation_failure_never_retries_with_policy():
    clock = m.FakeClock()
    policy = m.RetryPolicy(max_retries=5, sleeper=clock.sleep)
    attempts = {"n": 0}

    def backend():
        attempts["n"] += 1
        raise m.GenerationError("PROMPT_BLOCKED", "blocked")

    result = policy.call(backend)
    assert attempts["n"] == 1
    assert result["outcome"] == "failed"
    assert result["retried"] is False
    assert result["delays"] == []


def test_retryable_recovers_with_exponential_backoff_and_cap():
    clock = m.FakeClock()
    policy = m.RetryPolicy(max_retries=3, base_seconds=1.0, sleeper=clock.sleep, jitter=0.0)
    attempts = {"n": 0}

    def backend():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise m.GenerationError("BAD_GATEWAY", "502")
        return {"ok": True}

    result = policy.call(backend)
    assert result["outcome"] == "succeeded" and attempts["n"] == 3
    # 指数退避：1.0 -> 2.0
    assert result["delays"] == [1.0, 2.0]


def test_persistent_failure_hits_hard_cap():
    clock = m.FakeClock()
    policy = m.RetryPolicy(max_retries=2, base_seconds=0.1, sleeper=clock.sleep, jitter=0.0)
    attempts = {"n": 0}

    def backend():
        attempts["n"] += 1
        raise m.GenerationError("OVERLOADED", "busy")

    result = policy.call(backend)
    assert result["outcome"] == "failed"
    assert attempts["n"] == 3  # 首次 + 2 次重试
    assert len(result["delays"]) == 2


def test_retry_after_is_respected():
    clock = m.FakeClock()
    policy = m.RetryPolicy(max_retries=3, base_seconds=0.1, sleeper=clock.sleep, jitter=0.0)
    state = {"n": 0}

    def backend():
        state["n"] += 1
        if state["n"] == 1:
            raise m.GenerationError("RATE_LIMITED", "429", retry_after=2.5)
        return {"ok": True}

    result = policy.call(backend)
    assert result["outcome"] == "succeeded"
    assert result["delays"][0] >= 2.5


def test_cancel_stops_retry_loop():
    # 用长退避保证取消信号稳定落在第一次退避等待窗口内（不依赖紧凑时序）
    policy = m.RetryPolicy(max_retries=5, base_seconds=30.0, jitter=0.0)
    cancel = threading.Event()
    attempts = {"n": 0}

    def backend():
        attempts["n"] += 1
        raise m.GenerationError("SERVICE_UNAVAILABLE", "503")

    def canceller():
        cancel.set()

    timer = threading.Timer(0.05, canceller)
    timer.start()
    result = policy.call(backend, cancel_event=cancel)
    timer.join()
    assert result["outcome"] == "cancelled"
    assert attempts["n"] == 1  # 首次失败后在退避中被取消，没有第二次尝试


# ---------------------------------------------------------------------------
# 6. 配额按一次提交
# ---------------------------------------------------------------------------

def test_quota_canonical_story():
    r = m.cmd_close_confirm(1)
    fx, lg = r["fixed"], r["legacy"]
    assert lg["units_charged_for_one_submission"] == 4
    assert lg["cancelled_task_refunded"] is False
    assert fx["duplicate_reserve_same_reservation"] is True
    assert fx["charged_units"] == 1
    assert fx["cancel_refund"]["status"] == "refunded"
    assert fx["refunded_charge_blocked"] is True
    assert fx["over_quota_rejected_without_side_effect"] is True
    assert r["metrics"]["quota_saved_per_submission"] == 3


def test_quota_reserve_is_idempotent_per_request():
    ledger = m.QuotaLedger(5)
    first = ledger.reserve("req-1", units=2)
    second = ledger.reserve("req-1", units=2)
    assert first["reservation_id"] == second["reservation_id"]
    assert first["idempotent"] is False and second["idempotent"] is True
    snap = ledger.snapshot()
    assert snap["reservation_count"] == 1 and snap["held"] == 2


def test_quota_charge_and_refund_lifecycle():
    ledger = m.QuotaLedger(3)
    rsv = ledger.reserve("req-1")
    assert ledger.available() == 2
    assert ledger.charge(rsv["reservation_id"])["status"] == "charged"
    assert ledger.charge(rsv["reservation_id"])["idempotent"] is True
    with pytest.raises(m.ImgEntError):
        ledger.refund(rsv["reservation_id"])  # 已扣款不能退
    rsv2 = ledger.reserve("req-2")
    assert ledger.refund(rsv2["reservation_id"])["status"] == "refunded"
    assert ledger.refund(rsv2["reservation_id"])["idempotent"] is True
    with pytest.raises(m.ImgEntError):
        ledger.charge(rsv2["reservation_id"])  # 已退款不能扣


def test_quota_exceeded_has_no_side_effect():
    ledger = m.QuotaLedger(2)
    ledger.reserve("req-a", units=2)
    with pytest.raises(m.QuotaExceededError):
        ledger.reserve("req-b", units=1)
    snap = ledger.snapshot()
    assert snap["reservation_count"] == 1
    assert ledger.available() == 0


def test_quota_conservation_under_scheduler():
    ledger = m.QuotaLedger(3)
    sched = m.TaskScheduler(quota=ledger)
    h1 = sched.submit("a", slot="s1")
    h2 = sched.submit("b", slot="s2")
    assert ledger.available() == 1
    sched.cancel(h1.request_id)
    assert ledger.available() == 2  # 取消退还
    sched.drain(lambda handle: {"images": []})
    snap = ledger.snapshot()
    assert snap["charged"] == 1 and snap["refunded"] == 1
    assert snap["charged"] + snap["held"] <= snap["capacity"]


def test_unknown_reservation_rejected():
    with pytest.raises(m.ImgEntConfigError):
        m.QuotaLedger(1).charge("rsv-ghost")


# ---------------------------------------------------------------------------
# 7. 端到端：规范流水线（六子系统装配）
# ---------------------------------------------------------------------------

def test_canonical_pipeline_runs_clean():
    world, run = m.run_canonical_pipeline(1)
    assert run["ok"] is True
    assert all(step.get("ok") for step in run["steps"])
    validation = m.validate_world(world)
    assert validation["valid"] is True, validation["errors"]


def test_pipeline_grid_order_matches_submission():
    r = m.render_cmdpalette(1)
    assert r["pipeline_ok"] is True
    assert r["render_matches_submission"] is True
    assert r["order_stable"] is True
    assert r["all_unique"] is True


def test_pipeline_moderation_task_fails_without_retry():
    world, run = m.run_canonical_pipeline(1)
    drain_step = next(s for s in run["steps"] if s["op"] == "drain")
    failed = [o for o in drain_step["outcomes"] if o["outcome"] == "failed"]
    assert len(failed) == 1
    assert failed[0]["category"] == "content_moderation"
    assert failed[0]["retryable"] is False


def test_pipeline_resubmit_cancels_old_generation():
    world, run = m.run_canonical_pipeline(1)
    handles = list(world["scheduler"]._handles.values())
    cancelled = [h for h in handles if h.state_machine.state == "CANCELLED"]
    assert len(cancelled) == 1
    # 被取消的任务没有结果、没有后端调用
    assert cancelled[0].result is None
    assert cancelled[0].request_id not in world["scheduler"].backend_call_ids()


def test_world_document_json_roundtrip():
    world, _ = m.run_canonical_pipeline(1)
    doc = m.world_document(world)
    text = m.stable_json(doc)
    import json
    restored = json.loads(text)
    assert restored["schema"] == m.SCHEMA_VERSION
    assert restored["grid"]["render_order"] == doc["grid"]["render_order"]
    rebuilt = m.world_from_document(restored)
    assert rebuilt["restored_document"]["seed"] == doc["seed"]


# ---------------------------------------------------------------------------
# 8. 生命周期入口
# ---------------------------------------------------------------------------

def test_load_returns_serializable_document():
    r = m.load_cmdpalette(1)
    assert r["loaded"] is True
    assert r["cmdpalette_document"]["schema"] == m.SCHEMA_VERSION
    assert r["quota_capacity"] == 12


def test_build_registry_all_ready():
    r = m.build_cmdpalette(1)
    assert r["all_components_ready"] is True
    assert len(r["components"]) == 7


def test_validate_rejects_bad_configs():
    r = m.validate_cmdpalette(1)
    assert r["valid"] is True
    assert r["bad_config_rejected"] is True
    assert all(r["checks"].values())


def test_metrics_all_requirements_met():
    r = m.metrics_cmdpalette(1)
    assert r["all_requirements_met"] is True
    assert len(r["six_principles"]) == 6
    assert r["pipeline_ok"] is True


def test_audit_covers_all_stages_monotonic():
    r = m.audit_cmdpalette(1)
    assert r["all_stages_ran"] is True
    assert r["seq_monotonic"] is True
    assert set(r["stage_coverage"]) == set(m.CANONICAL_STAGES)


def test_fallback_matrix_all_safe():
    r = m.fallback_cmdpalette(1)
    assert r["scenario_count"] == 6
    assert r["all_safe"] is True
    assert r["all_errors_structured"] is True
    for scenario in r["scenarios"]:
        assert scenario["safe"] is True


def test_fallback_single_scenario_and_unknown():
    r = m.fallback_cmdpalette("MODERATION_NO_RETRY")
    assert r["scenario"] == "MODERATION_NO_RETRY"
    assert r["safe"] is True
    with pytest.raises(m.ImgEntConfigError):
        m.fallback_cmdpalette("NO_SUCH_SCENARIO")


def test_determinism_across_runs_and_seeds():
    for seed in (1, 2, 3, 7, 42):
        r = m.determinism_cmdpalette(seed)
        assert r["deterministic"] is True
        assert r["hash_a"] == r["hash_b"]


def test_replay_canonical_matches_pipeline():
    r = m.replay_cmdpalette(1)
    assert r["replay_matches"] is True
    assert r["validation_ok"] is True
    assert r["ok"] is True


def test_replay_custom_script():
    script = [
        {"op": "submit", "slot": "c1", "prompt": "自定义甲", "images": 1},
        {"op": "submit", "slot": "c2", "prompt": "自定义乙", "images": 1},
        {"op": "drain"},
    ]
    r = m.replay_cmdpalette(script)
    assert r["run_ok"] is True and r["replayed"] == 3
    assert r["replay_matches"] is None  # 自定义脚本不做规范对账


def test_replay_unknown_op_is_structured_failure():
    r = m.replay_cmdpalette([{"op": "explode"}])
    assert r["run_ok"] is False
    assert r["steps"][0]["ok"] is False
    assert "未知操作" in r["steps"][0]["error"]

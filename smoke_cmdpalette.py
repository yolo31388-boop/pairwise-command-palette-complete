#!/usr/bin/env python3
"""cmdpalette 快速冒烟：15 个入口 f(1) + 六项修复关键不变量。

用法：
    python3 smoke_cmdpalette.py
    python3 -I smoke_cmdpalette.py
退出码 0 表示全部通过（平台验证脚本可直接调用）。
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import web.cmdpalette as m  # noqa: E402

CORE_NAMES = list(m.CORE_ENTRIES)


def main() -> int:
    failures = 0
    print("=" * 78)
    print("image-generation-task-control 冒烟：15 个入口 f(1) 契约")
    print("=" * 78)
    for name in m.ENTRY_NAMES:
        t0 = time.perf_counter()
        try:
            r = getattr(m, name)(1)
            dt = (time.perf_counter() - t0) * 1000
            ok = isinstance(r, dict) and bool(r.get("ok"))
            extra = ""
            if name in CORE_NAMES:
                extra = f" all_met={r.get('all_requirements_met')}"
                if not r.get("all_requirements_met"):
                    ok = False
            print(f"[{'PASS' if ok else 'FAIL'}] {name:<26} {dt:8.2f}ms{extra}")
            if not ok:
                failures += 1
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[FAIL] {name:<26} ERROR {type(exc).__name__}: {exc}")

    print("=" * 78)
    print("六项修复关键证据")
    print("=" * 78)
    cancel = m.cmd_incremental_filter(1)["fixed"]
    progress = m.cmd_selection_follow(1)["fixed"]
    cache = m.cmd_ime_commit(1)["fixed"]
    grid = m.cmd_registry_order(1)["fixed"]
    retry = m.cmd_error_surface(1)["fixed"]
    quota = m.cmd_close_confirm(1)["fixed"]
    spot_checks = [
        ("取消传播：旧任务零后端调用", cancel["old_backend_called"] is False),
        ("取消传播：净扣费恰好 1", cancel["quota_charged_units"] == 1),
        ("状态终态：SUCCEEDED/100%", progress["final_state"] == "SUCCEEDED"
         and progress["final_percent"] == 100),
        ("状态终态：终态后快照忽略", progress["post_terminal_snapshots_ignored"] is True),
        ("请求标识：同提示词缓存键不同", cache["keys_distinct"] is True),
        ("请求标识：两次结果互不串", cache["no_cross_read"] is True),
        ("提交顺序：渲染等于提交", grid["grid_matches_submission"] is True),
        ("提交顺序：不受完成顺序影响", grid["order_stable_across_completion"] is True),
        ("错误分类：审核拒绝零重试", retry["moderation"]["zero_retry"] is True),
        ("错误分类：限流退避后恢复", retry["rate_limit"]["eventual_success"] is True),
        ("错误分类：重试预算有硬上限", retry["persistent_5xx"]["retry_budget_capped"] is True),
        ("一次提交：重复提交同预留", quota["duplicate_reserve_same_reservation"] is True),
        ("一次提交：取消预留已退还", quota["cancel_refund"]["status"] == "refunded"),
        ("降级矩阵 6 场景全安全", m.fallback_cmdpalette(1)["all_safe"] is True),
        ("确定性双跑一致", m.determinism_cmdpalette(1)["deterministic"] is True),
        ("规范重放对账一致", m.replay_cmdpalette(1)["replay_matches"] is True),
    ]
    for label, ok in spot_checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}")
        if not ok:
            failures += 1

    print("=" * 78)
    if failures:
        print(f"SMOKE FAILED: {failures} 项")
        return 1
    print("SMOKE ALL PASS —— 15 入口与六项修复不变量全部通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

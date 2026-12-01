# pairwise-command-palette-complete

## 领域

应用开发（图像生成任务系统 / 异步任务控制）

## 主题

图像生成任务的取消传播、状态机终态、请求标识缓存、提交顺序网格、错误分类重试与配额幂等

## 说明

任务按取消传播、进度按状态机终态、结果按请求标识、排序按提交顺序、
失败按错误分类、配额按一次提交。

## 题目六个故障与修复落点

| 题目故障 | 修复原则 | 引擎 | 入口 |
| --- | --- | --- | --- |
| 改提示词重新生成时旧任务没取消，配额被重复扣 | 任务按取消传播 | `TaskScheduler`（槽位代际 + `threading.Event` 取消传播到队列/执行器/后端，旧任务出队即跳过、零后端调用、预留退还） | `cmd_incremental_filter` |
| 进度按轮询查询，服务端已完成客户端仍显示 90%，用户重复点击 | 进度按状态机终态 | `ProgressStateMachine`（PENDING→QUEUED→RUNNING→SUCCEEDED/FAILED/CANCELLED，终态无出边、进度单调、服务端权威快照对齐） | `cmd_selection_follow` |
| 图片按提示词缓存，同提示词第二次生成命中旧缓存 | 结果按请求标识 | `RequestScopedCache`（缓存键按每次提交唯一 `request_id` 命名空间隔离，提示词仅为载荷，同提示词两次提交互不可见） | `cmd_ime_commit` |
| 多张并行生成按完成顺序插入网格，顺序每次不同 | 排序按提交顺序 | `ResultGrid`（提交时按单调序号预占槽位，完成只写回自己的槽位，渲染恒按提交序号） | `cmd_registry_order` |
| 生成失败固定重试，内容审核拒绝也被无限重试 | 失败按错误分类 | `RetryPolicy`（可重试类别指数退避+抖动+硬上限并尊重 `retry_after`；审核拒绝/非法参数/认证失败立即终止并透传原因） | `cmd_error_surface` |
| 配额在排队、执行、重试环节被重复扣 | 配额按一次提交 | `QuotaLedger`（每个 `request_id` 一条幂等预留，重试复用，成功才扣款，取消/失败原路退还，超额拒绝无副作用） | `cmd_close_confirm` |

## 目录

- `web/__init__.py`
- `web/cmdpalette.py`：15 个入口的完整纯标准库实现（无第三方依赖），含可独立
  配合真实线程使用的引擎类与六个确定性规范场景
- `tests/test_cmdpalette.py`：仓库自带 15 个参数化契约用例（`f(1)` 非 None）
- `tests/test_cmdpalette_behavior.py`：86 个行为用例（六项修复不变量 + 真实线程
  取消传播 + 状态机/缓存/网格/重试/配额引擎 + 生命周期）
- `verify_behaviors.py`：168 项端到端行为自检（`python3 -I verify_behaviors.py`）
- `smoke_cmdpalette.py`：15 入口 + 16 项关键证据冒烟
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
python3 -I verify_behaviors.py
python3 smoke_cmdpalette.py
python3 web/cmdpalette.py
```

初始状态：15 个契约用例全部失败；实现后 `pytest` 共 101 个用例全部通过，
`verify_behaviors.py` 输出 `checks run: 168, failures: 0 / ALL PASS`。

## 设计说明

- 仅依赖 Python 标准库（`threading/time/hashlib/json/dataclasses/typing`），
  Python 3.14 实测通过；规范场景使用可注入的 `FakeClock` 假时钟，零真实等待。
- 六个核心入口的 `f(1)` 均返回含 `ok`、`all_requirements_met`、
  `requirement_checks`、`legacy`（旧实现故障复现）与 `fixed`（修复证据）的
  `Report`（dict 子类，支持属性访问）。
- 九个生命周期入口 `load/build/render/validate/metrics/audit/fallback/
  determinism/replay` 把六个子系统装配成确定性流水线，支持 JSON 文档往返、
  自定义脚本重放、未知 op 结构化失败与多种子确定性对账。

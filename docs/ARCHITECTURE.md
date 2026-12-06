# 架构与核心设计 · 风电场检修窗口增量索引与大风撤单回滚 (`wind_turbine_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：海上风电运维窗口增量经半开窗口边界与未来预报防穿越校验后，构建升压站集群、装机 MW 与作业能力倒排段；通过 SQLite WAL 乐观锁切换活跃快照世代并签发 `snapshot_hash`，驱动大风预警撤单回滚、下游在线 Softmax 匹配缓存失效与全链路对账。
- **业务场景**：海上风电运维调度中心在海况气象突变与大风预警时维护零冲突可出海检修窗口索引。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 机舱窗口流接入 (`nacelle_slot_feed`) | 解析出海窗口增量事件、半开时间窗校验、气象预报防穿越与 SQLite 持久化 | `src/wind_turbine_index/nacelle_slot_feed/contracts.py` `src/wind_turbine_index/nacelle_slot_feed/marine_window_parser.py` `src/wind_turbine_index/nacelle_slot_feed/service.py` | `tests/test_nacelle_slot_feed.py` |
| 风机机型倒排段 (`blade_inverted_seg`) | 构建集群/MW分档/船型能力倒排段、吃水波高过滤与快照哈希缓存 | `src/wind_turbine_index/blade_inverted_seg/contracts.py` `src/wind_turbine_index/blade_inverted_seg/turbine_segment.py` `src/wind_turbine_index/blade_inverted_seg/service.py` | `tests/test_blade_inverted_seg.py` |
| 阵风墓碑驱逐 (`gust_tombstone_mgr`) | 识别超风速及撤单风机墓碑并执行倒排段清理压缩，维护兆瓦守恒 | `src/wind_turbine_index/gust_tombstone_mgr/contracts.py` `src/wind_turbine_index/gust_tombstone_mgr/eviction_compactor.py` `src/wind_turbine_index/gust_tombstone_mgr/service.py` | `tests/test_gust_tombstone_mgr.py` |
| 快照世代路由 (`wind_snapshot_router`) | 基于 SQLite WAL `BEGIN IMMEDIATE` 的乐观锁世代推进、生效区间防重叠与原子 JSON 清单 | `src/wind_turbine_index/wind_snapshot_router/contracts.py` `src/wind_turbine_index/wind_snapshot_router/epoch_router.py` `src/wind_turbine_index/wind_snapshot_router/service.py` | `tests/test_wind_snapshot_router.py` |
| 船组窗口匹配 (`crew_window_matcher`) | 船组效用打分、单趟在线重缩放 Softmax、空匹配安全指标、批不变推理与哈希缓存失效 | `src/wind_turbine_index/crew_window_matcher/contracts.py` `src/wind_turbine_index/crew_window_matcher/vessel_matcher.py` `src/wind_turbine_index/crew_window_matcher/service.py` | `tests/test_crew_window_matcher.py` |
| 派船并发台账 (`dispatch_ledger`) | 匹配排序后的临收窗工期临界准入裁定（全量/压缩/硬拦三段边界）、SQLite 原子风机占机与部分唯一索引防双派、`order_id` 幂等重试、派船依据与逐候选留痕、大风撤单联动标记在途单 | `src/wind_turbine_index/dispatch_ledger/contracts.py` `src/wind_turbine_index/dispatch_ledger/admission.py` `src/wind_turbine_index/dispatch_ledger/service.py` | `tests/test_dispatch_ledger.py` |
| 大风撤单引擎 (`storm_revoke_engine`) | 筛选受阵风阈值影响的风机、登记驱逐墓碑并原子签发大风撤单回滚世代与清单；撤单后经可选 `dispatch_ledger` 依赖联动标记受影响派船单 | `src/wind_turbine_index/storm_revoke_engine/contracts.py` `src/wind_turbine_index/storm_revoke_engine/gale_revoker.py` `src/wind_turbine_index/storm_revoke_engine/service.py` | `tests/test_storm_revoke_engine.py` `tests/test_dispatch_ledger.py` |
| 海上对账台账 (`wind_parity_ledger`) | 校验驱逐风机零漏出、装机兆瓦守恒、路由与匹配器 `snapshot_hash` 一致性并落账 | `src/wind_turbine_index/wind_parity_ledger/contracts.py` `src/wind_turbine_index/wind_parity_ledger/ledger_reconciler.py` `src/wind_turbine_index/wind_parity_ledger/service.py` | `tests/test_wind_parity_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | M1 / M2：恰好等于窗口结束时刻 `window_end` 的出海派单仍被视作有效窗口：统一使用半开区间 `[window_start, window_end)` 判定出海窗口归属 | `src/wind_turbine_index/nacelle_slot_feed/marine_window_parser.py:13` | `tests/test_nacelle_slot_feed.py::TestNacelleSlotFeed::test_half_open_marine_window` |
| INV-02 | M4：回溯写入历史海上窗口世代与当前在线世代有效区间重叠：在 `BEGIN IMMEDIATE` 中检测 `[valid_from, valid_until)` 冲突并抛出 `MarineWindowConflict` | `src/wind_turbine_index/wind_snapshot_router/epoch_router.py:35` | `tests/test_wind_snapshot_router.py::TestWindSnapshotRouter::test_overlapping_backdated_epoch_rejected` |
| INV-03 | M4 / M6：大风撤单与常规窗口更新并发提交时发生陈旧指针覆盖：严格校对 `expected_lock_version` 乐观锁并在失配时拒绝 `EpochCasMismatch` | `src/wind_turbine_index/wind_snapshot_router/epoch_router.py:39` | `tests/test_wind_snapshot_router.py::TestWindSnapshotRouter::test_cas_lock_rejects_stale_promotion` |
| INV-04 | M5：极端效用分（±450）输入下 Softmax 溢出 `inf` 或全零除零：采用单趟在线重缩放 Softmax，与 Decimal 参考误差 `<1e-6` | `src/wind_turbine_index/crew_window_matcher/vessel_matcher.py:16` | `tests/test_crew_window_matcher.py::TestCrewWindowMatcher::test_online_softmax_stability_against_decimal` |
| INV-05 | M1：未来气象预报报文（`forecast_issued_ts > bulletin_cutoff_ts`）泄露进当前索引：在 `inspect_slot_event` 隔离或拒收超前预报，输出 `FORECAST_HORIZON_LEAKAGE` | `src/wind_turbine_index/nacelle_slot_feed/marine_window_parser.py:37` | `tests/test_nacelle_slot_feed.py::TestNacelleSlotFeed::test_future_forecast_leakage_isolated` |
| INV-06 | M5：无可用安全海域窗口时评估 Recall/NDCG/MRR 发生除零崩溃：显式统计 `zero_hit_count` 并返回 `NO_SAFE_WINDOW` / `EMPTY_MATCH_OR_TRUTH` | `src/wind_turbine_index/crew_window_matcher/vessel_matcher.py:82` | `tests/test_crew_window_matcher.py::TestCrewWindowMatcher::test_empty_match_safe_metrics` |
| INV-07 | M5：多船组批量匹配与单船组逐条匹配因共享状态产生分数偏差：每个船组请求独立打分与在线归一，保证 `batch=1` 与 `batch=N` 一致 | `src/wind_turbine_index/crew_window_matcher/service.py:88` | `tests/test_crew_window_matcher.py::TestCrewWindowMatcher::test_single_vs_batch_matching_invariance` |
| INV-08 | M2 / M5：大风撤单推进新世代后，下游船组匹配仍返回旧快照缓存风机：检测到 `snapshot_hash` 变更后自动清空 `_memo` 并重新匹配 | `src/wind_turbine_index/crew_window_matcher/service.py:33` | `tests/test_crew_window_matcher.py::TestCrewWindowMatcher::test_snapshot_hash_change_clears_matcher_memo` |
| INV-09 | M7：临收窗剩余时间不足以覆盖航渡+作业+撤离全流程时的准入边界争议：系统按 `full_required / hard_floor` 三段裁定，临界带确定性最小压缩并附风险标记，低于硬底（边界含等号）直接拦截以防船员滞留海上 | `src/wind_turbine_index/dispatch_ledger/admission.py` | `tests/test_dispatch_ledger.py::TestWindowAdmissionBoundary` |
| INV-10 | M7：多船组并发匹配导致同一风机双派撞机：`BEGIN IMMEDIATE` 原子占机 + 活跃状态风机部分唯一索引，撞机候选顺延；64 单/32 线程与 16 线程测试均恰好 3 张 distinct 占机 | `src/wind_turbine_index/core/sqlite_vault.py::insert_dispatch_order_checked`、`dispatch_ledger/service.py::assign_crew` | `tests/test_dispatch_ledger.py::TestDispatchLedgerConcurrencyAndBoundary::test_16_concurrent_crews_never_double_dispatch_turbine` |
| INV-11 | M7：同单重试重复占机：`order_id` 主键幂等 + 载荷指纹校验，重试回放首单且不新增占机行；并发同键由事务分类为 replay | `src/wind_turbine_index/dispatch_ledger/service.py` | `tests/test_dispatch_ledger.py::TestDispatchLedgerConcurrencyAndBoundary::test_same_order_retry_replays_without_re_occupying` |
| INV-12 | M6/M7：大风撤单生效后须联动标记在途受影响派船单：撤单引擎调用台账 linkage，单事务标记 `GALE_REVOKED` 并登记 `gale_dispatch_linkages`，重试回放标记态；未接线台账时旧引擎行为保持不变（可选依赖） | `src/wind_turbine_index/storm_revoke_engine/service.py::_link_dispatch_orders`、`core/sqlite_vault.py::link_gale_affected_orders` | `tests/test_dispatch_ledger.py::TestStormEngineDispatchLinkageWiring`、`test_gale_revoke_links_in_transit_orders_and_retry_replays` |

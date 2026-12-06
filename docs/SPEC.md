# 技术规格契约 (`wind_turbine_index`)

## 1. 海洋检修窗口与防穿越契约

- **窗口增量事件 (`MarineSlotEvent`)**：主键 `turbine_id`，序号 `event_seq`，预报发布时间 `forecast_issued_ts`，单机装机容量 `mw_rating > 0`，所需作业船吃水 `required_vessel_draft_m > 0`，安全波高上限 `wave_limit_m > 0`。
- **半开出海窗口**：出海窗口严格定义为半开区间 `[window_start, window_end)`，仅当 `window_start <= dispatch_ts < window_end` 且 `observed_wave_m <= wave_limit_m`、`required_vessel_draft_m <= vessel_max_draft_m` 时允许匹配。
- **气象预报防穿越**：`forecast_issued_ts > bulletin_cutoff_ts` 的未来气象预报增量在接入期被拦截（`FORECAST_HORIZON_LEAKAGE`），确保历史时刻索引不引用未来风速信息。

## 2. 倒排索引段与快照指针契约

- **多维倒排段**：按 `substation_cluster`、MW 分档 `[4.0, 6.0, 8.0, 11.0, 15.0]` 与作业能力标签 `capabilities` 建倒排，自动剔除风速高于 `max_safe_wind_ms` 或处于 `REVOKE / GALE_HOLD` 的风机。
- **WAL 乐观锁切换**：在 SQLite WAL `BEGIN IMMEDIATE` 中比对 `expected_lock_version == actual_lock_version`，同时拒绝生效区间 `[valid_from, valid_until)` 冲突的回溯写入，输出 SHA-256 `snapshot_hash`。
- **下游缓存同步**：`blade_inverted_seg` 与 `crew_window_matcher` 缓存均以 `snapshot_hash` 为失效键，大风撤单生成新哈希后自动清空旧匹配缓存。

## 3. 在线重缩放 Softmax 与评估契约

- **效用公式**：`utility = 8.0 * (c_wave * wave_margin + c_span * span_norm + c_mw * mw_norm)`，单请求独立算分，严格保持 `batch=1` 与 `batch=N` 一致。
- **单趟在线 Softmax**：维护递推局部最大值 `running_max` 与缩放分母 `running_sum`，极端输入（±450）相对 `Decimal` 参考值最大误差 `< 1e-6`。
- **空结果指标保护**：零命中或无预期风机标注请求计入 `zero_hit_count`，输出 `NO_SAFE_WINDOW` / `EMPTY_MATCH_OR_TRUTH` 而不触发除零异常。

## 4. 多船并发派单与临收窗工期准入契约 (`dispatch_ledger`)

- **派船请求 (`DispatchOrderRequest`)**：主键幂等键 `order_id`（缺省派生 `ORD-{req_id}`），关联 `req_id`、`vessel_id` 与第 1 节匹配过滤参数；可选秒级工期覆盖 `transit_duration_s / work_duration_s / evacuation_duration_s / safety_buffer_s` 与各不可压缩下限、`work_compress_floor_ratio`、`allow_compressed`、`require_full_duration`。
- **工期全流程与临界边界**：剩余窗口 `remaining_s = window_end - dispatch_ts`（沿用半开区间 `[window_start, window_end)`）；全流程需求 `full_required_s = transit + work + evacuation + safety_buffer`；硬底 `hard_floor_s = min_transit + work_floor(=work*ratio, 取整) + min_evac + min_safety_buffer`。裁定码：
  - `ADMIT_FULL`：`remaining >= full_required`，原计划放行，`schedule_slack_s = remaining - full_required`；
  - `ADMIT_COMPRESSED`：`hard_floor <= remaining < full_required`（**边界含等号**），按缓冲→作业（不低于 `work_floor`）→航渡下限→撤离下限的固定优先级做最小压缩分配，输出 `compression` 步骤、`risk_flags` 与 `boundary_headroom_s`；
  - `REJECT_WINDOW_BELOW_HARD_FLOOR`：`remaining < hard_floor`，不生成活跃占机，输出 `BLOCKED_WINDOW_DURATION` 终态单与滞留风险依据；
  - `REJECT_FULL_PLAN_REQUIRED` / `REJECT_COMPRESSION_POLICY_DISABLED`：调用方或策略不接受压缩时的临界带拒绝。
- **并发零双派不变式**：派单按 `rank_turbine_matches` 排序逐候选裁定；首个准入候选在 `WindSqliteVault.insert_dispatch_order_checked` 的 `BEGIN IMMEDIATE` 事务内完成 `order_id` 幂等检查、活跃风机占机检查与插入；`dispatch_orders` 上存在部分唯一索引 `ux_dispatch_order_active_turbine(turbine_id) WHERE status IN ('RESERVED','DISPATCHED','IN_TRANSIT') AND turbine_id IS NOT NULL` 作为跨连接/跨进程硬兜底。撞机返回 `CLAIM_COLLISION` 并顺延下一候选；全部候选不可占时落 `BLOCKED` 终态行，结果码 `ALL_TURBINES_OCCUPIED` / `BLOCKED_WINDOW_DURATION` / `NO_SAFE_WINDOW`。
- **同单重试幂等**：同一 `order_id` 的重复请求（含并发竞态落败者）回放首条持久化派船单（`IDEMPOTENT_REPLAY`、同一 `turbine_id`、不新增行、不二次占机）；`request_fingerprint` 不一致时抛 `IDEMPOTENCY_KEY_CONFLICT`。
- **大风撤单联动**：`StormRevokeEngineService` 成功签发撤单清单后调用 `DispatchLedgerService.link_gale_revocation`，在同一 SQLite 写事务内将 `status IN (RESERVED, DISPATCHED, IN_TRANSIT)` 且 `turbine_id ∈ revoked_turbines` 的派船单更新为 `GALE_REVOKED`，回写 `alert_id / manifest_id / revoke_reason / linked_ts`，并写入 `gale_dispatch_linkages`（含 `affected_order_ids` 与 `in_transit_order_ids`）；终态释放部分唯一索引占机。被联动标记单的同 `order_id` 重试回放 `GALE_REVOKED` 记录。
- **结果可交待**：`DispatchAssignmentOutcome.as_dict()` 必须包含 `outcome_code`、`selected_turbine_id`、`verdict`（完整工期算式/分配/依据）、`attempts`（每候选 `admission_code + claim_outcome + reason`）、`candidates`（完整排序）与 `order`（持久化台账），所有裁定均带机器可读 `basis` 规则行。

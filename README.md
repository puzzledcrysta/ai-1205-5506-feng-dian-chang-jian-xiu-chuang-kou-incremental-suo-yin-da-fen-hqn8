> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 风电场检修窗口增量索引与大风撤单回滚 (`wind_turbine_index`)

面向海上风电场运维出海窗口调度与机组检索的纯 Python 3.11 标准库后端引擎，覆盖海洋检修窗口增量接入、机组机型与吃水波高倒排段构建、阵风预警墓碑驱逐、SQLite WAL 快照世代原子指针切换、大风预警撤单回滚、**多船并发派单的风机原子占机与临收窗工期临界准入裁定、同单重试幂等、大风撤单联动标记在途派船单**以及跨模块对账稽核。

## 运行环境

- Python 3.11+（零第三方依赖，纯标准库）
- 默认 HTTP 服务端口：`18506`（容器内 `8000`）

## 常用指令

```bash
# 运行海上窗口增量、船组匹配、大风撤单回滚与对账演示
PYTHONPATH=src python3 -m wind_turbine_index.cli demo

# 运行脏数据退化演示（未来气象预报穿越拦截、陈旧锁冲突、空匹配安全指标）
PYTHONPATH=src python3 -m wind_turbine_index.cli degraded

# 运行多船并发派单 + 临收窗工期临界准入 + 大风联动标记演示（含 10 项不变量自检）
PYTHONPATH=src python3 -m wind_turbine_index.cli dispatch-demo

# 启动 HTTP JSON 服务
PYTHONPATH=src python3 -m wind_turbine_index.server --bind 127.0.0.1 --port 18506

# 执行单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

## 派船台账与临界窗口准入（`dispatch_ledger`）

- **工期全流程模型**：剩余窗口 `remaining_s = window_end - dispatch_ts` 必须覆盖 `航渡 transit + 检修作业 work + 撤离 evacuation + 安全缓冲 buffer`。策略见 `configs/wind_schedule_rules.json` 的 `dispatch_admission`（秒级，可按单覆盖）。
- **系统裁定临界边界（边界含等号）**：
  - `remaining >= full_required` → `ADMIT_FULL`，按计划工期放行；
  - `hard_floor <= remaining < full_required` → `ADMIT_COMPRESSED`，按“先压安全缓冲、再在 `work_compress_floor_ratio` 下限内压缩作业、最后触及航渡/撤离物理下限”的确定性最小压缩分配放行，并回传压缩步骤与风险标记（`WORK_DURATION_COMPRESSED` 等）及完整依据；
  - `remaining < hard_floor` → `REJECT_WINDOW_BELOW_HARD_FLOOR` 直接拦下（即使极限压缩也跑不完航渡+撤离，避免船员滞留海上）；
  - `require_full_duration=true` 或策略关闭压缩时，临界带返回 `REJECT_FULL_PLAN_REQUIRED` / `REJECT_COMPRESSION_POLICY_DISABLED`。
- **多船并发不双派**：派单按效用排序逐候选裁定，首个“工期可准入且未被占用”的风机在 SQLite `BEGIN IMMEDIATE` 事务内写入 `dispatch_orders`，并由 `status IN ('RESERVED','DISPATCHED','IN_TRANSIT')` 上的**部分唯一索引** `ux_dispatch_order_active_turbine` 兜底；撞机候选记录 `CLAIM_COLLISION` 并自动顺延下一排名候选。
- **同单重试幂等**：`order_id` 为主键幂等键，重试原样回放首单结果（同一风机、不新增占机行）；同一 `order_id` 携带不同载荷返回 `IDEMPOTENCY_KEY_CONFLICT`。
- **大风撤单联动**：撤单清单签发后，引擎经 `DispatchLedgerService.link_gale_revocation` 将所有目标风机上的活跃/在途派船单原子标记为 `GALE_REVOKED`（回写 `alert_id/manifest_id/linked_ts`，登记 `gale_dispatch_linkages`），其占机 claim 同步释放；被标记单的同单重试回放 `GALE_REVOKED` 记录，不重复占机。
- 每次派船输出 `outcome_code / selected_turbine_id / verdict（工期算式与边界依据）/ attempts（逐候选准入与占机结果）/ candidates（完整排序）/ order（持久化派船单）/ basis`，派船结果与依据可审计。

## HTTP 接口列表

- `GET /healthz`：存活探针与当前活跃世代指针
- `GET /routes`：导出全部 HTTP 路由
- `POST /wind/slots/ingest`：接入检修窗口增量流并检查未来预报穿越
- `POST /wind/epoch/promote`：构建倒排段并原子推进活跃世代快照
- `POST /wind/gale/revoke`：触发大风预警撤单回滚并签发撤单清单（响应含 `dispatch_linkage` 派船单联动标记报告）
- `POST /wind/crews/match`：按升压站集群、装机兆瓦、船舶吃水与实测浪高匹配风机窗口（只排序，不占机）
- `POST /wind/dispatch/orders`：匹配排序 + 临收窗工期裁定 + 原子占机派单；单对象返回 `assignment`，`{"orders": [...]}`（或 `{"requests": [...]}`）批量返回 `outcomes`；同 `order_id` 重试幂等回放
- `GET /wind/dispatch/orders?status=...`：查询派船单台账（可按状态过滤）
- `POST /wind/dispatch/transitions`：派船单生命周期推进 `in_transit / complete / cancel`
- `GET /wind/dispatch/linkages`：查询大风撤单与派船单联动标记记录
- `POST /wind/tombstones/purge`：清理超风速与撤单风机墓碑
- `GET /wind/parity/report`：生成跨模块对账报告与世代历史

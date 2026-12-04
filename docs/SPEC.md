# 系统规约与数据契约（SPEC）

## 1. 架构分层与无环依赖（DAG）

`realtime_ctr_feast` 采用 Python 3.11 纯标准库实现，所有持久化状态通过 SQLite WAL（`PRAGMA journal_mode=WAL`）落地。7 个业务模块按严格有向无环图组织，跨模块引用仅限 `__init__.py`、`contracts.py`、`service.py` 公开接口：

```text
M1 event_watermark_intake ──┐
                            ├──▶ M2 late_click_quarantine ──┐
M3 operator_version_router ─┼───────────────────────────────┼──▶ M4 sequence_window_agg ──┐
                            │                               │                              ├──▶ M6 ctr_batch_packager ──┐
                            │                               └──▶ M5 coldstart_prior_fill ──┘                            │
                            └───────────────────────────────────────────────────────────────────────────────────────────┴──▶ M7 feast_lineage_log
```

## 2. SQLite WAL 核心表结构

| 表名 | 所属模块 | 关键字段与约束 |
| --- | --- | --- |
| `feast_watermarks` | M1 | `channel_id PRIMARY KEY`, `watermark_ms`（单调不降）, `allowed_lateness_ms`, `accepted_count`, `late_count` |
| `ad_stream_events` | M1 | `event_id PRIMARY KEY`, `dedup_key UNIQUE`, `user_id`, `event_ts_ms`, `dwell_ms`, `bucket_start_ms`, `bucket_end_ms` |
| `late_click_quarantine` | M2 | `event_id PRIMARY KEY`, `watermark_at_arrival_ms`, `lateness_ms`, `quarantine_reason`, `decay_weight`, `backfill_eligible`, `replayed_offline` |
| `operator_versions` | M3 | `PRIMARY KEY (operator_name, version_tag)`, `effective_from_ms`, `effective_to_ms`, `params_json`, `config_hash`, `is_active` |
| `ctr_prior_hierarchy` | M5 | `PRIMARY KEY (entity_level, entity_id)`, `parent_level`, `parent_id`, `impressions`, `clicks`, `retired`（撤权退役标记，退役节点被层级回退跳过） |
| `ctr_prior_contributions` | M5 | `PRIMARY KEY (entity_level, entity_id, advertiser_id)`，按广告主拆分的先验贡献台账，支撑撤权精确扣减 |
| `advertiser_withdrawals` | M5 | `withdrawal_id PRIMARY KEY`, `advertiser_id`, `scope_policy`（scoped/recompute）, `status`（pending/completed/rolled_back）, 受影响节点与撤销量 JSON |
| `ctr_batch_publications` | M6/M7 | `batch_id PRIMARY KEY`, `lineage_commit_seq`, `status`, `withdrawal_id`, `published_at_ms`，批次发布事实只追加不修改 |
| `feast_lineage_commits` | M7 | `commit_seq AUTOINCREMENT`, `batch_id UNIQUE`, `operator_version`, `config_hash`, `watermarks_json`, `quarantine_snapshot_json`, `prev_lineage_hash`, `lineage_hash` |

## 3. HTTP API 契约

服务监听 `0.0.0.0:8000`（Docker Compose 默认宿主机端口 `18214`），全部请求与响应使用 UTF-8 JSON：

| 方法与路径 | 说明 | 状态码 |
| --- | --- | --- |
| `GET /healthz` | 返回服务状态、SQLite `journal_mode`、已注册算子数与血缘链校验结果 | `200` |
| `GET /routes` | 返回完整路由清单与能力说明 | `200` |
| `POST /api/events/ingest` | 写入广告流事件（可选携带 `prior_hierarchy`），自动分流迟到点击至隔离表 | `200` / `400` |
| `POST /api/operators/activate` | 注册或切换激活的特征算子版本，窗口重叠返回 `409 Conflict` | `200` / `400` / `409` |
| `POST /api/features/assemble` | 按当前激活算子组装防时间穿越 CTR 特征批次（可选 `verify_parity=true`）并写入链式血缘；存在未完成撤权时返回 `409 Conflict` | `200` / `400` / `409` |
| `POST /api/withdrawals/begin` | 暂存广告主撤权重算请求（`pending`），不改动先验；未完成期间阻断一切批次发布 | `200` / `400` |
| `POST /api/withdrawals/complete` | 在单个 WAL 事务内应用裁决后的重算计划并置 `completed` | `200` / `400` |
| `POST /api/withdrawals/rollback` | 回滚 `pending` 撤权，先验状态保持不变 | `200` / `400` |
| `POST /api/batches/publish` | 撤权感知的批次发布；可携带 `withdraw_advertiser` 实现撤权与发布同事务原子提交，污染批次返回 `400` | `200` / `400` / `409` |
| `GET /api/withdrawals` | 返回撤权记录、发布事实、已撤广告主集合与未完成撤权清单 | `200` |
| `GET /api/lineage` | 返回链式血缘记录、哈希链完整性校验与可选 `?from_batch=&to_batch=` 版本差异对比 | `200` / `400` |

## 4. 关键不变量

1. **半开分桶不重不漏**：任意时间窗 `[start_ms, end_ms)` 均满足 `start_ms <= ts < end_ms`。
2. **迟到点击物理隔离**：落后 `watermark_ms - allowed_lateness_ms` 的事件仅写入 `late_click_quarantine`，在线聚合严格剔除已隔离 `event_id`。
3. **严格 Point-in-Time**：所有特征序列仅消费 `request_ts_ms - lookback_ms <= event_ts_ms < request_ts_ms` 的历史事件。
4. **数值稳定与冷启动安全**：大偏移或常量停留时长经 Welford 递推得到有限 Z-score；零点击/新广告通过层级贝叶斯先验回退输出 `(0, 1)` 区间内有限 CTR。
5. **批处理与单条推理等价**：动态右填充严格受 `validity_mask` 控制，任意填充哨兵值下批内每行特征向量与单条组装误差 `<= 1e-12`。
6. **撤权重算范围裁决（共享先验隔离）**：撤权前点击已并入类目等上级先验。`scoped` 策略下，仍含其他广告主贡献的共享上级先验原样保留，无关广告主冷启结果不漂移；仅当某上级节点由被撤广告主独占构成时才退役，层级回退跳过退役节点并改用更高层先验。`recompute` 策略按贡献台账精确扣减该广告主份额，扣减到零的节点退役。
7. **撤权后批次零污染**：撤权完成后的新批次不得包含该广告主的直接点击，也不得解析到仅由它构成的退役上级先验；同事务内污染校验失败则整笔回滚，不留血缘或发布痕迹。
8. **未完成撤权不得生效**：撤权与批次发布同时提交时，重算与发布在单个 `BEGIN IMMEDIATE` 事务内原子提交；任何 `pending` 撤权都会阻断发布（`409 Conflict`），未完成批次不能当作已生效结果发出。
9. **已发布批次审计不可变**：`feast_lineage_commits` 与 `ctr_batch_publications` 只追加不更新，撤权重算不修改历史批次的指纹与链式哈希，历史批次可复现且哈希链校验持续通过。

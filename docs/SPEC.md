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
| `ctr_prior_hierarchy` | M5 | `PRIMARY KEY (entity_level, entity_id)`, `parent_level`, `parent_id`, `impressions`, `clicks` |
| `feast_lineage_commits` | M7 | `commit_seq AUTOINCREMENT`, `batch_id UNIQUE`, `operator_version`, `config_hash`, `watermarks_json`, `quarantine_snapshot_json`, `prev_lineage_hash`, `lineage_hash` |

## 3. HTTP API 契约

服务监听 `0.0.0.0:8000`（Docker Compose 默认宿主机端口 `18214`），全部请求与响应使用 UTF-8 JSON：

| 方法与路径 | 说明 | 状态码 |
| --- | --- | --- |
| `GET /healthz` | 返回服务状态、SQLite `journal_mode`、已注册算子数与血缘链校验结果 | `200` |
| `GET /routes` | 返回完整路由清单与能力说明 | `200` |
| `POST /api/events/ingest` | 写入广告流事件（可选携带 `prior_hierarchy`），自动分流迟到点击至隔离表 | `200` / `400` |
| `POST /api/operators/activate` | 注册或切换激活的特征算子版本，窗口重叠返回 `409 Conflict` | `200` / `400` / `409` |
| `POST /api/features/assemble` | 按当前激活算子组装防时间穿越 CTR 特征批次（可选 `verify_parity=true`）并写入链式血缘 | `200` / `400` |
| `GET /api/lineage` | 返回链式血缘记录、哈希链完整性校验与可选 `?from_batch=&to_batch=` 版本差异对比 | `200` / `400` |

## 4. 关键不变量

1. **半开分桶不重不漏**：任意时间窗 `[start_ms, end_ms)` 均满足 `start_ms <= ts < end_ms`。
2. **迟到点击物理隔离**：落后 `watermark_ms - allowed_lateness_ms` 的事件仅写入 `late_click_quarantine`，在线聚合严格剔除已隔离 `event_id`。
3. **严格 Point-in-Time**：所有特征序列仅消费 `request_ts_ms - lookback_ms <= event_ts_ms < request_ts_ms` 的历史事件。
4. **数值稳定与冷启动安全**：大偏移或常量停留时长经 Welford 递推得到有限 Z-score；零点击/新广告通过层级贝叶斯先验回退输出 `(0, 1)` 区间内有限 CTR。
5. **批处理与单条推理等价**：动态右填充严格受 `validity_mask` 控制，任意填充哨兵值下批内每行特征向量与单条组装误差 `<= 1e-12`。

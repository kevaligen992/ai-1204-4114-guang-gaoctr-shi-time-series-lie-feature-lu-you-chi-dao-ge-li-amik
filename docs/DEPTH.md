# 深度与模块验收登记（realtime_ctr_feast）

- 项目名称：`realtime_ctr_feast`（广告 CTR 在线实时序列特征版本路由、迟到埋点隔离与冷启动均值兜底服务）
- 领域：AI/ML - 搜索与推荐
- 形态：纯后端（Python 3.11 标准库 CLI + `ThreadingHTTPServer` HTTP API，无前端页面）
- 核心业务对象：广告请求实时行为序列与特征算子版本表
- 核心交付产物：防时间穿越且带冷启动回退标记的 CTR 特征批次与链式血缘审计日志

## 功能模块

| 编号 | 模块名称 | 核心职责与状态边界 | 核心文件 | 独立测试 |
| --- | --- | --- | --- | --- |
| M1 | `event_watermark_intake` | 广告曝光/点击流接入、分通道单调水位推进与半开时间窗 `[win_start, win_end)` 分桶，落盘 `feast_watermarks` 与 `ad_stream_events` | `src/realtime_ctr_feast/event_watermark_intake/contracts.py` `src/realtime_ctr_feast/event_watermark_intake/watermark_bucketer.py` `src/realtime_ctr_feast/event_watermark_intake/service.py` | `tests/test_event_watermark_intake.py` |
| M2 | `late_click_quarantine` | SQLite WAL 迟到点击隔离表 `late_click_quarantine`，按迟到滞后分类与归因衰减打标，将乱序迟到埋点与在线特征状态物理隔离 | `src/realtime_ctr_feast/late_click_quarantine/contracts.py` `src/realtime_ctr_feast/late_click_quarantine/quarantine_policy.py` `src/realtime_ctr_feast/late_click_quarantine/service.py` | `tests/test_late_click_quarantine.py` |
| M3 | `operator_version_router` | SQLite WAL 特征算子版本注册表 `operator_versions`，生效时间窗重叠冲突拦截与按 `config_hash` 索引的路由缓存失效 | `src/realtime_ctr_feast/operator_version_router/contracts.py` `src/realtime_ctr_feast/operator_version_router/version_registry.py` `src/realtime_ctr_feast/operator_version_router/service.py` | `tests/test_operator_version_router.py` |
| M4 | `sequence_window_agg` | 严格 Point-in-Time 点击序列聚合，拦截 `event_ts_ms >= request_ts_ms` 未来埋点，采用 Welford 单遍方差稳定化缩放停留时长 | `src/realtime_ctr_feast/sequence_window_agg/contracts.py` `src/realtime_ctr_feast/sequence_window_agg/pit_welford_engine.py` `src/realtime_ctr_feast/sequence_window_agg/service.py` | `tests/test_sequence_window_agg.py` |
| M5 | `coldstart_prior_fill` | SQLite WAL 层级先验表 `ctr_prior_hierarchy`（广告 -> 计划 -> 广告主 -> 类目 -> 全局）经验贝叶斯平滑与零点击安全 CTR 兜底评估 | `src/realtime_ctr_feast/coldstart_prior_fill/contracts.py` `src/realtime_ctr_feast/coldstart_prior_fill/hierarchical_bayes.py` `src/realtime_ctr_feast/coldstart_prior_fill/service.py` | `tests/test_coldstart_prior_fill.py` |
| M6 | `ctr_batch_packager` | 动态序列右填充与显式 1/0 有效位掩码归约，确保批次组装结果与单条请求独立推理在 `1e-12` 内严格一致 | `src/realtime_ctr_feast/ctr_batch_packager/contracts.py` `src/realtime_ctr_feast/ctr_batch_packager/masked_batch_packer.py` `src/realtime_ctr_feast/ctr_batch_packager/service.py` | `tests/test_ctr_batch_packager.py` |
| M7 | `feast_lineage_log` | SQLite WAL 链式 SHA-256 血缘审计表 `feast_lineage_commits` 与原子 JSON 清单，跨模块汇集水位、隔离统计与算子版本快照 | `src/realtime_ctr_feast/feast_lineage_log/contracts.py` `src/realtime_ctr_feast/feast_lineage_log/lineage_ledger.py` `src/realtime_ctr_feast/feast_lineage_log/service.py` | `tests/test_feast_lineage_log.py` |

## 工程深度与陷阱登记（TRAP）

| 陷阱编号 | 对应问题场景 | 防护机制 | 处理位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| TRAP-23 | 时间窗口右端点重复统计与边界归属错位 | 统一使用半开区间 `[win_start, win_end)` 分桶与切片，边界时刻 `t == win_end` 严格落入下一窗口 | `src/realtime_ctr_feast/event_watermark_intake/watermark_bucketer.py:15` | `tests/test_event_watermark_intake.py::TestEventWatermarkIntake::test_half_open_boundary_no_double_count_trap23` |
| TRAP-25 | 同名特征算子多版本生效时间窗重叠导致路由歧义 | 注册前基于半开区间 `[effective_from_ms, effective_to_ms)` 检测相交并抛出 `OperatorConflictError`，允许首尾相接 | `src/realtime_ctr_feast/operator_version_router/version_registry.py:42` | `tests/test_operator_version_router.py::TestOperatorVersionRouter::test_overlapping_effective_window_rejected_trap25` |
| TRAP-32 | 大偏移停留时长方差灾难性相消与常数序列除零 | 使用 Welford 单遍递推计算均值/方差并对 `std <= eps` 返回有限 `0.0` Z-score，避免 `NaN`/`Inf` | `src/realtime_ctr_feast/sequence_window_agg/pit_welford_engine.py:19` | `tests/test_sequence_window_agg.py::TestSequenceWindowAgg::test_welford_large_offset_numerical_stability_trap32` `tests/test_sequence_window_agg.py::TestSequenceWindowAgg::test_welford_constant_sequence_zero_variance_safe_trap32` |
| TRAP-42 | 在线序列聚合混入请求时刻及之后的未来埋点造成时间穿越 | 严格约束 `event_ts_ms < request_ts_ms` 过滤并统计 `future_leak_blocked_count`，严格模式抛出 `TemporalLeakError` | `src/realtime_ctr_feast/sequence_window_agg/pit_welford_engine.py:84` | `tests/test_sequence_window_agg.py::TestSequenceWindowAgg::test_point_in_time_blocks_future_and_simultaneous_events_trap42` |
| TRAP-43 | 冷启动零点击广告主与全负例切片评估触发除零或 `NaN` | 层级 Beta-Binomial 贝叶斯收缩回退并标记 `used_fallback`；零正例评估切片返回 `calibration_ratio=None` 与有限 logloss | `src/realtime_ctr_feast/coldstart_prior_fill/hierarchical_bayes.py:85` `src/realtime_ctr_feast/coldstart_prior_fill/hierarchical_bayes.py:142` | `tests/test_coldstart_prior_fill.py::TestColdStartPriorFill::test_zero_click_cold_advertiser_safe_fallback_trap43` `tests/test_coldstart_prior_fill.py::TestColdStartPriorFill::test_empty_positive_calibration_slice_safe_trap43` |
| TRAP-53 | 动态序列右填充污染批内均值/L2 统计，导致批处理与单条推理漂移 | 显式传递 1/0 `validity_mask` 执行严格掩码归约，确保任意 `pad_value` 下批与单条差异 `<= 1e-12` | `src/realtime_ctr_feast/ctr_batch_packager/masked_batch_packer.py:59` | `tests/test_ctr_batch_packager.py::TestCtrBatchPackager::test_batch_vs_single_exact_invariance_under_dynamic_padding_trap53` |
| TRAP-54 | 算子版本切换或参数更新后路由缓存仍命中旧编译参数 | 以规范化参数 `config_hash` 作为缓存键并在切换/更新时即时淘汰旧项，返回 `cache_hit=False` 与新衰减常数 | `src/realtime_ctr_feast/operator_version_router/version_registry.py:76` | `tests/test_operator_version_router.py::TestOperatorVersionRouter::test_config_hash_cache_invalidation_on_version_switch_trap54` `tests/test_operator_version_router.py::TestOperatorVersionRouter::test_config_hash_invalidation_on_param_update_trap54` |

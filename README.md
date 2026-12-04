> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# realtime_ctr_feast

广告 CTR 在线实时序列特征版本路由、迟到埋点隔离与冷启动均值兜底服务（Python 3.11 纯标准库实现）。

## 核心能力

- **实时水位与半开分桶（`event_watermark_intake`）**：按通道维护单调递增事件时间水位，基于 `[win_start, win_end)` 半开时间窗消除边界双计，自动分离准时事件与迟到埋点。
- **迟到点击隔离表（`late_click_quarantine`）**：通过 SQLite WAL 独立隔离表沉淀乱序迟到点击，按归因滞后区分可离线回放与超期丢弃，防止迟到点击污染在线 CTR 分子。
- **特征算子版本路由（`operator_version_router`）**：校验同名算子半开生效窗口无重叠冲突，并以规范化参数 `config_hash` 作为路由缓存键，在版本切换或参数变更时自动失效旧缓存。
- **Point-in-Time 序列聚合与 Welford 缩放（`sequence_window_agg`）**：严格拦截 `event_ts_ms >= request_ts_ms` 的未来事件，采用 Welford 单遍方差递推稳定处理大偏移与零方差停留时长序列。
- **层级贝叶斯冷启动兜底（`coldstart_prior_fill`）**：沿 `ad -> campaign -> advertiser -> category -> global` 层级收缩估计平滑 CTR，附带回退层级标记，并支持零正例切片安全评估。
- **广告主撤权重算与共享先验裁决（`withdrawal_recalc` / `WithdrawalBatchCoordinator`）**：基于按广告主拆分的贡献台账，在 `scoped`（保留共享上级先验、仅退役独占节点，无关广告主冷启不漂移）与 `recompute`（精确扣减份额）两种策略下重算；撤权两阶段 `pending/completed/rolled_back` 阻断未完成发布，撤权后批次拒绝直接点击与退役先验，撤权与批次发布支持同事务原子提交，历史批次血缘只追加、可复现。
- **动态掩码批次打包（`ctr_batch_packager`）**：对变长行为序列执行右填充与显式 1/0 有效位掩码归约，保证批量特征组装与单条请求推理结果精确等价。
- **链式血缘审计日志（`feast_lineage_log`）**：将各通道水位快照、隔离表统计、激活算子版本及 `config_hash` 写入链式 SHA-256 血缘表与原子 JSON 清单，支持版本切换差异对比与篡改检测。

## 快速开始

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 演示与退化场景自检

```bash
# 正常流接入 -> 迟到点击隔离 -> 算子 v1->v2 切换 -> 血缘差异对比
PYTHONPATH=src python3 -m realtime_ctr_feast.cli demo

# 脏数据/退化场景：时间穿越拦截、大偏移 Welford、零点击冷启动、窗口冲突、批单条等价校验
PYTHONPATH=src python3 -m realtime_ctr_feast.cli degraded

# 广告主撤权重算：begin 暂存（阻断发布）-> complete 应用 / rollback 回滚 -> list 审计
PYTHONPATH=src python3 -m realtime_ctr_feast.cli withdraw --db /tmp/feast.sqlite3 --action begin --advertiser adv_x --scope-policy scoped
PYTHONPATH=src python3 -m realtime_ctr_feast.cli withdraw --db /tmp/feast.sqlite3 --action complete --withdrawal-id <wd_id>
PYTHONPATH=src python3 -m realtime_ctr_feast.cli withdraw --db /tmp/feast.sqlite3
```

### 3. 启动 HTTP 服务

```bash
PYTHONPATH=src python3 -m realtime_ctr_feast.api --host 127.0.0.1 --port 18214
```

健康检查与常用接口：

```bash
curl -s http://127.0.0.1:18214/healthz
curl -s http://127.0.0.1:18214/routes
curl -s http://127.0.0.1:18214/api/lineage
```

### 4. 容器化运行

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18214/healthz
```

## 文档与目录

- [系统规约与数据契约](docs/SPEC.md)
- [模块清单与深度陷阱登记](docs/DEPTH.md)
- `configs/ctr_feast.json`：默认时间窗、迟到容忍阈值、冷启动先验与默认算子配置
- `sample_data/`：正常广告流、版本切换迟到点击流与退化边界测试样例

# 用户复购/流失预测与精准营销 —— 课程大作业报告

> 方法主线：第 7 章「落地五步法」（业务问题 → 数据来源 → 理解与链路设计 → 计算实现 → 验证评估）
> 评分对齐：双链路跑通 50% · 预测/触发分析 30% · 数据档案 20%
> 数据署名：Olist, Brazilian E-Commerce Public Dataset, Kaggle, CC BY-NC-SA 4.0（仅课程学习/研究使用）

## 0. 一页纸结论

- **双链路已跑通**：CSV 回放模拟器 → MQTT（Mosquitto，`olist-order-events`，QoS1）→ 桥接器 → Kafka（`olist-events`，8 分区，key=`customer_unique_id`）→ **Flink 实时链**（PyFlink 1.17.2，事件时间 + Watermark + keyBy + 事件时间定时器 + 滑动窗口 → `olist-marketing-trigger`）与 **Spark 离线链**（Spark 3.5.7 清洗 → 用户特征 Parquet → Spark MLlib 建模 → 策略层 → Streamlit 看板）。
- **模型**：固定 120 天窗口复购是极度不平衡问题（正样本 ~1%）。时间外验证上 随机森林 最优：AUC 0.696、**PR-AUC 0.068（随机基线 0.009，约 7 倍）**、KS 0.282、**Lift@Top10% = 3.18**。
- **实时触发**：6 条营销规则；3 天切片回放实验共 172 条触发（含 37 条差评挽回，与离线真值 37 完全一致）；支付超时阈值 30min→5min：延迟 1800s→300s，但误报率 42%→80%；注入 5 类脏数据后死信 2 条、重复报文被幂等去重。
- **策略**：Top 2000 精准挽回名单 ROI 234%（对比全量无差别发券 −15%）。

---

## 1. 业务问题

电商平台老客复购低：全周期复购用户仅 3.0%（2,801/93,358），固定 120 天窗口内复购率约 1%。目标：**在截点 T 用历史行为预测"(T, T+120d] 是否会复购/流失"，并用实时事件流在关键时机（支付超时、配送超时、差评、高价值沉默、连单）触发营销动作**。

- 代价不对称（对齐第 7 章思想）：**漏报**（一个会流失的高价值用户没被挽回，损失其未来价值 C_FN=300 BRL）≫ **错报**（券/触达成本 C_FP=15 BRL）→ 阈值偏召回、按期望代价 `FN×C_FN + FP×C_FP` 选阈值。
- 指标：不用准确率（全猜"不复购"也有 99% 准确率）；用 ROC-AUC、PR-AUC、KS、Recall@TopK、Lift@TopK。

## 2. 数据来源

完整数据档案见 [`data/data_profile.md`](data/data_profile.md)（来源/许可/9 表字段字典/缺陷/合规边界/标签口径）。

- Kaggle `olistbr/brazilian-ecommerce`，9 个 CSV（99,441 订单、96,096 用户、2016-09 ~ 2018-10），CC BY-NC-SA 4.0。
- 关键口径：用户主键 `customer_unique_id`（`customer_id` 每单一个）；收入只计 delivered；时间字段为字符串需显式解析。
- 无点击流 → 实时链回放**订单生命周期事件**：`created → approved → shipped → delivered → reviewed`（由 Spark 拼装成 `output/order_events/`，484,907 条）。

## 3. 理解与链路设计

```
CSV 事件回放模拟器 ──MQTT(QoS1, olist-order-events)──▶ 桥接器 ──▶ Kafka olist-events (8 分区, key=user)
                                                                     │
            ┌────────────────────────────────────────────────────────┴───────────────────────┐
            ▼ 实时链（Flink，毫秒~秒级）                                                ▼ 离线链（Spark，T+1）
  PyFlink: 事件时间+Watermark(15min) → keyBy(customer_unique_id)       清洗(去重/解析/关联) → 用户特征表(Parquet)
    → 死信分支 → olist-dead-letter                                     → MLlib (LR/RF/GBT, weightCol) → churn_scores
    → 定时器规则 R1–R5 + 滑动窗口规则 R6                                → 策略层(四象限/RFM/名单/ROI)
    → Kafka olist-marketing-trigger ──▶ triggers_demo.csv ──▶ 看板      ──┐         │
                                                                          ▼         ▼
                                                          Streamlit 看板（5 页签）
```

- **为什么双链路**：实时链要"快"，状态要轻（定时器 + 短滑窗）；离线链路要"全"，可回溯重算（180 天窗口特征、趋势斜率）。两条链共享同一份 Kafka 数据，互不拖累。
- 启动顺序（反了丢数据）：建 topic → Mosquitto → 桥接器 → 模拟器。

## 4. 计算实现

### 4.1 Spark 离线链

| 脚本 | 产出 | 说明 |
|---|---|---|
| `spark_offline/01_eda.py` | `output/eda/` | 表规模、缺失、重复、阶段时长、复购间隔、T/W 扫描 |
| `spark_offline/02_features.py` | `output/cleaned_orders` `output/user_features` `output/user_labels` `output/order_events` | 清洗 + 33 数值特征 + 3 类别特征（州/品类/…），两个截点 T1=2018-02-28、T2=2018-03-31 |
| `spark_offline/03_train.py` | `output/churn_scores` `model_metrics.json` `feature_importance.csv` `threshold_analysis.csv` `valid_predictions.csv` | StringIndexer+OneHot+StandardScaler + LR/RF/GBT（weightCol 平衡类别） |
| `spark_offline/04_strategy.py` | `output/strategy/*` | 四象限、RFM 8 类、挽回名单、ROI 情景 |

**EDA 定口径（`output/eda/`）**：支付确认 created→approved 中位数 20 分钟（P75 14.5h、P90 34.6h，boleto 支付慢是长尾）；签收中位数 10.2 天；超时签收率 8.1%；复购间隔中位数 29.4 天（含大量同日拆单）；T2=2018-03-31/W=120d：36,921 样本，340 正样本（0.92%）。2018-09 后订单接近 0（尾部截断）→ 不参与训练/验证。

**特征**（只用 ≤T 的 delivered 订单，防标签泄漏）：R/F/M（近 180 天 + 全周期）、首末购跨度、平均购买间隔与标准差、间隔/金额趋势斜率（最小二乘）、支付方式占比、分期、运费占比、品类集中度、评价均分/差评率、配送延迟率、州、活跃月数、取消单数等。特征字典见 `spark_offline/02_features.py` 顶部列表与 `output/feature_importance.csv`。

**模型评估（时间外验证 T2）**：

| 模型 | train AUC | valid AUC | valid PR-AUC | KS | Recall@Top10% | Lift@Top10% |
|---|---|---|---|---|---|---|
| 逻辑回归（基线） | 0.7113 | 0.6723 | 0.0313 | 0.2462 | 26.2% | 2.62 |
| 随机森林（选中） | 0.7750 | 0.6962 | **0.0676** | 0.2815 | 31.8% | 3.18 |
| GBT | 0.8845 | 0.7349 | 0.0401 | 0.3774 | 33.8% | 3.38 |

- 选模按验证集 PR-AUC（不平衡下比 AUC 更敏感）→ **RF**。Top15 特征重要度：`span_days / avg_interval_days / tenure_days / recency_days / freight_ratio / std_interval_days / freq_all / avg_items / max_order_value / monetary_180 …`（`output/feature_importance.csv`）。
- GBT train AUC 0.88 vs valid 0.73 → 过拟合，故未选。
- 代价最优阈值 0.651（覆盖 0.77% 用户），验证集 Recall 10.3%、Precision 12.3%（随机基线 0.92%，约 13 倍命中）；阈值-覆盖率曲线见看板页签⑤。
- 风险分层（按概率分位）：高 Top5%（1,847 人，实际复购率 3.63%）/ 中 5–20%（1.52%）/ 低 80%（0.64%）→ 相对全量 0.92% 有 3.9 倍/1.65 倍/0.7 倍区分度。
- 局限：模型用 weightCol，概率绝对值偏高（均值 0.46），只看排序；固定窗口复购信号弱（多数用户仅 1 单），PR-AUC 绝对值低是数据本质，报告如实呈现。

### 4.2 Flink 实时链（`flink_realtime/flink_trigger.py`）

事件时间 + `WatermarkStrategy.for_bounded_out_of_orderness(15min)` + `keyBy(customer_unique_id)`：

| 规则 | 逻辑 | 阈值依据 |
|---|---|---|
| R1 支付超时提醒 | created 后注册定时器，approved 撤销；到期未付触发 | 参数 `--payment-timeout-min`（EDA 中位数 20min，P90 34.6h；实验 30 vs 5min） |
| R2 配送超时关怀 | created 时按 estimated 当日 24:00 注册定时器，到期未签收触发 | 超时签收率 8.1% |
| R3 超时签收补偿 | delivered 晚于承诺送达日触发（已被 R2 提醒过的不重复） | 同上 |
| R4 差评挽回 | reviewed 且 score ≤ 2 立即触发，高价值用户升为高优先级 | EDA 差评率 ~14.5% |
| R5 高价值复购提醒 | 高价值用户 delivered 后注册 30 天定时器；期间有新 created 则撤销 | 复购间隔中位数 29.4 天 |
| R6 连单礼遇 | 滑动事件时间窗口（30min，步长 5min）内 ≥2 笔不同订单 created | 同日拆单普遍（间隔 P25=0 天） |

- 状态：`MapState` 保存 pay/deliver/repurchase deadline、order_info、`seen`（按 `order_id|event_type|event_time` 幂等去重，处理 QoS1 重发）；`delivery_alerted` 防重复。
- 死信分支：缺 `customer_unique_id`、未知事件类型、JSON 损坏 → Kafka `olist-dead-letter`（不静默丢数据）。
- 输出：Kafka `olist-marketing-trigger`（trigger_id/rule/priority/event_time/trigger_time/delay_sec/detail/suggestion）。
- Checkpoint 15s，存储改文件系统（`file:///tmp/flink-checkpoints`），AT_LEAST_ONCE。

**对照实验（`replay/run_experiment.py` 一键编排；结果 `output/experiments/comparison.md`）**
回放 2018-01-01 ~ 01-03 切片（1,892 条事件，约 9 万倍加速，限速 1000 条/秒保护 MQTT 队列）：

| 实验 | 配置 | 触发合计 | 关键结果 |
|---|---|---|---|
| `baseline` | 支付超时 30min，窗口 30min | 172 | 差评 37（真值 37 ✓）、支付超时 133（延迟 1800s）、连单 2 |
| `compare_5min` | 支付超时 5min，窗口 5min | 176 | 支付超时 138（延迟 **300s**），真值误报率 **80%** vs 基线 **42%**；连单 1 |
| `dirty_inject` | 注入 dup_qos1 / clock_drift / id_missing / field_missing / out_of_order | 135 + 死信 2 | 缺 ID 进死信；重复被去重（差评仍 37）；时钟倒流事件被水位线判迟到丢弃 |

结论：阈值越小告警越早但误报越多（会付款的人也被催）→ 阈值/窗口是业务参数，由错报/漏报代价决定，与第 7 章 CNC 实验同构。

### 4.3 策略层（`spark_offline/04_strategy.py`）

- **四象限**（价值 P75 × 流失风险 P80）：高价值高流失=重点挽回；高价值低流失=维护防流失；低价值高流失=低成本自动化；低价值低流失=自然运营。
- **RFM 8 类**：R≤90 天 / F≥2 单 / M≥P75 → 重要价值/发展/保持/挽留、一般价值/发展/保持/挽留（见 `output/strategy/rfm_summary.csv`）。
- **挽回名单**：`expected_net = p × 客单价×2 × 10% − 15`，高流失风险 7,385 人中 expected_net>0 的 2,482 人 → `campaign_list.csv`。
- **ROI**：Top 2000 成本 30,000、预期挽回 GMV 100,199、净收益 70,199、**ROI 234%**；全量发券 36,921 人成本 553,815、净收益 −84,960、ROI −15.3%。情景表 `roi_scenarios.csv`。
- 因果边界：以上是相关性与机理支持；response_rate 是假设，真实效果必须 A/B 实验验证。

### 4.4 应用层（`dashboard/streamlit_app.py`）

五个页签：① 数据总览（月度订单、状态、评价分布、数据档案要点）② 用户分层与流失概率（概率分布、风险分层、四象限散点、RFM）③ 策略名单（名单表、ROI 情景）④ 实时触发流（规则/延迟/明细）⑤ 模型评估（模型对比、ROC/PR、特征重要度、阈值-覆盖率-代价）。启动：`streamlit run dashboard/streamlit_app.py --server.port 8501 --server.address 0.0.0.0`，Windows 浏览器打开 http://localhost:8501。

## 5. 验证评估

### 5.1 复现步骤

```bash
# WSL (Ubuntu-22.04)
bash /mnt/e/dev/bin/start-services.sh
cd /mnt/c/Users/AetherSeptum/Desktop/deskfile/bigdata_project
spark-submit --master spark://localhost:7077 spark_offline/01_eda.py
spark-submit --master spark://localhost:7077 spark_offline/02_features.py
spark-submit --master spark://localhost:7077 spark_offline/03_train.py
python spark_offline/04_strategy.py
python replay/run_experiment.py --name baseline     --watermark-sec 900
python replay/run_experiment.py --name compare_5min --watermark-sec 900 --payment-timeout-min 5 --window-minutes 5
python replay/run_experiment.py --name dirty_inject --watermark-sec 900 --inject dup_qos1,clock_drift,id_missing,field_missing,out_of_order
python replay/analyze_experiments.py
streamlit run dashboard/streamlit_app.py --server.port 8501 --server.address 0.0.0.0
```
手动顺序演示：`kafka-topics.sh --create ...` → `mosquitto -p 1883` → `python replay/mqtt_to_kafka_bridge.py` → `python replay/olist_event_simulator.py --from-date 2018-01-01 --to-date "2018-01-03 23:59:59" --speed max`。

### 5.2 踩坑记录（答辩可讲）

1. **PyFlink `from_source` 忽略 Python TimestampAssigner**：水位线永远停在 `Long.MIN_VALUE`，所有定时器堆到作业结束才触发。正确写法：`from_source(source, WatermarkStrategy.no_watermarks(), ...)` 再 `.assign_timestamps_and_watermarks(...)`（PyFlink 自动生成 Extract-Timestamp → Java 水位线 → Remove-Timestamp 适配）。
2. **Checkpoint 默认内存存储上限 5MB**：状态稍大就 `CheckpointException` 并重启循环 → `set_checkpoint_storage_dir("file:///tmp/flink-checkpoints")`。
3. **压缩回放的"假乱序"**：2 个月事件压缩到约 1 分钟，Kafka 多分区预取交错使"取最大时间戳"的水位线跑到慢分区前面 → 限制 `max.poll.records=10`、`max.partition.fetch.bytes=1024`、单并行度，Watermark 15min；水位线容忍会放大有效判定阈值（配置阈值 + 15min）。
4. **MQTT 队列溢出**：模拟器 5.7k 条/秒 > 桥接器 1.2k 条/秒，Mosquitto 默认 `max_queued_messages=1000` 丢消息（65,616→36,134）→ 模拟器限速 `--max-rate 1000`，桥接器/模拟器计数对齐。
5. **paho-mqtt 2.x 回调 API** 与 1.x 不同；**kafka-python 3.x** 不认 `buffer_memory` 配置。
6. **中文/编码**：`product_category_name_translation.csv` 带 BOM 列名；Windows 控制台 GBK 需 `PYTHONIOENCODING=utf-8`。

### 5.3 数据量 × 100 哪里先崩（答辩推演）

- **先崩 I/O 与消息缓冲**：MQTT 单 broker 吞吐、桥接器单进程转发（当前 ~1.2k 条/秒）→ 需要多桥接器实例/批量发送（MQTT 5 shared subscription、Kafka producer batching、acks 调优）。
- **其次 Flink 状态与水位线**：`seen` MapState 无限增长 → 必须加 State TTL / RocksDB；并行度提升后多分区水位线对齐变难、乱序容忍与告警延迟的权衡更尖锐；Checkpoint 时间变长。
- **Kafka 分区数**：8 分区 × key=user 的倾斜（大客户）→ 增加分区并重新评估 key 设计；监控 lag。
- **Spark 离线链**：99k → 9.9M 订单，特征表约 3,600 万用户行，需分区表/增量特征与分桶；数据倾斜（大客户）可用 salting。
- **时钟一致性**：多采集源时区/漂移问题放大（本实验注入的 clock_drift 即缩影）。

### 5.4 局限

- 固定 120 天窗口复购率仅 ~1%，模型区分度有限（PR-AUC 0.068）；多数用户只有 1 单，特征信号弱。
- 概率未校准（weightCol），策略层只用排序/分位。
- 实时实验为 3 天切片（性能原因），未回放全量 2 个月；规则在真实流量下需回压测。
- 因果：策略 ROI 基于假设响应率，需 A/B 实验。

### 5.5 截图清单（答辩 PPT 用）

1. Spark Master UI http://localhost:8080（Application 列表：olist-eda / olist-features / olist-mllib）
2. Flink UI http://localhost:8081（Job `olist-baseline` / `olist-compare_5min` 的 DAG：Source→Watermarks→KEYED PROCESS、SlidingEventTimeWindows→Sink；Checkpoint 页）
3. 终端：`python replay/run_experiment.py --name baseline` 输出（模拟器/桥接器计数、触发统计）
4. 终端：`kafka-console-consumer.sh --topic olist-marketing-trigger --from-beginning` 触发 JSON
5. Streamlit 看板 5 个页签各一张
6. `output/eda/eda_summary.md`、`data/data_profile.md`、`output/experiments/comparison.md` 截图
7. datasource 署名页（Olist / Kaggle / CC BY-NC-SA 4.0）

### 5.6 目录清单

```
data/raw/                 原始 9 CSV + SOURCE.md（只读）
data/data_profile.md      数据档案
spark_offline/            01_eda.py 02_features.py 03_train.py 04_strategy.py
replay/                   olist_event_simulator.py mqtt_to_kafka_bridge.py run_experiment.py analyze_experiments.py
flink_realtime/           flink_trigger.py
dashboard/                streamlit_app.py
output/                   eda/ cleaned_orders/ user_features/ user_labels/ order_events/ churn_scores/
                          model_metrics.json feature_importance.csv lr_coefficients.csv valid_predictions.csv
                          threshold_analysis.csv strategy/ experiments/ triggers_demo.csv
report.md                 PROGRESS.md 本报告与进度
```

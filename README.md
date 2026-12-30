# 用户复购/流失预测与精准营销（大数据课程大作业）

基于 **Olist 巴西电商公开数据集**的完整大数据五层链路实战：
CSV 事件回放 → MQTT → Kafka → **Flink 实时营销触发** + **Spark 离线特征与 MLlib 流失预测** → 策略层（四象限/RFM/ROI）→ Streamlit 看板。

> 方法论对齐《第 7 章 大数据计算应用实战》「落地五步法」：业务问题 → 数据来源 → 理解与链路设计 → 计算实现 → 验证评估。

## 一页纸结果

| 项 | 结果 |
|---|---|
| 数据 | 99,441 订单 · 96,096 用户 · 2016-09 ~ 2018-10（9 张表） |
| 标签口径 | 截点 T 前 180 天有 delivered 订单的用户；标签 = (T, T+120d] 内是否有新 delivered 订单。训练 T1=2018-02-28（34,215 人 / 338 正样本 0.99%）；时间外验证与打分 T2=2018-03-31（36,921 人 / 340 正样本 0.92%） |
| 模型（Spark MLlib） | LR 基线 AUC 0.672 / PR-AUC 0.031；**随机森林最优** AUC 0.696 / PR-AUC **0.068**（随机基线 0.009）/ KS 0.282 / **Lift@Top10% = 3.18**；GBT AUC 0.735 但过拟合（PR-AUC 0.040） |
| 业务阈值 | 按 错报 15 BRL vs 漏报 300 BRL 的期望代价选阈值 0.651（覆盖 0.77%，Precision 12.3% ≈ 随机 13 倍） |
| 实时触发（PyFlink） | 6 条规则：支付超时提醒 / 配送超时关怀 / 超时签收补偿 / 差评挽回 / 高价值复购提醒 / 连单礼遇（滑动窗口）；事件时间 + Watermark + keyBy + 定时器 + 死信队列 + 幂等去重 |
| 对照实验 | 3 天切片（1,892 事件）3 组：baseline 172 条触发（差评 37 与离线真值完全一致）；5min vs 30min 阈值：延迟 300s vs 1800s、误报率 80% vs 42%；脏数据注入：死信 2、重复被去重 |
| 策略与 ROI | 四象限 + RFM 8 类 + 挽回名单（2,482 人）；Top 2000 精准圈人 ROI **234%**，对比全量无差别发券 −15.3% |

## 架构

```
                 ┌──────────── 离线链（Spark 3.5.7 / PySpark / MLlib，T+1）────────────┐
 data/raw 9 CSV ─┤ 01_eda → 02_features（清洗/特征/标签/回放事件流）→ 03_train → 04_strategy │→ 看板
                 └───────────────────────────────────────────────────────────────────────┘
                       │ order_events.csv（created→approved→shipped→delivered→reviewed）
                       ▼
 回放模拟器 ──MQTT QoS1──▶ 桥接器 ──▶ Kafka `olist-events`(8 分区, key=customer_unique_id)
 (可注入脏数据)  olist-order-events           │
                                              ▼ 实时链（Flink 1.17.2 / PyFlink）
                         Watermark(15min) → 死信分支 → olist-dead-letter
                         keyBy(user) → KeyedProcessFunction（事件时间定时器 R1–R5 + 去重）
                         keyBy(user) → SlidingEventTimeWindows（R6 连单礼遇）
                         → Kafka `olist-marketing-trigger` → triggers_demo.csv → 看板「实时触发流」
```

## 目录结构

```
bigdata_project/
├── data/
│   ├── raw/                    原始 9 个 CSV + SOURCE.md（github 上不含 CSV/zip，见「数据」）
│   └── data_profile.md         数据档案：来源/9 表字段字典/9 类缺陷/合规边界/标签口径
├── spark_offline/
│   ├── 01_eda.py               EDA：缺失/重复/阶段时长/复购间隔/T×W 截点扫描
│   ├── 02_features.py          清洗 9 表 → 订单宽表 → 用户特征 + 标签 + 回放事件流
│   ├── 03_train.py             MLlib：LR / RF / GBT（weightCol）、PR-AUC/KS/Lift@TopK、代价阈值
│   └── 04_strategy.py          四象限 + RFM 8 类 + 挽回名单 + ROI 情景（pandas）
├── replay/
│   ├── olist_event_simulator.py      CSV → MQTT（倍速、限速、脏数据注入、dry-run）
│   ├── mqtt_to_kafka_bridge.py       MQTT → Kafka（key=customer_unique_id）
│   ├── run_experiment.py             一键编排端到端实验（流式 / --bounded 有界留痕）
│   └── analyze_experiments.py        汇总对照实验 → comparison.md + triggers_demo.csv
├── flink_realtime/
│   └── flink_trigger.py        PyFlink 作业：事件时间 + Watermark + 定时器 + 滑动窗口 + 6 条规则
├── dashboard/
│   └── streamlit_app.py        看板 5 页签：数据总览 / 分层与流失概率 / 策略名单 / 实时触发流 / 模型评估
├── output/                     结果（大中间件已 gitignore，见下）
│   ├── eda/                    eda_summary.md / cutpoint_scan.csv / ...
│   ├── model_metrics.json  feature_importance.csv  lr_coefficients.csv
│   ├── threshold_analysis.csv  valid_predictions.csv  triggers_demo.csv
│   ├── churn_scores/  cleaned_orders/           （Parquet，已保留，看板可直接跑）
│   ├── strategy/               strategy_report.md / campaign_list.csv / roi_scenarios.csv / ...
│   └── experiments/            comparison.md + baseline/ compare_5min/ dirty_inject/ ui_demo/
├── report.md                   课程报告（五步法、指标表、答辩推演、截图清单）
├── 项目操作手册.md              完整操作手册：步骤流程、入口命令、结果查看、踩坑记录
├── PROGRESS.md                 进度清单（已全部完成）
└── README.md
```

## 快速开始

环境：WSL2 Ubuntu 22.04，JDK 11，Spark 3.5.7，Kafka 3.8.1（KRaft），Flink 1.17.2，Mosquitto 2.0，Python 3.10 venv（PyFlink 1.17.2、paho-mqtt、kafka-python、pandas、streamlit、plotly、pyarrow）。完整环境脚本见 `E:\dev\bin`。

```bash
# 1) 启动服务
bash /mnt/e/dev/bin/start-services.sh
cd /path/to/bigdata_project

# 2) Spark 离线链
spark-submit --master spark://localhost:7077 spark_offline/01_eda.py
spark-submit --master spark://localhost:7077 spark_offline/02_features.py
spark-submit --master spark://localhost:7077 spark_offline/03_train.py
python spark_offline/04_strategy.py

# 3) Flink 实时链：三组对照实验 + 汇总
python replay/run_experiment.py --name baseline     --from-date 2018-01-01 --to-date "2018-01-03 23:59:59" --watermark-sec 900
python replay/run_experiment.py --name compare_5min --from-date 2018-01-01 --to-date "2018-01-03 23:59:59" --watermark-sec 900 --payment-timeout-min 5 --window-minutes 5
python replay/run_experiment.py --name dirty_inject --from-date 2018-01-01 --to-date "2018-01-03 23:59:59" --watermark-sec 900 --inject dup_qos1,clock_drift,id_missing,field_missing,out_of_order
python replay/analyze_experiments.py

# 4) 看板（Windows 浏览器打开 http://localhost:8501）
streamlit run dashboard/streamlit_app.py --server.port 8501 --server.address 0.0.0.0
```

更细的参数说明、手动分步启动顺序（建 topic → Mosquitto → 桥接器 → 模拟器）、结果文件一览与踩坑记录见 **[项目操作手册.md](项目操作手册.md)**。

## 数据

- 来源：Kaggle [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)（`olistbr/brazilian-ecommerce`）
- 许可：**CC BY-NC-SA 4.0**（仅限非商业用途、需署名、衍生作品同许可）。使用请注明：
  > Olist, Brazilian E-Commerce Public Dataset, Kaggle, CC BY-NC-SA 4.0
- 原始 CSV/zip 体积较大（164MB）且 Kaggle 可自由下载，仓库不包含；将 9 个 CSV 放入 `data/raw/` 即可复现（校验信息见 `data/raw/SOURCE.md`）。
- 同样为控制仓库体积，`output/order_events/`、`output/user_features/`、`output/user_labels/` 未提交，由 `spark_offline/02_features.py` 重新生成。

## 说明与边界

- 模型用 `weightCol` 平衡类别，概率绝对值偏高（均值 ≈0.46），分层只用分位数排序，不把概率当绝对流失率。
- 实时实验为压缩回放（约 9 万倍加速），水位线容忍 15min 会放大有效阈值；`ui_demo` 为有界模式 UI 留痕（结束时冲刷全部定时器），统计口径以 baseline / compare_5min / dirty_inject 为准。
- 策略 ROI 中的响应率是假设值，因果结论需 A/B 实验验证。
- 未实现可选的 MySQL Sink；触发结果落 Kafka → JSONL/CSV → 看板。

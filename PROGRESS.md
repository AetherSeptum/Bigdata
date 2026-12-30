# 项目进度与待办（PROGRESS）

> 选题：用户复购/流失预测与精准营销（大数据课程大作业，2–3 周）
> 最后更新：2026-12-30（全部步骤已完成，结果见 report.md）

## 一、已确认方案

- **技术栈（完整五层链路，对齐第7章）**：
  CSV 事件回放模拟器 → MQTT（Mosquitto，topic `olist-order-events`，QoS1）→ 桥接器 → Kafka（topic `olist-events`，8 分区，key=`customer_unique_id`）→
  - **Flink 实时链**：PyFlink 1.17.2，事件时间 + Watermark，keyBy 用户 + 滑动窗口/定时器 → 营销触发事件写 Kafka `olist-marketing-trigger`（可选 MySQL）
  - **Spark 离线链**：Spark 3.5.7 清洗 → 用户特征表（Parquet）→ **Spark MLlib** 建模（逻辑回归 → GBT/随机森林）→ 流失/复购概率与分层
  - **应用层**：Streamlit 看板（分层、概率分布、策略名单、实时触发流、模型评估）
- **方法论**：第7章"落地五步法"（业务问题→数据来源→理解与链路设计→计算实现→验证评估）；双链路（实时走 Flink、特征走 Spark，共用一份数据）；数据档案 `data_profile.md`；脏数据清洗；错报/漏报代价不对称；对照实验（窗口 5min vs 30min）；答辩推演"数据量×100 哪里先崩"。
- **评分对齐**：双链路跑通 50% + 预测/触发分析 30% + 数据档案 20%。
- **资料缺口**：文件夹只有 4 个 HTML；指导书提到的 CNC 模拟器/桥接器/数据集不存在，资料里也没有建模章节 → 这些自己写。

## 二、环境（已装好并实测，详见 `E:\dev\README-bigdata.md`）

| 类别 | 内容 | 位置 |
|---|---|---|
| 软件 | WSL2 Ubuntu 22.04（JDK 11、Mosquitto、Python venv 在虚拟磁盘内） | `E:\dev\wsl\Ubuntu-22.04\` |
| 软件 | Spark 3.5.7（/opt/spark） | `E:\dev\spark` |
| 软件 | Kafka 3.8.1 KRaft（/opt/kafka，数据 /opt/kafka-data） | `E:\dev\kafka` |
| 软件 | Flink 1.17.2（/opt/flink） | `E:\dev\flink` |
| 工具包·Java | Flink Kafka/JDBC 连接器、mysql-connector-j | `E:\dev\lib\java\flink`、`E:\dev\lib\java\common` |
| 工具包·Python | PyFlink 1.17.2、paho-mqtt、kafka-python、pymysql、streamlit、plotly、pandas 1.5.3、numpy 1.24.4 | `E:\dev\lib\py\venv`（真实在 /opt/venv，bind 挂载） |
| 脚本 | env.sh / start-services.sh / stop-services.sh / status.sh / bigdata-shell.bat | `E:\dev\bin` |

常用命令（Windows 终端）：
```powershell
wsl -d Ubuntu-22.04                                   # 进入环境（已是默认发行版，直接 wsl 也行）
bash /mnt/e/dev/bin/start-services.sh                 # 启动 Mosquitto + Kafka + Spark + Flink
bash /mnt/e/dev/bin/status.sh                         # 看状态
bash /mnt/e/dev/bin/stop-services.sh                  # 停止
```
- Web UI：Spark http://localhost:8080（Worker 8091/8092），Flink http://localhost:8081
- 端口：MQTT 1883、Kafka 9092、Spark 7077、Flink 6123/8081
- WSL 用户 `dev` / 密码 `dev123`（免密 sudo）；未装 MySQL Server
- 注意：WSL 重启后服务需重新启动；`/mnt/c`、`/mnt/e` 读写慢，数据/代码尽量放 Linux 原生盘（如 `~/data`）

## 三、数据（已下载）

- `data/raw/`：9 个 Olist CSV + `olist_kaggle_archive.zip` + `SOURCE.md`（来源、行数、SHA-256、许可 CC BY-NC-SA 4.0 需署名）
- 关键事实：
  - 99,441 订单；96,096 独立用户（**用户主键 `customer_unique_id`，不是 `customer_id`**）
  - 复购用户 2,997 人（**3.12%**，最多 17 单）→ 不平衡样本，用 PR-AUC / Lift@TopK / Recall@TopK，不用准确率
  - 下单时间 2016-09-04 ~ 2018-10-17（2016 年极少）
  - 状态：delivered 96,478 / shipped 1,107 / canceled 625 / unavailable 609 / invoiced 314 / processing 301 / created 5 / approved 2
  - 缺失：order_approved_at 160、delivered_carrier_date 1,783、delivered_customer_date 2,965
  - 无点击流 → 实时链用订单生命周期事件（created→approved→shipped→delivered→reviewed）

## 四、标签口径（草案，待 EDA 定稿）

- 截点 **T = 2018-03-31**，标签窗口 **W = 120 天**（2018-04-01 ~ 2018-07-29），2018-08 之后作时间外验证
- 样本：在 [T−180, T]（2017-10-01 ~ 2018-03-31）内有 ≥1 笔 delivered 订单的用户
- 特征只用 ≤T 的数据（防标签泄漏）；标签 = (T, T+W] 内是否有新的 delivered 购买；复购=1，流失=1−复购
- 另备"高价值流失"辅助标签

## 五、设计要点

- **Flink 触发规则**：支付超时提醒（created 后超阈值无 approved，阈值用 Spark 统计真实间隔中位数定）；配送临期/超时关怀；差评挽回（review_score ≤ 2 → 7 天内触达）；高价值沉默召回（>90 天且历史 M 高）；复购窗口提醒。对照：窗口 5min vs 30min。
- **Spark 特征**：R/F/M（近 180 天 + 全周期）、首末购跨度、平均购买间隔、间隔与金额趋势斜率、支付方式/分期偏好、运费占比、品类偏好与集中度、评价均分/是否差评、配送延迟天数、州、活跃月数。
- **策略**：价值 × 流失概率四象限 + RFM 8 类人群；挽回价值排序（p × CLV − 券成本）；ROI = Σ 流失概率 × 响应率 × 客单价 − 营销成本；因果靠 A/B，不写"数据证明因果"。
- **数据档案已知缺陷**：缺失时间戳、无评价订单、canceled/unavailable、0 元/异常支付、geolocation 重复行、字符串时间；回放流另注入 dup_qos1 / clock_drift / id_missing。

## 六、待办清单（按顺序）

### 第 1 步：骨架 + 数据档案 + EDA 定口径（D1–2）
- [x] 建目录：`data/processed/`、`data/data_profile.md`、`replay/`、`spark_offline/`、`flink_realtime/`、`dashboard/`、`output/`、`report.md`
- [x] 写 `data/data_profile.md`（来源、地址、采集方式、规模、9 表字段字典、已知缺陷、合规边界）
- [x] 写 `spark_offline/01_eda.py`：按月订单量、复购率、缺失率、订单各阶段时长（定 Flink 阈值）、不同 T/W 下样本量与正样本数
- [x] 用 EDA 结果定稿标签口径

### 第 2 步：Spark 离线清洗与特征（D3–5）
- [x] `spark_offline/02_features.py`：去重、delivered 计收入、取消/退货处理、多表关联、时间解析
- [x] 构造用户特征（只用 ≤T 数据）→ `output/user_features`（Parquet）+ 特征字典；标签表 `output/user_labels`

### 第 3 步：MLlib 建模与评估（D6–8）
- [x] `spark_offline/03_train.py`：时间切分；VectorAssembler + StandardScaler；逻辑回归基线 → GBT / 随机森林；weightCol；阈值按业务代价调
- [x] 评估 AUC / PR-AUC / KS / Recall@TopK / Lift@Top10%；输出 `output/churn_scores`（customer_unique_id, prob, segment）+ 特征重要度

### 第 4 步：回放模拟器 + MQTT 桥接 + Flink 实时触发（D9–11）
- [x] `replay/olist_event_simulator.py`：事件流按事件时间倍速发 MQTT（QoS1，可注入脏数据）
- [x] `replay/mqtt_to_kafka_bridge.py`：MQTT → Kafka `olist-events`（key=customer_unique_id，8 分区）
- [x] `flink_realtime/flink_trigger.py`：PyFlink 事件时间 + Watermark + keyBy + 滑动窗口/定时器 → 触发事件写 `olist-marketing-trigger`
- [x] 启动顺序：先建 topic → Mosquitto → 桥接器 → 模拟器；做 5min vs 30min 窗口对照实验

### 第 5 步：策略矩阵 + ROI（D12–13）
- [x] 四象限 + RFM 分层策略；挽回价值排序名单；ROI 测算表

### 第 6 步：看板 + 报告 + 答辩（D14–15）
- [x] `dashboard/streamlit_app.py`：数据总览 / 用户分层与流失概率 / 策略名单 / 实时触发流 / 模型评估
- [x] `report.md`：五步法结构 + 截图清单 + "数据量×100 哪里先崩"推演
- [x] 可选：WSL 里安装 MySQL Server 做 Sink

## 七、技术备忘（踩坑）

- 从 git-bash 调 `wsl ... bash -lc '...'` 内联脚本时 `$VAR` 展开会失效 → 用脚本文件或 `wsl -d Ubuntu-22.04 -- bash -s <<'EOS' ... EOS`；带 /mnt 路径参数时加 `MSYS_NO_PATHCONV=1`
- PyFlink 1.17：`env.add_jars("file:///mnt/e/dev/lib/java/flink/flink-sql-connector-kafka-1.17.2.jar")`；读 Kafka 用 `env.from_source(source, WatermarkStrategy..., "name")`（不是 add_source）
- Spark 用 MySQL 驱动：`--jars /mnt/e/dev/lib/java/common/mysql-connector-j-8.0.33.jar`
- Spark 集群须用 `start-master.sh` + `start-worker.sh spark://localhost:7077`（不能用 start-all.sh，会 ssh localhost）
- 访问 github / huggingface 走代理 `http://127.0.0.1:10808`；Kaggle 公共 API 可直连

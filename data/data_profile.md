# 数据档案（data_profile）

> 对应《第7章 实验指导书》"拿到数据先问三句：从哪来、经过谁、能信几分"。
> 本档案的所有数字均由 `spark_offline/01_eda.py` 在原始 9 个 CSV 上实测得到（见 `output/eda/eda_summary.md`）。

## 1. 来源与引用（Citation）

- **数据集**：Brazilian E-Commerce Public Dataset by Olist（Kaggle: `olistbr/brazilian-ecommerce`）
- **发布方**：Olist（巴西电商平台），Kaggle 公开数据集
- **许可**：CC BY-NC-SA 4.0 —— **仅限非商业用途，必须署名，衍生作品需同许可共享**。
  课程报告与看板中需注明：
  > "Olist, Brazilian E-Commerce Public Dataset, Kaggle, CC BY-NC-SA 4.0"
- **时间窗口**：2016-09 ～ 2018-10（真实业务数据，时间字段为巴西当地时间，报告中统一按 `order_purchase_timestamp` 的事件时间处理）

## 2. 获取地址

- Kaggle 页面：https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
- 实际下载接口：`https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce`（公共 API 直连，2026-12-30 下载）
- 本地原始压缩包：`data/raw/olist_kaggle_archive.zip`（44,717,580 字节，未修改）
- 解压后：`data/raw/olist_*.csv` 共 9 个 CSV；各文件行数/字节/SHA-256 见 `data/raw/SOURCE.md`
- **原始文件只读**，所有清洗结果写入 `data/processed/`、`output/`

## 3. 采集方式

Olist 平台每产生一笔订单，各业务系统落一张表，按 `order_id` / `customer_id` 关联，形成"订单主表 + 明细"的**关系型快照**：

| 环节 | 表 | 说明 |
|---|---|---|
| 下单 | orders（created）| `order_purchase_timestamp` |
| 支付确认 | orders（approved）| `order_approved_at` |
| 发货 | orders（shipped）| `order_delivered_carrier_date` |
| 签收 | orders（delivered）| `order_delivered_customer_date` |
| 评价 | reviews（reviewed）| `review_creation_date` |
| 支付 | payments | 一单可拆多笔（信用券/分期），故有 103,886 行 > 99,441 单 |
| 商品 | order_items + products | 一单可多商品、多卖家，112,650 行 |
| 用户 | customers | `customer_id` 每单一个；**用户级主键是 `customer_unique_id`** |

**重要**：数据**没有点击流/曝光/加购日志**，只有订单生命周期事件。因此本项目实时链路回放的是
"订单生命周期事件流"：`created → approved → shipped → delivered → reviewed`，由 orders + payments + items + reviews 拼装而成
（见 `spark_offline/02_features.py` 生成的 `output/order_events.csv`）。

## 4. 规模

| 表 | 行数 | 列数 |
|---|---|---|
| olist_orders_dataset | 99,441 | 8 |
| olist_customers_dataset | 99,441 | 5 |
| olist_order_items_dataset | 112,650 | 7 |
| olist_order_payments_dataset | 103,886 | 5 |
| olist_order_reviews_dataset | 104,162 | 7 |
| olist_products_dataset | 32,951 | 9 |
| olist_sellers_dataset | 3,095 | 4 |
| olist_geolocation_dataset | 1,000,163 | 5 |
| product_category_name_translation | 71 | 2 |

- 99,441 订单；96,096 个 `customer_unique_id`；其中 93,358 个用户有 delivered 订单
- 订单状态：delivered 96,478 / shipped 1,107 / canceled 625 / unavailable 609 / invoiced 314 / processing 301 / created 5 / approved 2
- 下单时间范围：2016-09-04 21:15:19 ～ 2018-10-17 17:30:18（2016 年订单极少；2018-09 之后仅 20 单，为尾部截断）
- 复购（全周期 ≥2 笔 delivered）用户 2,801 人（3.00%），最多 15 单 → **极度不平衡**

## 5. 字段字典（9 张表）

### 5.1 olist_orders_dataset（订单主表，99,441）
| 字段 | 类型 | 含义 | 备注 |
|---|---|---|---|
| order_id | string | 订单唯一 ID | 主键 |
| customer_id | string | 下单客户 ID | **每单一个**，不能当用户主键 |
| order_status | string | 订单状态 | 8 种，delivered 占 97.02% |
| order_purchase_timestamp | string→timestamp | 下单时间（created）| 事件时间基准 |
| order_approved_at | string→timestamp | 支付确认时间（approved）| 缺失 160（0.16%）|
| order_delivered_carrier_date | string→timestamp | 交给承运商（shipped）| 缺失 1,783（1.79%）|
| order_delivered_customer_date | string→timestamp | 客户签收（delivered）| 缺失 2,965（2.98%）|
| order_estimated_delivery_date | string→timestamp | 平台承诺送达日期 | 用于计算配送是否超时 |

### 5.2 olist_customers_dataset（客户表，99,441）
| 字段 | 类型 | 含义 |
|---|---|---|
| customer_id | string | 每单一个的客户 ID（orders 外键）|
| customer_unique_id | string | **真实用户唯一 ID（本项目用户主键）** |
| customer_zip_code_prefix | string | 邮编前 5 位 |
| customer_city | string | 城市 |
| customer_state | string | 州（27 个，SP/RJ/MG 为主）|

### 5.3 olist_order_items_dataset（订单商品明细，112,650）
| 字段 | 类型 | 含义 |
|---|---|---|
| order_id | string | 订单 ID |
| order_item_id | int | 同单内商品序号 |
| product_id | string | 商品 ID |
| seller_id | string | 卖家 ID |
| shipping_limit_date | timestamp | 卖家发货截止时间 |
| price | double | 商品单价（BRL）|
| freight_value | double | 该商品运费（BRL）|

### 5.4 olist_order_payments_dataset（支付明细，103,886）
| 字段 | 类型 | 含义 |
|---|---|---|
| order_id | string | 订单 ID（一单可多行）|
| payment_sequential | int | 第几笔支付 |
| payment_type | string | credit_card / boleto / voucher / debit_card / not_defined |
| payment_installments | int | 分期数 |
| payment_value | double | 支付金额（BRL）；存在 ≤0 的异常 |

### 5.5 olist_order_reviews_dataset（评价，104,162）
| 字段 | 类型 | 含义 |
|---|---|---|
| review_id | string | 评价 ID（有重复）|
| order_id | string | 订单 ID（可能一单多条，104,162 行对 99,743 个订单）|
| review_score | int | 1–5 分；异常值 0 分 2 条、90 分 1 条，空 2,380 条 |
| review_comment_title / review_comment_message | string | 评论文本（大多为空）|
| review_creation_date | timestamp | 评价发起日期（时分秒为 00:00:00）|
| review_answer_timestamp | timestamp | 评价提交/回复时间 |

### 5.6 olist_products_dataset（商品，32,951）
| 字段 | 类型 | 含义 |
|---|---|---|
| product_id | string | 商品 ID |
| product_category_name | string | 品类（葡萄牙语，610 条缺失）→ 关联翻译表 |
| product_name_lenght / product_description_lenght / product_photos_qty | int | 名称/描述长度、图片数（列名拼写为原数据自带）|
| product_weight_g / product_length_cm / product_height_cm / product_width_cm | double | 重量与尺寸（2 条缺失）|

### 5.7 olist_sellers_dataset（卖家，3,095）
| 字段 | 类型 | 含义 |
|---|---|---|
| seller_id | string | 卖家 ID |
| seller_zip_code_prefix / seller_city / seller_state | string | 卖家邮编/城市/州 |

### 5.8 olist_geolocation_dataset（地理位置，1,000,163）
| 字段 | 类型 | 含义 |
|---|---|---|
| geolocation_zip_code_prefix | string | 邮编前 5 位（**一对多**，仅 19,015 个值）|
| geolocation_lat / geolocation_lng | double | 经纬度 |
| geolocation_city / geolocation_state | string | 城市/州 |

### 5.9 product_category_name_translation（品类翻译，71）
| 字段 | 类型 | 含义 |
|---|---|---|
| product_category_name | string | 葡语品类名（CSV 带 BOM）|
| product_category_name_english | string | 英语品类名 |

## 6. 已知缺陷（清洗对策，对应"6 类脏数据"）

| # | 缺陷 | 实测规模 | 坏在哪一跳 | 清洗对策（代码位置）|
|---|---|---|---|---|
| 1 | **时间字段为字符串**，直接比较/相减会错 | 5 个时间列 | 存储/ETL | 显式 `to_timestamp` 解析后统一为事件时间 |
| 2 | **关键时间戳缺失** | approved 160、carrier 1,783、delivered 2,965；reviews.score 空 2,380 | 业务系统未回填 | 缺失事件不回放；特征用"可空 + 指示列"，不参与时长计算 |
| 3 | **异常值（评分越界）** | review_score=0（2 条）、=90（1 条）；payment_value≤0（9 条）| 录入/单位错位 | 评分只保留 1–5；金额 ≤0 置空 |
| 4 | **重复记录** | geolocation 完全重复 261,831 行（26.2%）；reviews review_id 重复；一单多条评价 | 采集/ETL 重复 | 去重；评价按订单取最新一条；geolocation 按 zip 聚合（本项目用 state，不直接 join 明细）|
| 5 | **一对多/粒度错位** | payments 一单多笔（2,961 单拆笔）；items 一单多商品；customers 的 customer_id 每单一个 | 关系建模 | 先聚合到订单粒度再关联；**用户主键用 customer_unique_id** |
| 6 | **订单状态混杂** | canceled 625、unavailable 609、shipped/invoiced/processing 等非 delivered 共 ~2,963 | 业务流程 | 收入与特征只用 delivered；取消单单独统计为特征 `canceled_orders_all` |
| 7 | **品类/产品缺失** | 610 个产品无品类；翻译表 CSV 带 BOM | 录入 | 归为 `unknown`；读翻译表时重命名首列 |
| 8 | **尾部截断** | 2018-09 后仅 20 单（数据导出时尚未签收）| 导出时间 | 截点 T≤2018-03-31、标签窗口结束 2018-07-29，避开尾部 |
| 9 | **同日多单/拆单** | 相邻两笔订单间隔 P25=0 天；≤30 天 1,564 对（50%）| 业务行为 | 报告如实说明：复购间隔中位数 29.4 天，但含大量同日拆单，故阈值取 P75≈121 天做"复购窗口提醒"上限参考 |

**回放流额外注入的脏数据**（模拟真实链路，见 `replay/olist_event_simulator.py --inject ...`）：
`dup_qos1`（QoS1 重发导致的重复事件）、`clock_drift`（时间倒流的事件）、`id_missing`（缺 customer_unique_id 的事件）、
`out_of_order`（乱序到达，靠 Flink 事件时间 + Watermark 消化）。

## 7. 质量结论（"能信几分"）

- **可信**：订单金额、时间戳（对 delivered 订单而言完整）、状态分布、用户/州/品类维度——可用于建模与特征。
- **需谨慎**：复购率（含同日拆单，3.00% 全周期、固定窗口仅 ~1%）、评价（缺失 2.4%，文本稀疏）、geolocation（重复多）。
- **不可得**：点击流、曝光、加购、营销触达记录、优惠券核销、真实"流失"定义。→ 本项目的"流失"是**固定窗口内未复购**的代理标签（见第 8 节），且因果结论需 A/B 实验。

## 8. 标签口径（EDA 定稿）

- **截点与窗口**：
  - 训练：T1 = 2018-02-28，特征窗口 [2017-09-01, 2018-02-28]（180 天），标签窗口 (T1, T1+120d] = 2018-03-01 ～ 2018-06-28
  - 验证/打分：T2 = 2018-03-31，特征窗口 [2017-10-02, 2018-03-31]（180 天），标签窗口 (T2, T2+120d] = 2018-04-01 ～ 2018-07-29
  - 2018-08 之后数据不参与训练与验证（尾部截断，样本量在 2018-09 后崩塌）
- **样本**：在 [T−180d, T] 内有 ≥1 笔 delivered 订单的用户
- **特征**：只使用 `order_purchase_timestamp ≤ T` 的 delivered 订单数据（防标签泄漏）
- **标签**：`repeat_120 = (T, T+120d] 内有新的 delivered 订单`；`churn = 1 − repeat_120`
- **辅助标签**：`high_value_churn = churn=1 且 monetary_all ≥ 样本 P75`
- **EDA 依据**（`output/eda/cutpoint_scan.csv`）：
  - T1=2018-02-28, W=120：样本 34,215 人，正样本 338（0.99%）；高价值流失标签 8,482
  - T2=2018-03-31, W=120：样本 36,921 人，正样本 340（0.92%）；高价值流失标签 9,158
  - W=60/90/150 正样本率 0.55%/0.78%/1.12%，W=120 在"正样本量"与"标签可观测性"间平衡
- **评估指标**：正样本 ~1%，不用准确率；用 ROC-AUC、PR-AUC、KS、Recall@TopK、Lift@Top10%。

## 9. 合规边界

- CC BY-NC-SA 4.0：**仅限课程学习/研究，不得商用**；报告、代码、看板需署名 Olist 与 Kaggle 来源。
- 数据已由 Olist 脱敏（无真实姓名、电话、地址门牌），仅保留邮编前 5 位与城市/州。
- 不尝试重新识别任何个体；不把 geolocation 与外部地图数据拼接反查；不对外公开原始 CSV（只保留 Kaggle 下载方式）。
- 一切"用户画像/策略建议"仅作为课程演示，不构成真实营销决策依据；因果结论以 A/B 实验为准。

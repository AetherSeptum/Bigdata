# Olist EDA 汇总（01_eda.py 自动生成）

## 1. 表规模

| 表 | 行数 | 列数 | 列名 |
|---|---|---|---|
| customers | 99441 | 5 | customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state |
| geolocation | 1000163 | 5 | geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state |
| order_items | 112650 | 7 | order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value |
| payments | 103886 | 5 | order_id, payment_sequential, payment_type, payment_installments, payment_value |
| reviews | 104162 | 7 | review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp |
| orders | 99441 | 8 | order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date |
| products | 32951 | 9 | product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm |
| sellers | 3095 | 4 | seller_id, seller_zip_code_prefix, seller_city, seller_state |
| category_translation | 71 | 2 | product_category_name, product_category_name_english |

## 2. 订单状态与时间范围

| order_status | 订单数 | 占比 |
|---|---|---|
| delivered | 96478 | 97.02% |
| shipped | 1107 | 1.11% |
| canceled | 625 | 0.63% |
| unavailable | 609 | 0.61% |
| invoiced | 314 | 0.32% |
| processing | 301 | 0.30% |
| created | 5 | 0.01% |
| approved | 2 | 0.00% |

- 下单时间范围：2016-09-04 21:15:19 ~ 2018-10-17 17:30:18
- 支付确认时间范围：2016-09-15 12:16:38 ~ 2018-09-03 17:40:06
- 最晚签收时间：2018-10-17 13:22:46

## 3. 缺失率

| 表.字段 | 缺失数 | 缺失率 |
|---|---|---|
| orders.order_approved_at | 160 | 0.161% |
| orders.order_delivered_carrier_date | 1783 | 1.793% |
| orders.order_delivered_customer_date | 2965 | 2.982% |
| reviews.review_id | 1 | 0.001% |
| reviews.order_id | 2240 | 2.150% |
| reviews.review_score | 2380 | 2.285% |
| reviews.review_comment_title | 92159 | 88.477% |
| reviews.review_comment_message | 63089 | 60.568% |
| reviews.review_creation_date | 8766 | 8.416% |
| reviews.review_answer_timestamp | 8785 | 8.434% |
| products.product_category_name | 610 | 1.851% |
| products.product_name_lenght | 610 | 1.851% |
| products.product_description_lenght | 610 | 1.851% |
| products.product_photos_qty | 610 | 1.851% |
| products.product_weight_g | 2 | 0.006% |
| products.product_length_cm | 2 | 0.006% |
| products.product_height_cm | 2 | 0.006% |
| products.product_width_cm | 2 | 0.006% |

## 4. 重复与异常记录

- geolocation：1000163 行，完全去重后 738332 行（重复 261831，26.2%）；不同 zip 前缀仅 19015 个 → 一对多，建模前需按 zip 聚合，不能直接 join
- reviews：104162 行，review_id 去重 102958，order_id 去重 99743（存在一单多条评价）
- payments：103886 行，覆盖 99440 个订单；拆分为多笔支付的订单 2961 个；payment_value<=0 的记录 9 条
- order_items：112650 行（一单多商品），覆盖 98666 个订单
- 时间字段在 CSV 中为字符串（如 '2017-10-02 10:56:33'），必须显式解析为 timestamp

## 5. 支付方式与评价分布

- 支付方式：credit_card 76795，boleto 19784，voucher 5775，debit_card 1529，not_defined 3
- 评价分：None分 4935，0分 2，1分 11424，2分 3151，3分 8179，4分 19142，5分 57328，90分 1

## 6. 订单各阶段时长（delivered 订单）

| 阶段 | 样本数 | P25 | 中位数 | P75 | P90 | P95 |
|---|---|---|---|---|---|---|
| purchase_to_approved_s（小时） | 96464 | 0.22 | 0.34 | 14.51 | 34.58 | 48.22 |
| approved_to_carrier_s（小时） | 96462 | 20.98 | 43.58 | 85.78 | 143.72 | 193.75 |
| carrier_to_customer_s（小时） | 96469 | 98.39 | 170.39 | 288.67 | 453.47 | 580.60 |
| purchase_to_delivered_s（天） | 96470 | 6.77 | 10.22 | 15.72 | 23.09 | 29.26 |
| delay_vs_estimated_s（天） | 96470 | -16.24 | -11.95 | -6.39 | -1.14 | 3.81 |

- 异常：approved 早于 purchase 的订单 0 个
- 配送提前 88644 单，超时 7826 单（超时率 8.11%）
- 对 Flink 阈值的含义：created→approved 中位数 0.34 小时（P90 34.58 小时）

## 7. 用户复购统计

- delivered 订单数：96478，独立用户（customer_unique_id）：93358
- 复购用户（>=2 笔 delivered）：2801（3.00%），最多 15 单
- 订单数分布：1单:90557人，2单:2573人，3单:181人，4单:28人，5单:9人，6单:5人，7单:3人，9单:1人

- 相邻两笔订单间隔（天）：n=3120，P25=0.0，中位数=29.4，P75=121.4，P90=240.2
- 复购间隔分布：31-60天 359，61-90天 225，<=30天 1564，>120天 793，91-120天 179

## 8. 订单金额

- 订单支付金额（BRL）：n=96477，均值=159.86，中位数=105.28，P75=176.26，P90=305.70，最大=13664.08
- 运费占比（freight/(price+freight)）：中位数=0.183，P90=0.384

## 9. 截点 T 与标签窗口 W 扫描（样本=在 [T-180d, T] 有 >=1 笔 delivered 订单的用户；标签=(T, T+W] 有新的 delivered 订单）

| 截点 T | W(天) | 样本用户数 | 复购(正样本) | 正样本率 | 标签窗口内订单总数 |
|---|---|---|---|---|---|
| 2018-01-31 | 60 | 31231 | 173 | 0.55% | 13809 |
| 2018-01-31 | 90 | 31231 | 245 | 0.78% | 20607 |
| 2018-01-31 | 120 | 31231 | 313 | 1.00% | 27224 |
| 2018-01-31 | 150 | 31231 | 368 | 1.18% | 33332 |
| 2018-02-28 | 60 | 33919 | 190 | 0.56% | 13701 |
| 2018-02-28 | 90 | 33919 | 275 | 0.81% | 20434 |
| 2018-02-28 | 120 | 33919 | 335 | 0.99% | 26419 |
| 2018-02-28 | 150 | 33919 | 389 | 1.15% | 32166 |
| 2018-03-31 | 60 | 36767 | 217 | 0.59% | 13441 |
| 2018-03-31 | 90 | 36767 | 293 | 0.80% | 19516 |
| 2018-03-31 | 120 | 36767 | 346 | 0.94% | 25196 |
| 2018-03-31 | 150 | 36767 | 411 | 1.12% | 32270 |
| 2018-04-30 | 60 | 39101 | 215 | 0.55% | 12789 |
| 2018-04-30 | 90 | 39101 | 275 | 0.70% | 18469 |
| 2018-04-30 | 120 | 39101 | 343 | 0.88% | 25543 |
| 2018-04-30 | 150 | 39101 | 344 | 0.88% | 25593 |

## 10. 按月订单量（全部状态 / delivered）

| 月份 | 全部订单 | delivered |
|---|---|---|
| 2016-09 | 4 | 1 |
| 2016-10 | 324 | 265 |
| 2016-12 | 1 | 1 |
| 2017-01 | 800 | 750 |
| 2017-02 | 1780 | 1653 |
| 2017-03 | 2682 | 2546 |
| 2017-04 | 2404 | 2303 |
| 2017-05 | 3700 | 3546 |
| 2017-06 | 3245 | 3135 |
| 2017-07 | 4026 | 3872 |
| 2017-08 | 4331 | 4193 |
| 2017-09 | 4285 | 4150 |
| 2017-10 | 4631 | 4478 |
| 2017-11 | 7544 | 7289 |
| 2017-12 | 5673 | 5513 |
| 2018-01 | 7269 | 7069 |
| 2018-02 | 6728 | 6555 |
| 2018-03 | 7211 | 7003 |
| 2018-04 | 6939 | 6798 |
| 2018-05 | 6873 | 6749 |
| 2018-06 | 6167 | 6099 |
| 2018-07 | 6292 | 6159 |
| 2018-08 | 6512 | 6351 |
| 2018-09 | 16 | None |
| 2018-10 | 4 | None |


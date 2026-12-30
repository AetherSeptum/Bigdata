# Olist 数据来源记录 (data/raw)

- 数据集：Brazilian E-Commerce Public Dataset by Olist（Kaggle: olistbr/brazilian-ecommerce）
- 发布方：Olist（巴西电商平台），Kaggle 许可：CC BY-NC-SA 4.0（仅限非商业用途，需署名）
- 下载地址：https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce
- 下载日期：2026-12-30
- 原始压缩包：olist_kaggle_archive.zip（44,717,580 字节，已保留在 data/raw/）
- 解压后为 9 个 CSV，未做任何修改（原始文件请勿手改，清洗结果写到 data/processed/）

| 文件 | 行数(不含表头) | 列数 | 字节 | SHA-256 |
|---|---|---|---|---|
| olist_customers_dataset.csv | 99441 | 5 | 9033957 | `983a422239e1712ded753b3bf9ecf47dc73f144d306029dcfa99e70a226883d2` |
| olist_geolocation_dataset.csv | 1000163 | 5 | 61273883 | `b514f6fc991b9566aeba02aa5d67e2c3630f034b60a0e05aa0d082a3b66d88d6` |
| olist_order_items_dataset.csv | 112650 | 7 | 15438671 | `0bc4d068c4fe38cbb01bd90e8746e3c613fe7b4baef75fab7b0e329701c3e279` |
| olist_order_payments_dataset.csv | 103886 | 5 | 5777138 | `4f713964f2815dbbaa40b9488268c55aac3627bfce5aa96cf58d1f3616de3cc0` |
| olist_order_reviews_dataset.csv | 99224 | 7 | 14451670 | `012b61c7593e34f51fa614efdf802b9c7056ce6aae5307ddb93236e7cfc797d7` |
| olist_orders_dataset.csv | 99441 | 8 | 17654914 | `8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf` |
| olist_products_dataset.csv | 32951 | 9 | 2379446 | `3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc` |
| olist_sellers_dataset.csv | 3095 | 4 | 174703 | `1f643d2b950373b85735e7794b20986f528d7a000432e7c6f9bcbb44d0846a0e` |
| product_category_name_translation.csv | 71 | 2 | 2613 | `a81f0d1f27b27e7293f761bc79e3ce8f348ee39c4b3ed3e49bde38f478586278` |

## 初步核对（2026-12-30）

- 用户数（customer_unique_id）：96,096；其中下单 >=2 次的用户 2,997（3.12%），最多 17 单 → 复购为不平衡样本
- 下单时间范围：2016-09-04 21:15:19 ~ 2018-10-17 17:30:18（2016 年订单极少）
- 订单状态：delivered 96,478 / shipped 1,107 / canceled 625 / unavailable 609 / invoiced 314 / processing 301 / created 5 / approved 2
- 关键缺失：order_approved_at 160、order_delivered_carrier_date 1,783、order_delivered_customer_date 2,965
- 注意：customers.customer_id 是“每单一个”，用户级主键必须用 customer_unique_id

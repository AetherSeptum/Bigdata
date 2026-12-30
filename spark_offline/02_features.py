# -*- coding: utf-8 -*-
"""
02_features.py —— Spark 离线清洗 + 用户特征表 + 标签表 + 回放事件流

流程：
  1) 9 张表清洗/去重/解析时间/聚合到订单粒度 → output/cleaned_orders（Parquet）
  2) 对两个截点 T1=2018-02-28（训练）、T2=2018-03-31（验证/打分）分别构造用户特征
     —— 特征只使用 order_purchase_timestamp <= T 的 delivered 订单（防标签泄漏）
  3) 标签：repeat_120 = (T, T+120d] 内有新的 delivered 订单；churn = 1 - repeat_120
  4) 导出订单生命周期事件流 output/order_events/（供 replay/olist_event_simulator.py 回放）

运行（WSL）：
  spark-submit --master spark://localhost:7077 spark_offline/02_features.py
输出：
  output/cleaned_orders/        （Parquet）
  output/user_features/         （Parquet，含 cutpoint 列 = T1/T2）
  output/user_labels/           （Parquet，含 cutpoint 列）
  output/order_events/          （CSV，单文件，按 event_time 排序）
"""
import os
from pyspark.sql import SparkSession, Window, functions as F

ROOT = os.environ.get("PROJECT_ROOT", "/mnt/c/Users/AetherSeptum/Desktop/deskfile/bigdata_project")
RAW = f"{ROOT}/data/raw"
OUT = f"{ROOT}/output"

T_TRAIN = "2018-02-28"
T_SCORE = "2018-03-31"
W_DAYS = 120
FEATURE_WINDOW_DAYS = 180

spark = (SparkSession.builder.appName("olist-features")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

def read(name):
    return spark.read.csv(f"{RAW}/{name}", header=True, inferSchema=False, escape='"')

# ============================================================ 1. 清洗
orders = (read("olist_orders_dataset.csv")
          .dropDuplicates(["order_id"])
          .withColumn("purchase_ts", F.to_timestamp("order_purchase_timestamp"))
          .withColumn("approved_ts", F.to_timestamp("order_approved_at"))
          .withColumn("carrier_ts", F.to_timestamp("order_delivered_carrier_date"))
          .withColumn("delivered_ts", F.to_timestamp("order_delivered_customer_date"))
          .withColumn("estimated_ts", F.to_timestamp("order_estimated_delivery_date")))

customers = (read("olist_customers_dataset.csv")
             .dropDuplicates(["customer_id"])
             .select("customer_id", "customer_unique_id", "customer_state"))

# --- 支付：聚到订单粒度；主支付方式 = payment_sequential 最小的那笔
pay = read("olist_order_payments_dataset.csv").withColumn(
    "payment_value", F.col("payment_value").cast("double"))
pay = pay.withColumn("payment_value", F.when(F.col("payment_value") > 0, F.col("payment_value")))
wpay = Window.partitionBy("order_id").orderBy(F.col("payment_sequential").cast("int"))
pay_primary = (pay.withColumn("rn", F.row_number().over(wpay))
               .filter("rn = 1")
               .select("order_id", F.col("payment_type").alias("payment_type")))
pay_agg = pay.groupBy("order_id").agg(
    F.sum("payment_value").alias("pay_value"),
    F.max(F.col("payment_installments").cast("int")).alias("installments"),
)

# --- 商品：品类翻译（首列带 BOM 需重命名）；聚到订单粒度
cat = read("product_category_name_translation.csv")
cat = cat.withColumnRenamed(cat.columns[0], "product_category_name")
products = (read("olist_products_dataset.csv")
            .select("product_id", F.when(F.col("product_category_name").isNull() | (F.col("product_category_name") == ""),
                                         F.lit("unknown")).otherwise(F.col("product_category_name")).alias("product_category_name")))
items = (read("olist_order_items_dataset.csv")
         .withColumn("price", F.col("price").cast("double"))
         .withColumn("freight_value", F.col("freight_value").cast("double"))
         .join(products, "product_id", "left")
         .join(cat, "product_category_name", "left")
         .withColumn("category", F.coalesce(F.col("product_category_name_english"), F.lit("unknown"))))

wi = Window.partitionBy("order_id", "category").orderBy(F.desc("cnt"))
items_cat = (items.groupBy("order_id", "category").agg(F.count("*").alias("cnt"))
             .withColumn("rn", F.row_number().over(
                 Window.partitionBy("order_id").orderBy(F.desc("cnt"), F.asc("category"))))
             .filter("rn = 1")
             .select("order_id", F.col("category").alias("primary_category")))
items_agg = items.groupBy("order_id").agg(
    F.sum("price").alias("price_sum"),
    F.sum("freight_value").alias("freight_sum"),
    F.count("*").alias("n_items"),
    F.countDistinct("seller_id").alias("n_sellers"),
    F.countDistinct("category").alias("n_categories"),
)

# --- 评价：只保留 1–5 分；一单多条取最新一条
raw_reviews = read("olist_order_reviews_dataset.csv")
reviews = (raw_reviews
           .withColumn("score_int", F.col("review_score").cast("int"))
           .filter(F.col("score_int").between(1, 5))
           .withColumn("review_ts", F.to_timestamp("review_creation_date"))
           .withColumn("answer_ts", F.to_timestamp("review_answer_timestamp")))
wr = (Window.partitionBy("order_id")
      .orderBy(F.col("review_ts").desc_nulls_last(), F.col("answer_ts").desc_nulls_last()))
reviews = (reviews.withColumn("rn", F.row_number().over(wr)).filter("rn = 1")
           .select("order_id", F.col("score_int").alias("review_score"), "review_ts"))

# --- 汇总成订单宽表
oc = (orders
      .join(customers, "customer_id", "left")
      .join(pay_agg, "order_id", "left")
      .join(pay_primary, "order_id", "left")
      .join(items_agg, "order_id", "left")
      .join(items_cat, "order_id", "left")
      .join(reviews, "order_id", "left")
      .withColumn("is_delivered", F.when(F.col("order_status") == "delivered", 1).otherwise(0))
      # 收入口径：delivered 订单的支付金额；支付缺失时用 price+freight 兜底
      .withColumn("revenue", F.when(F.col("is_delivered") == 1,
                                    F.coalesce(F.col("pay_value"),
                                               F.coalesce(F.col("price_sum"), F.lit(0.0)) +
                                               F.coalesce(F.col("freight_sum"), F.lit(0.0)))).otherwise(F.lit(None).cast("double")))
      .withColumn("primary_category", F.coalesce("primary_category", F.lit("unknown")))
      .select("order_id", "customer_id", "customer_unique_id", "customer_state", "order_status",
              "purchase_ts", "approved_ts", "carrier_ts", "delivered_ts", "estimated_ts",
              "is_delivered", "revenue", "pay_value", "price_sum", "freight_sum",
              "n_items", "n_sellers", "n_categories", "primary_category",
              "payment_type", "installments", "review_score", "review_ts")
      .cache())

oc.write.mode("overwrite").parquet(f"{OUT}/cleaned_orders")
print("cleaned_orders rows:", oc.count())

# ============================================================ 2. 用户特征
def ols_slope(n_col, sx, sy, sxy, sx2):
    """最小二乘斜率 =(n*Σxy - Σx*Σy)/(n*Σx² - (Σx)²)，分母为 0 时返回 0"""
    num = n_col * sxy - sx * sy
    den = n_col * sx2 - sx * sx
    return F.when((n_col >= 3) & (den != 0), num / den).otherwise(F.lit(0.0))

def build_features(cutpoint):
    T = F.to_timestamp(F.lit(cutpoint + " 23:59:59"))
    d = (oc.filter((F.col("is_delivered") == 1) & (F.col("purchase_ts") <= T))
           .withColumn("purchase_ts", F.col("purchase_ts"))
           .withColumn("days_to_deliver", (F.col("delivered_ts").cast("long") - F.col("purchase_ts").cast("long")) / 86400.0)
           .withColumn("is_late", F.when((F.col("delivered_ts").isNotNull()) & (F.col("estimated_ts").isNotNull()) &
                                         (F.col("delivered_ts") > F.col("estimated_ts")), 1).otherwise(0))
           .withColumn("has_delivery_date", F.when((F.col("delivered_ts").isNotNull()) & (F.col("estimated_ts").isNotNull()), 1).otherwise(0))
           .withColumn("is_bad_review", F.when(F.col("review_score") <= 2, 1).otherwise(0)))
    d = d.cache()
    wstart = F.date_sub(T, FEATURE_WINDOW_DAYS)

    # 样本用户：近 180 天有 delivered 订单
    sample = (d.filter((F.col("purchase_ts") > wstart) & (F.col("purchase_ts") <= T))
              .select("customer_unique_id").distinct())

    # 订单序号 / 上一单时间
    wu = Window.partitionBy("customer_unique_id").orderBy("purchase_ts", "order_id")
    dseq = (d.withColumn("order_seq", F.row_number().over(wu))
             .withColumn("prev_ts", F.lag("purchase_ts").over(wu))
             .withColumn("gap_days", (F.col("purchase_ts").cast("long") - F.col("prev_ts").cast("long")) / 86400.0))

    # (a) 全周期聚合（截至 T）
    agg_all = d.groupBy("customer_unique_id").agg(
        F.min("purchase_ts").alias("first_ts"),
        F.max("purchase_ts").alias("last_ts"),
        F.count("*").alias("freq_all"),
        F.sum("revenue").alias("monetary_all"),
        F.avg("revenue").alias("avg_order_value"),
        F.max("revenue").alias("max_order_value"),
        F.avg("n_items").alias("avg_items"),
        F.countDistinct("primary_category").alias("n_categories"),
        F.sum("is_late").alias("late_cnt"),
        F.sum("has_delivery_date").alias("n_dated"),
        F.avg("days_to_deliver").alias("avg_delivery_days"),
        F.avg("review_score").alias("avg_review"),
        F.count("review_score").alias("n_reviews"),
        F.sum("is_bad_review").alias("bad_review_cnt"),
        F.sum(F.when(F.col("payment_type") == "credit_card", 1.0).otherwise(0.0)).alias("cc_n"),
        F.sum(F.when(F.col("payment_type") == "boleto", 1.0).otherwise(0.0)).alias("boleto_n"),
        F.sum(F.when(F.col("payment_type") == "voucher", 1.0).otherwise(0.0)).alias("voucher_n"),
        F.sum(F.when(F.col("payment_type") == "debit_card", 1.0).otherwise(0.0)).alias("debit_n"),
        F.avg("installments").alias("avg_installments"),
        F.max("installments").alias("max_installments"),
        F.sum("price_sum").alias("price_total"),
        F.sum("freight_sum").alias("freight_total"),
        F.countDistinct(F.date_format("purchase_ts", "yyyy-MM")).alias("active_months"),
        F.max("customer_state").alias("customer_state"),
    )

    # (b) 近 180 天聚合
    agg_180 = (d.filter((F.col("purchase_ts") > wstart) & (F.col("purchase_ts") <= T))
               .groupBy("customer_unique_id").agg(
                   F.count("*").alias("freq_180"),
                   F.sum("revenue").alias("monetary_180"),
                   F.avg("n_items").alias("avg_items_180")))

    # (c) 购买间隔统计 + 间隔趋势斜率
    gaps = dseq.filter(F.col("gap_days").isNotNull())
    gap_agg = gaps.groupBy("customer_unique_id").agg(
        F.avg("gap_days").alias("avg_interval_days"),
        F.stddev_pop("gap_days").alias("std_interval_days"),
        F.count("*").alias("n_gaps"),
        F.sum("gap_days").alias("sy"),
        F.sum(F.col("order_seq") * F.col("gap_days")).alias("sxy"),
        F.sum("order_seq").alias("sx"),
        F.sum(F.col("order_seq") * F.col("order_seq")).alias("sx2"),
    ).withColumn("interval_trend_slope", ols_slope(F.col("n_gaps"), F.col("sx"), F.col("sy"), F.col("sxy"), F.col("sx2"))) \
     .select("customer_unique_id", "avg_interval_days", "std_interval_days", "interval_trend_slope")

    # (d) 订单金额趋势斜率
    amt_agg = dseq.groupBy("customer_unique_id").agg(
        F.count("*").alias("n_o"),
        F.sum("revenue").alias("sy"),
        F.sum(F.col("order_seq") * F.col("revenue")).alias("sxy"),
        F.sum("order_seq").alias("sx"),
        F.sum(F.col("order_seq") * F.col("order_seq")).alias("sx2"),
    ).withColumn("amount_trend_slope", ols_slope(F.col("n_o"), F.col("sx"), F.col("sy"), F.col("sxy"), F.col("sx2"))) \
     .select("customer_unique_id", "amount_trend_slope")

    # (e) 品类偏好：最多购买的品类 + 集中度（top 品类订单占比）
    cat_cnt = d.groupBy("customer_unique_id", "primary_category").agg(F.count("*").alias("cat_cnt"))
    wc = Window.partitionBy("customer_unique_id").orderBy(F.desc("cat_cnt"), F.asc("primary_category"))
    cat_top = (cat_cnt.withColumn("rn", F.row_number().over(wc)).filter("rn = 1")
               .select("customer_unique_id", F.col("primary_category").alias("top_category"),
                       F.col("cat_cnt").alias("top_cat_cnt")))

    # (f) 取消单数（≤T）
    canceled = (oc.filter((F.col("order_status") == "canceled") & (F.col("purchase_ts") <= T))
                .groupBy("customer_unique_id").agg(F.count("*").alias("canceled_orders_all")))

    feat = (sample
            .join(agg_all, "customer_unique_id", "inner")
            .join(agg_180, "customer_unique_id", "left")
            .join(gap_agg, "customer_unique_id", "left")
            .join(amt_agg, "customer_unique_id", "left")
            .join(cat_top, "customer_unique_id", "left")
            .join(canceled, "customer_unique_id", "left")
            .fillna({"freq_180": 0, "monetary_180": 0.0, "avg_items_180": 0.0,
                     "canceled_orders_all": 0, "top_cat_cnt": 0})
            .withColumn("cutpoint", F.lit(cutpoint))
            .withColumn("recency_days", (T.cast("long") - F.col("last_ts").cast("long")) / 86400.0)
            .withColumn("tenure_days", (T.cast("long") - F.col("first_ts").cast("long")) / 86400.0)
            .withColumn("span_days", (F.col("last_ts").cast("long") - F.col("first_ts").cast("long")) / 86400.0)
            .withColumn("late_rate", F.when(F.col("n_dated") > 0, F.col("late_cnt") / F.col("n_dated")).otherwise(0.0))
            .withColumn("bad_review_rate", F.when(F.col("n_reviews") > 0, F.col("bad_review_cnt") / F.col("n_reviews")).otherwise(0.0))
            .withColumn("reviewed_rate", F.col("n_reviews") / F.col("freq_all"))
            .withColumn("cat_concentration", F.col("top_cat_cnt") / F.col("freq_all"))
            .withColumn("credit_share", F.col("cc_n") / F.col("freq_all"))
            .withColumn("boleto_share", F.col("boleto_n") / F.col("freq_all"))
            .withColumn("voucher_share", F.col("voucher_n") / F.col("freq_all"))
            .withColumn("debit_share", F.col("debit_n") / F.col("freq_all"))
            .withColumn("freight_ratio", F.when((F.col("price_total") + F.col("freight_total")) > 0,
                                                F.col("freight_total") / (F.col("price_total") + F.col("freight_total"))).otherwise(0.0))
            # 缺失填充（ML 向量不能有 null）
            .withColumn("avg_interval_days", F.coalesce("avg_interval_days", F.lit(-1.0)))
            .withColumn("std_interval_days", F.coalesce("std_interval_days", F.lit(-1.0)))
            .withColumn("interval_trend_slope", F.coalesce("interval_trend_slope", F.lit(0.0)))
            .withColumn("amount_trend_slope", F.coalesce("amount_trend_slope", F.lit(0.0)))
            .withColumn("avg_review", F.coalesce("avg_review", F.lit(-1.0)))
            .withColumn("avg_delivery_days", F.coalesce("avg_delivery_days", F.lit(-1.0)))
            .withColumn("avg_installments", F.coalesce("avg_installments", F.lit(1.0)))
            .withColumn("max_installments", F.coalesce("max_installments", F.lit(1)))
            .withColumn("top_category", F.coalesce("top_category", F.lit("unknown")))
            .withColumn("customer_state", F.coalesce("customer_state", F.lit("unknown")))
            .drop("first_ts", "last_ts", "cc_n", "boleto_n", "voucher_n", "debit_n", "n_dated",
                  "price_total", "freight_total", "top_cat_cnt"))

    # ---------- 标签
    Tend = F.date_add(T, W_DAYS)
    future = (oc.filter((F.col("is_delivered") == 1) & (F.col("purchase_ts") > T) & (F.col("purchase_ts") <= Tend))
              .select("customer_unique_id").distinct()
              .withColumn("repeat_120", F.lit(1)))
    labels = (sample.join(future, "customer_unique_id", "left")
              .fillna({"repeat_120": 0})
              .withColumn("churn", 1 - F.col("repeat_120"))
              .withColumn("cutpoint", F.lit(cutpoint)))
    p75 = feat.approxQuantile("monetary_all", [0.75], 0.001)[0]
    labels = (labels.join(feat.select("customer_unique_id", "monetary_all"), "customer_unique_id", "left")
              .withColumn("is_high_value", F.when(F.col("monetary_all") >= p75, 1).otherwise(0))
              .withColumn("high_value_churn", F.when((F.col("churn") == 1) & (F.col("is_high_value") == 1), 1).otherwise(0))
              .select("customer_unique_id", "cutpoint", "repeat_120", "churn", "is_high_value", "high_value_churn"))
    stats = labels.agg(F.count("*"), F.sum("repeat_120"), F.sum("high_value_churn")).first()
    print(f"[{cutpoint}] samples={stats[0]} positives(repeat_120=1)={stats[1]} "
          f"high_value_churn={stats[2]} monetary_p75={p75:.2f}")
    feat = feat.drop("monetary_all").join(
        labels.select("customer_unique_id", "cutpoint", "is_high_value"), ["customer_unique_id", "cutpoint"], "left")
    feat = feat.join(agg_all.select("customer_unique_id", "monetary_all"), "customer_unique_id", "left")
    return feat, labels

f1, l1 = build_features(T_TRAIN)
f2, l2 = build_features(T_SCORE)
features = f1.unionByName(f2).cache()
labels = l1.unionByName(l2).cache()
print("features columns:", len(features.columns), "rows:", features.count())
features.write.mode("overwrite").parquet(f"{OUT}/user_features")
labels.write.mode("overwrite").parquet(f"{OUT}/user_labels")

# ============================================================ 3. 回放事件流
# 订单生命周期事件：created -> approved -> shipped -> delivered -> reviewed
tot = (oc.filter(F.col("is_delivered") == 1)
       .groupBy("customer_unique_id").agg(F.sum("revenue").alias("history_monetary")))
p75u = tot.approxQuantile("history_monetary", [0.75], 0.001)[0]
oc_e = oc.join(tot, "customer_unique_id", "left") \
         .withColumn("is_high_value", F.when(F.col("history_monetary") >= p75u, 1).otherwise(0)) \
         .filter(F.col("customer_unique_id").isNotNull())

# 保证事件顺序合法：approved >= purchase；shipped >= purchase；delivered >= purchase
created_df = (oc_e.filter(F.col("purchase_ts").isNotNull())
              .select(F.lit("created").alias("event_type"), "order_id", "customer_unique_id", "customer_state",
                      F.col("purchase_ts").alias("event_time"), F.col("revenue").alias("payment_value"),
                      F.col("estimated_ts").alias("estimated_delivery_date"), "primary_category",
                      "is_high_value", "history_monetary", F.lit(None).cast("int").alias("review_score")))
approved_df =(oc_e.filter((F.col("approved_ts").isNotNull()) & (F.col("approved_ts") >= F.col("purchase_ts")))
               .select(F.lit("approved").alias("event_type"), "order_id", "customer_unique_id", "customer_state",
                       F.col("approved_ts").alias("event_time"), F.col("revenue").alias("payment_value"),
                       F.col("estimated_ts").alias("estimated_delivery_date"), "primary_category",
                       "is_high_value", "history_monetary", F.lit(None).cast("int").alias("review_score")))
shipped_df = (oc_e.filter((F.col("carrier_ts").isNotNull()) & (F.col("carrier_ts") >= F.col("purchase_ts")))
              .select(F.lit("shipped").alias("event_type"), "order_id", "customer_unique_id", "customer_state",
                      F.col("carrier_ts").alias("event_time"), F.col("revenue").alias("payment_value"),
                      F.col("estimated_ts").alias("estimated_delivery_date"), "primary_category",
                      "is_high_value", "history_monetary", F.lit(None).cast("int").alias("review_score")))
delivered_df = (oc_e.filter((F.col("delivered_ts").isNotNull()) & (F.col("delivered_ts") >= F.col("purchase_ts")))
                .select(F.lit("delivered").alias("event_type"), "order_id", "customer_unique_id", "customer_state",
                        F.col("delivered_ts").alias("event_time"), F.col("revenue").alias("payment_value"),
                        F.col("estimated_ts").alias("estimated_delivery_date"), "primary_category",
                        "is_high_value", "history_monetary", F.lit(None).cast("int").alias("review_score")))
reviewed_df = (oc_e.filter(F.col("review_ts").isNotNull() & F.col("delivered_ts").isNotNull())
               .select(F.lit("reviewed").alias("event_type"), "order_id", "customer_unique_id", "customer_state",
                       F.greatest("review_ts", F.col("delivered_ts")).alias("event_time"),
                       F.col("revenue").alias("payment_value"), F.col("estimated_ts").alias("estimated_delivery_date"),
                       "primary_category", "is_high_value", "history_monetary", "review_score"))

events = (created_df.unionByName(approved_df).unionByName(shipped_df)
          .unionByName(delivered_df).unionByName(reviewed_df)
          .withColumn("event_time", F.date_format("event_time", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("estimated_delivery_date", F.date_format("estimated_delivery_date", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("payment_value", F.round("payment_value", 2))
          .withColumn("history_monetary", F.round("history_monetary", 2))
          .filter(F.col("event_time").isNotNull()))
events = events.repartition(1).sortWithinPartitions("event_time")
(events.write.mode("overwrite").option("header", "true").option("sep", ",")
 .csv(f"{OUT}/order_events"))
print("events rows:", events.count(), "| high_value threshold:", p75u)
print("FEATURES_DONE")
spark.stop()

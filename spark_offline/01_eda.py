# -*- coding: utf-8 -*-
"""
01_eda.py —— Spark 离线探索性分析（EDA）
目的：
  1) 摸清 9 张表的规模、缺失、重复、异常（为 data_profile.md 提供数字）
  2) 统计订单各阶段时长（created->approved / approved->shipped / shipped->delivered，
     以及 delivered vs estimated）→ 为 Flink 实时触发阈值提供依据
  3) 统计复购间隔 → 为"复购窗口提醒"提供依据
  4) 扫描不同截点 T / 标签窗口 W 下的样本量与正样本数 → 定稿标签口径

运行（WSL）：
  spark-submit --master spark://localhost:7077 /mnt/c/.../spark_offline/01_eda.py
输出：
  output/eda/*.csv  +  output/eda/eda_summary.md
"""
import os
import json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

ROOT = os.environ.get("PROJECT_ROOT", "/mnt/c/Users/AetherSeptum/Desktop/deskfile/bigdata_project")
RAW = f"{ROOT}/data/raw"
OUT = f"{ROOT}/output/eda"
os.makedirs(OUT, exist_ok=True)

spark = (SparkSession.builder.appName("olist-eda")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

lines = []          # markdown 汇总
def log(s=""):
    print(s)
    lines.append(s)

def read(name):
    return spark.read.csv(f"{RAW}/{name}", header=True, inferSchema=False, escape='"')

def q(col, p):
    return F.expr(f"percentile_approx(CAST({col} AS DOUBLE), {p})")

# ---------------------------------------------------------------- 1. 表规模
TABLES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
dfs = {k: read(v).cache() for k, v in TABLES.items()}

log("# Olist EDA 汇总（01_eda.py 自动生成）\n")
log("## 1. 表规模\n")
log("| 表 | 行数 | 列数 | 列名 |")
log("|---|---|---|---|")
for k, df in dfs.items():
    log(f"| {k} | {df.count()} | {len(df.columns)} | {', '.join(df.columns)} |")
log()

# ---------------------------------------------------------------- 2. 订单主表
orders = dfs["orders"]
for c in ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
          "order_delivered_customer_date", "order_estimated_delivery_date"]:
    orders = orders.withColumn(c, F.to_timestamp(c))
orders = orders.cache()

log("## 2. 订单状态与时间范围\n")
st = orders.groupBy("order_status").count().orderBy(F.desc("count"))
log("| order_status | 订单数 | 占比 |")
log("|---|---|---|")
tot = orders.count()
for r in st.collect():
    log(f"| {r['order_status']} | {r['count']} | {r['count']/tot:.2%} |")
log()

ts = orders.agg(F.min("order_purchase_timestamp"), F.max("order_purchase_timestamp"),
                 F.min("order_approved_at"), F.max("order_approved_at"),
                 F.max("order_delivered_customer_date")).first()
log(f"- 下单时间范围：{ts[0]} ~ {ts[1]}")
log(f"- 支付确认时间范围：{ts[2]} ~ {ts[3]}")
log(f"- 最晚签收时间：{ts[4]}\n")

# 缺失率
log("## 3. 缺失率\n")
log("| 表.字段 | 缺失数 | 缺失率 |")
log("|---|---|---|")
for k, cols in [("orders", orders.columns), ("customers", dfs["customers"].columns),
                ("order_items", dfs["order_items"].columns), ("payments", dfs["payments"].columns),
                ("reviews", dfs["reviews"].columns), ("products", dfs["products"].columns)]:
    df = dfs[k]
    n = df.count()
    for c in cols:
        miss = df.filter(F.col(c).isNull() | (F.trim(F.col(c)) == "")).count()
        if miss > 0:
            log(f"| {k}.{c} | {miss} | {miss/n:.3%} |")
log()

# 重复
log("## 4. 重复与异常记录\n")
geo = dfs["geolocation"]
geo_n, geo_d = geo.count(), geo.dropDuplicates().count()
geo_key_d = geo.dropDuplicates(["geolocation_zip_code_prefix"]).count()
log(f"- geolocation：{geo_n} 行，完全去重后 {geo_d} 行（重复 {geo_n - geo_d}，{1-geo_d/geo_n:.1%}）；"
    f"不同 zip 前缀仅 {geo_key_d} 个 → 一对多，建模前需按 zip 聚合，不能直接 join")
rev = dfs["reviews"]
log(f"- reviews：{rev.count()} 行，review_id 去重 {rev.select('review_id').distinct().count()}，"
    f"order_id 去重 {rev.select('order_id').distinct().count()}（存在一单多条评价）")
pay = dfs["payments"]
multi_pay = pay.groupBy("order_id").count().filter("count > 1").count()
zero_pay = pay.filter(F.col("payment_value").cast("double") <= 0).count()
log(f"- payments：{pay.count()} 行，覆盖 {pay.select('order_id').distinct().count()} 个订单；"
    f"拆分为多笔支付的订单 {multi_pay} 个；payment_value<=0 的记录 {zero_pay} 条")
log(f"- order_items：{dfs['order_items'].count()} 行（一单多商品），覆盖 "
    f"{dfs['order_items'].select('order_id').distinct().count()} 个订单")
log(f"- 时间字段在 CSV 中为字符串（如 '2017-10-02 10:56:33'），必须显式解析为 timestamp\n")

# 支付方式 / 评分分布
log("## 5. 支付方式与评价分布\n")
pt = pay.groupBy("payment_type").count().orderBy(F.desc("count")).collect()
log("- 支付方式：" + "，".join(f"{r['payment_type']} {r['count']}" for r in pt))
rs = rev.groupBy(F.col("review_score").cast("int").alias("score")).count().orderBy("score").collect()
log("- 评价分：" + "，".join(f"{r['score']}分 {r['count']}" for r in rs))
log()

# ---------------------------------------------------------------- 6. 各阶段时长
log("## 6. 订单各阶段时长（delivered 订单）\n")
dl = orders.filter("order_status = 'delivered'")
stage = dl.select(
    (F.col("order_approved_at").cast("long") - F.col("order_purchase_timestamp").cast("long")).alias("purchase_to_approved_s"),
    (F.col("order_delivered_carrier_date").cast("long") - F.col("order_approved_at").cast("long")).alias("approved_to_carrier_s"),
    (F.col("order_delivered_customer_date").cast("long") - F.col("order_delivered_carrier_date").cast("long")).alias("carrier_to_customer_s"),
    (F.col("order_delivered_customer_date").cast("long") - F.col("order_purchase_timestamp").cast("long")).alias("purchase_to_delivered_s"),
    (F.col("order_delivered_customer_date").cast("long") - F.col("order_estimated_delivery_date").cast("long")).alias("delay_vs_estimated_s"),
)
log("| 阶段 | 样本数 | P25 | 中位数 | P75 | P90 | P95 |")
log("|---|---|---|---|---|---|---|")
stage_stats = {}
for c in stage.columns:
    r = stage.filter(F.col(c).isNotNull()).select(
        F.count("*"), q(c, 0.25), q(c, 0.5), q(c, 0.75), q(c, 0.9), q(c, 0.95)).first()
    stage_stats[c] = [r[0], r[1], r[2], r[3], r[4], r[5]]
    unit = "/86400" if "delivered" in c or "delay" in c else ""
    if unit:
        log(f"| {c}（天） | {r[0]} | {r[1]/86400:.2f} | {r[2]/86400:.2f} | {r[3]/86400:.2f} | {r[4]/86400:.2f} | {r[5]/86400:.2f} |")
    else:
        log(f"| {c}（小时） | {r[0]} | {r[1]/3600:.2f} | {r[2]/3600:.2f} | {r[3]/3600:.2f} | {r[4]/3600:.2f} | {r[5]/3600:.2f} |")
log()
stage_neg = stage.filter("purchase_to_approved_s < 0").count()
log(f"- 异常：approved 早于 purchase 的订单 {stage_neg} 个")
delay_neg = stage.filter("delay_vs_estimated_s < 0").count()
delay_pos = stage.filter("delay_vs_estimated_s > 0").count()
log(f"- 配送提前 {delay_neg} 单，超时 {delay_pos} 单（超时率 {delay_pos/(delay_pos+delay_neg):.2%}）")
# 超时赔付/关怀阈值
log(f"- 对 Flink 阈值的含义：created→approved 中位数 "
    f"{stage_stats['purchase_to_approved_s'][2]/3600:.2f} 小时（P90 {stage_stats['purchase_to_approved_s'][4]/3600:.2f} 小时）")
log()

# ---------------------------------------------------------------- 7. 复购
log("## 7. 用户复购统计\n")
cust = dfs["customers"].select("customer_id", "customer_unique_id", "customer_state")
join = (dl.join(cust, "customer_id", "inner")
          .select("order_id", "customer_unique_id", "customer_state",
                  "order_purchase_timestamp", "order_delivered_customer_date"))
user_orders = join.groupBy("customer_unique_id").agg(
    F.count("*").alias("n_orders"),
    F.min("order_purchase_timestamp").alias("first_ts"),
    F.max("order_purchase_timestamp").alias("last_ts"))
log(f"- delivered 订单数：{join.count()}，独立用户（customer_unique_id）：{user_orders.count()}")
rep = user_orders.filter("n_orders >= 2").count()
log(f"- 复购用户（>=2 笔 delivered）：{rep}（{rep/user_orders.count():.2%}），最多 {user_orders.agg(F.max('n_orders')).first()[0]} 单")
dist = user_orders.groupBy("n_orders").count().orderBy("n_orders").limit(8).collect()
log("- 订单数分布：" + "，".join(f"{r['n_orders']}单:{r['count']}人" for r in dist))
log()

# 复购间隔（同一用户相邻两笔订单的天数）
from pyspark.sql.window import Window
w = Window.partitionBy("customer_unique_id").orderBy("order_purchase_timestamp")
seq = join.withColumn("prev_ts", F.lag("order_purchase_timestamp").over(w))
gaps = (seq.filter("prev_ts is not null")
        .withColumn("gap_days", (F.col("order_purchase_timestamp").cast("long") - F.col("prev_ts").cast("long")) / 86400.0))
for p in [0.25, 0.5, 0.75, 0.9]:
    pass
r = gaps.select(F.count("*"), q("gap_days", 0.25), q("gap_days", 0.5), q("gap_days", 0.75), q("gap_days", 0.9)).first()
log(f"- 相邻两笔订单间隔（天）：n={r[0]}，P25={r[1]:.1f}，中位数={r[2]:.1f}，P75={r[3]:.1f}，P90={r[4]:.1f}")
buckets = gaps.select(F.when(F.col("gap_days") <= 30, "<=30天")
                      .when(F.col("gap_days") <= 60, "31-60天")
                      .when(F.col("gap_days") <= 90, "61-90天")
                      .when(F.col("gap_days") <= 120, "91-120天")
                      .otherwise(">120天").alias("bucket")).groupBy("bucket").count().collect()
log("- 复购间隔分布：" + "，".join(f"{x['bucket']} {x['count']}" for x in buckets))
log()

# ---------------------------------------------------------------- 8. 金额
log("## 8. 订单金额\n")
pay_sum = pay.groupBy("order_id").agg(F.sum("payment_value").alias("pay_value"))
amt = dl.join(pay_sum, "order_id", "left").select(F.col("pay_value").cast("double")).filter(F.col("pay_value").isNotNull())
a = amt.select(F.count("*"), F.mean("pay_value"), q("pay_value", 0.5), q("pay_value", 0.75), q("pay_value", 0.9), F.max("pay_value")).first()
log(f"- 订单支付金额（BRL）：n={a[0]}，均值={a[1]:.2f}，中位数={a[2]:.2f}，P75={a[3]:.2f}，P90={a[4]:.2f}，最大={a[5]:.2f}")
item_agg = dfs["order_items"].groupBy("order_id").agg(
    F.sum(F.col("price").cast("double")).alias("price_sum"),
    F.sum(F.col("freight_value").cast("double")).alias("freight_sum"))
fr = (item_agg.withColumn("fr", F.col("freight_sum") / (F.col("price_sum") + F.col("freight_sum")))
      .filter("(freight_sum + price_sum) > 0"))
frq = fr.select(q("fr", 0.5), q("fr", 0.9)).first()
log(f"- 运费占比（freight/(price+freight)）：中位数={frq[0]:.3f}，P90={frq[1]:.3f}\n")

# ---------------------------------------------------------------- 9. 截点/标签窗口扫描
log("## 9. 截点 T 与标签窗口 W 扫描（样本=在 [T-180d, T] 有 >=1 笔 delivered 订单的用户；标签=(T, T+W] 有新的 delivered 订单）\n")
log("| 截点 T | W(天) | 样本用户数 | 复购(正样本) | 正样本率 | 标签窗口内订单总数 |")
log("|---|---|---|---|---|---|")
scan_rows = []
for t in ["2018-01-31", "2018-02-28", "2018-03-31", "2018-04-30"]:
    T = F.to_timestamp(F.lit(t + " 00:00:00"))
    feat = join.filter((F.col("order_purchase_timestamp") >= F.date_sub(T, 180)) &
                       (F.col("order_purchase_timestamp") <= T))
    users = feat.select("customer_unique_id").distinct()
    for wd in [60, 90, 120, 150]:
        lab = join.filter((F.col("order_purchase_timestamp") > T) &
                          (F.col("order_purchase_timestamp") <= F.date_add(T, wd)))
        pos = users.join(lab.select("customer_unique_id").distinct(), "customer_unique_id", "inner").count()
        n = users.count()
        scan_rows.append(dict(T=t, W=wd, n_users=n, n_pos=pos, pos_rate=pos / n if n else 0,
                              label_window_orders=lab.count()))
        log(f"| {t} | {wd} | {n} | {pos} | {pos/n:.2%} | {lab.count()} |")
log()

# 按月订单量
log("## 10. 按月订单量（全部状态 / delivered）\n")
mon = orders.withColumn("ym", F.date_format("order_purchase_timestamp", "yyyy-MM"))
mon_d = dl.withColumn("ym", F.date_format("order_purchase_timestamp", "yyyy-MM"))
m = (mon.groupBy("ym").count().withColumnRenamed("count", "all_orders")
     .join(mon_d.groupBy("ym").count().withColumnRenamed("count", "delivered_orders"), "ym", "left")
     .orderBy("ym"))
log("| 月份 | 全部订单 | delivered |")
log("|---|---|---|")
months = []
for r in m.collect():
    log(f"| {r['ym']} | {r['all_orders']} | {r['delivered_orders']} |")
    months.append(dict(ym=r["ym"], all_orders=r["all_orders"], delivered_orders=r["delivered_orders"]))
log()

# 让 spark 闲下来时写 csv
import csv
def dump(name, rows):
    if not rows:
        return
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        wr.writeheader()
        wr.writerows(rows)

dump("cutpoint_scan.csv", scan_rows)
dump("monthly_orders.csv", months)
with open(f"{OUT}/stage_duration_stats.json", "w", encoding="utf-8") as f:
    json.dump(stage_stats, f, indent=2, default=str)
with open(f"{OUT}/eda_summary.md", "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")

print("EDA_DONE ->", OUT)
spark.stop()

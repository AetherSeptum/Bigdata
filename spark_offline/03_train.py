# -*- coding: utf-8 -*-
"""
03_train.py —— Spark MLlib 复购/流失预测

数据：
  output/user_features + output/user_labels
  训练：cutpoint=2018-02-28（34,215 用户，338 正样本 / 0.99%）
  时间外验证：cutpoint=2018-03-31（36,921 用户，340 正样本 / 0.92%）—— 标签窗口 (T, T+120d]，T 之后数据对模型完全不可见
模型：
  - 逻辑回归（基线，weightCol 平衡类别）
  - 随机森林（weightCol）
  - GBT（weightCol）
评估（正样本 ~1%，不用准确率）：
  ROC-AUC / PR-AUC / KS / Recall@TopK / Lift@TopK（K=5%,10%,20%）
  + 按业务代价调阈值：期望代价 = 漏报(流失未挽回) × C_FN + 错报(券发给了本来会复购的人) × C_FP
输出：
  output/model_metrics.json
  output/feature_importance.csv
  output/threshold_analysis.csv
  output/churn_scores/         （Parquet：T2 全量用户流失概率 + 分层，供策略层/看板使用）
  output/valid_predictions.csv （验证集预测，供看板画 ROC/PR/校准曲线）

运行：spark-submit --master spark://localhost:7077 spark_offline/03_train.py
"""
import os, json
import numpy as np
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

ROOT = os.environ.get("PROJECT_ROOT", "/mnt/c/Users/AetherSeptum/Desktop/deskfile/bigdata_project")
OUT = f"{ROOT}/output"
T_TRAIN, T_VALID = "2018-02-28", "2018-03-31"

# 业务代价（BRL）：漏报 = 一个流失高价值用户没被挽回，损失其未来价值；错报 = 发了一张券
C_FN = 300.0   # 漏报代价：平均客户未来价值（约 2 单 × 客单 ~150）
C_FP = 15.0    # 错报代价：券面额/触达成本

spark = (SparkSession.builder.appName("olist-mllib")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

feats = spark.read.parquet(f"{OUT}/user_features")
labels = spark.read.parquet(f"{OUT}/user_labels")
df = feats.join(labels.select("customer_unique_id", "cutpoint", "repeat_120", "churn", "high_value_churn"),
                ["customer_unique_id", "cutpoint"], "inner")

NUMERIC = ["recency_days", "freq_180", "monetary_180", "avg_items_180",
           "freq_all", "monetary_all", "avg_order_value", "max_order_value", "avg_items",
           "tenure_days", "span_days", "avg_interval_days", "std_interval_days",
           "interval_trend_slope", "amount_trend_slope", "n_categories", "cat_concentration",
           "active_months", "freight_ratio", "credit_share", "boleto_share", "voucher_share",
           "debit_share", "avg_installments", "max_installments", "avg_review", "bad_review_cnt",
           "bad_review_rate", "reviewed_rate", "late_cnt", "late_rate", "avg_delivery_days",
           "canceled_orders_all"]
CATS = ["customer_state", "top_category"]
LABEL = "repeat_120"

train = df.filter(F.col("cutpoint") == T_TRAIN).cache()
valid = df.filter(F.col("cutpoint") == T_VALID).cache()
n_train, p_train = train.count(), train.filter(F.col(LABEL) == 1).count()
n_valid, p_valid = valid.count(), valid.filter(F.col(LABEL) == 1).count()
print(f"train: n={n_train}, pos={p_train} ({p_train/n_train:.2%}) | valid: n={n_valid}, pos={p_valid} ({p_valid/n_valid:.2%})")

# 类别权重：正样本权重 = N/(2P)，负样本 = N/(2(N-P))，使两类总权重相等
def add_weight(d):
    n = d.count(); p = d.filter(F.col(LABEL) == 1).count()
    w_pos, w_neg = n / (2.0 * p), n / (2.0 * (n - p))
    return d.withColumn("weight", F.when(F.col(LABEL) == 1, F.lit(w_pos)).otherwise(F.lit(w_neg)))

train = add_weight(train)
valid = add_weight(valid)
for split in (train, valid):
    print(f"  weight pos={split.filter(F.col(LABEL)==1).select('weight').first()[0]:.1f}, "
          f"neg={split.filter(F.col(LABEL)==0).select('weight').first()[0]:.3f}")

# ---------------- 预处理 Pipeline
indexers = [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep") for c in CATS]
encoder = OneHotEncoder(inputCols=[c + "_idx" for c in CATS], outputCols=[c + "_oh" for c in CATS], handleInvalid="keep")
assembler = VectorAssembler(inputCols=NUMERIC + [c + "_oh" for c in CATS], outputCol="raw_features", handleInvalid="skip")
scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=False, withStd=True)
prep_stages = indexers + [encoder, assembler, scaler]

# ---------------- 评估函数（numpy）
def auc_roc(y, p):
    y = np.asarray(y); p = np.asarray(p)
    order = np.argsort(p)
    ranks = np.empty(len(p), dtype=float)
    sp = p[order]
    i = 0
    while i < len(sp):
        j = i
        while j + 1 < len(sp) and sp[j + 1] == sp[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1
        i = j + 1
    npos = y.sum(); nneg = len(y) - npos
    return (ranks[y == 1].sum() - npos * (npos + 1) / 2.0) / (npos * nneg)

def pr_auc(y, p):
    """平均精度 AP = Σ (R_n − R_{n−1}) · P_n（按分数降序逐点）"""
    y = np.asarray(y); p = np.asarray(p)
    order = np.argsort(-p)
    ys = y[order]
    tp = np.cumsum(ys); fp = np.cumsum(1 - ys)
    precision = tp / np.maximum(tp + fp, 1)
    recall = tp / ys.sum()
    prev = np.concatenate([[0.0], recall[:-1]])
    return float(((recall - prev) * precision).sum())

def ks_stat(y, p):
    y = np.asarray(y); p = np.asarray(p)
    order = np.argsort(-p); ys = y[order]
    tpr = np.cumsum(ys) / ys.sum()
    fpr = np.cumsum(1 - ys) / (len(ys) - ys.sum())
    return float(np.max(np.abs(tpr - fpr)))

def topk_metrics(y, p, k):
    y = np.asarray(y); p = np.asarray(p)
    n_top = max(1, int(round(len(y) * k)))
    idx = np.argsort(-p)[:n_top]
    hits = y[idx].sum()
    return dict(k=k, n_top=n_top, hits=int(hits),
                recall=float(hits / y.sum()),
                precision=float(hits / n_top),
                lift=float((hits / n_top) / (y.sum() / len(y))))

def evaluate(y, p, name):
    m = dict(model=name, auc_roc=float(auc_roc(y, p)), pr_auc=pr_auc(y, p), ks=ks_stat(y, p),
             base_rate=float(np.mean(y)))
    for k in (0.05, 0.10, 0.20):
        tk = topk_metrics(y, p, k)
        m[f"recall@top{int(k*100)}"] = tk["recall"]
        m[f"lift@top{int(k*100)}"] = tk["lift"]
        m[f"precision@top{int(k*100)}"] = tk["precision"]
    return m

# ---------------- 模型
models = {
    "LR": LogisticRegression(featuresCol="features", labelCol=LABEL, weightCol="weight",
                             maxIter=100, regParam=0.01, elasticNetParam=0.0),
    "RF": RandomForestClassifier(featuresCol="features", labelCol=LABEL, weightCol="weight",
                                 numTrees=150, maxDepth=6, minInstancesPerNode=20, seed=42),
    "GBT": GBTClassifier(featuresCol="features", labelCol=LABEL, weightCol="weight",
                         maxIter=80, maxDepth=4, stepSize=0.05, subsamplingRate=0.8, seed=42),
}

results = {}
preds = {}
fitted = {}
for name, clf in models.items():
    pipe = Pipeline(stages=prep_stages + [clf])
    model = pipe.fit(train)
    fitted[name] = model
    tr = model.transform(train)
    va = model.transform(valid)
    tr_pd = tr.select(LABEL, vector_to_array("probability")[1].alias("p")).toPandas()
    va_pd = va.select("customer_unique_id", LABEL, vector_to_array("probability")[1].alias("p")).toPandas()
    preds[name] = va_pd
    m_tr = evaluate(tr_pd[LABEL].values, tr_pd["p"].values, name)
    m_va = evaluate(va_pd[LABEL].values, va_pd["p"].values, name)
    results[name] = dict(train=m_tr, valid=m_va)
    print(f"[{name}] train AUC={m_tr['auc_roc']:.4f} PR-AUC={m_tr['pr_auc']:.4f} | "
          f"valid AUC={m_va['auc_roc']:.4f} PR-AUC={m_va['pr_auc']:.4f} KS={m_va['ks']:.4f} "
          f"Recall@10%={m_va['recall@top10']:.4f} Lift@10%={m_va['lift@top10']:.2f}")

# ---------------- 选模型（按验证集 PR-AUC，正样本不平衡下比 AUC 更能区分）
best_name = max(results, key=lambda k: results[k]["valid"]["pr_auc"])
print("BEST MODEL:", best_name)
best_model = fitted[best_name]

# ---------------- 特征重要度
clf_stage = best_model.stages[-1]
try:
    enc_model = best_model.stages[len(CATS)]
    sizes = list(enc_model.categorySizes)
    labels_per_cat = []
    for c in CATS:
        idx_model = best_model.stages[CATS.index(c)]
        labels_per_cat.append(list(idx_model.labels))
    names = list(NUMERIC)
    for c, sz, labs in zip(CATS, sizes, labels_per_cat):
        for i in range(sz):
            names.append(f"{c}={labs[i] if i < len(labs) else i}")
except Exception as e:  # 兜底
    print("feature name expansion fallback:", e)
    names = None

imp = None
if hasattr(clf_stage, "featureImportances"):
    imp = clf_stage.featureImportances.toArray()
elif hasattr(clf_stage, "coefficients"):
    imp = np.abs(clf_stage.coefficients.toArray())
if imp is not None and names is not None and len(names) == len(imp):
    order = np.argsort(-imp)
    with open(f"{OUT}/feature_importance.csv", "w", encoding="utf-8") as f:
        f.write("feature,importance\n")
        for i in order:
            f.write(f'"{names[i]}",{imp[i]:.6f}\n')
    top = [(names[i], round(float(imp[i]), 4)) for i in order[:15]]
    print("TOP FEATURES:", top)
else:
    print("WARN: importance/name length mismatch:", None if imp is None else len(imp), None if names is None else len(names))

# LR 系数（带符号，标准化后可直接比较方向）
lr_stage = fitted["LR"].stages[-1]
if names is not None and len(names) == len(lr_stage.coefficients):
    with open(f"{OUT}/lr_coefficients.csv", "w", encoding="utf-8") as f:
        f.write("feature,coefficient\n")
        for n_, c_ in sorted(zip(names, lr_stage.coefficients.toArray()), key=lambda x: -abs(x[1])):
            f.write(f'"{n_}",{c_:.6f}\n')

# ---------------- 阈值与业务代价
y_va = preds[best_name][LABEL].values
p_va = preds[best_name]["p"].values
grid = np.unique(np.round(np.quantile(p_va, np.linspace(0.5, 0.999, 300)), 6))
rows = []
for t in grid:
    pred = p_va >= t
    tp = int((pred & (y_va == 1)).sum()); fp = int((pred & (y_va == 0)).sum())
    fn = int(((~pred) & (y_va == 1)).sum()); tn = int(((~pred) & (y_va == 0)).sum())
    prec = tp / max(tp + fp, 1); rec = tp / max(tp + fn, 1)
    f1 = 2 * prec * rec / max(prec + rec, 1e-9)
    cost = fn * C_FN + fp * C_FP
    rows.append(dict(threshold=float(t), tp=tp, fp=fp, fn=fn, tn=tn, precision=prec, recall=rec, f1=f1,
                     flagged_rate=(tp + fp) / len(y_va), expected_cost=cost))
import pandas as pd
th_df = pd.DataFrame(rows).sort_values("threshold")
th_df.to_csv(f"{OUT}/threshold_analysis.csv", index=False)
best_row = th_df.loc[th_df["expected_cost"].idxmin()]
# 经验法则阈值：使期望代价最小的阈值；另给一个"Top 10% 覆盖率"的运营阈值
th_top10 = float(np.quantile(p_va, 0.90))
print(f"cost-optimal threshold={best_row['threshold']:.4f} (flag rate {best_row['flagged_rate']:.2%}, "
      f"recall {best_row['recall']:.2%}, precision {best_row['precision']:.2%}, cost {best_row['expected_cost']:.0f})")
print(f"top-10% threshold={th_top10:.4f}")

# ---------------- 输出：T2 全量打分 + 分层（pandas 汇总后写回 Parquet）
vd = valid.select("customer_unique_id", "is_high_value", "monetary_all", "recency_days", "freq_all",
                  "avg_order_value", "avg_review", "customer_state", "top_category").toPandas()
vp = preds[best_name].rename(columns={"p": "churn_prob"})
scores = vp.merge(vd, on="customer_unique_id", how="left")
scores["cutpoint"] = T_VALID
scores["churn"] = 1 - scores["repeat_120"]
probs = scores["churn_prob"].values
q80, q95 = float(np.quantile(probs, 0.80)), float(np.quantile(probs, 0.95))
scores["risk_tier"] = np.where(probs >= q95, "高", np.where(probs >= q80, "中", "低"))
edges = np.unique(np.quantile(probs, np.linspace(0, 1, 11)))
scores["risk_decile"] = np.clip(np.searchsorted(edges, probs, side="right"), 1, 10).astype(int)
scores["pred_flag"] = (probs >= float(best_row["threshold"])).astype(int)
scores = scores[["customer_unique_id", "cutpoint", "churn_prob", "pred_flag", "risk_tier", "risk_decile",
                 "repeat_120", "churn", "is_high_value", "monetary_all", "recency_days", "freq_all",
                 "avg_order_value", "avg_review", "customer_state", "top_category"]].sort_values("churn_prob", ascending=False)
scored = spark.createDataFrame(scores)
scored.write.mode("overwrite").parquet(f"{OUT}/churn_scores")
vp.to_csv(f"{OUT}/valid_predictions.csv", index=False)

metrics = dict(
    train_cutpoint=T_TRAIN, valid_cutpoint=T_VALID, label=LABEL, window_days=120,
    n_train=n_train, pos_train=p_train, n_valid=n_valid, pos_valid=p_valid,
    cost_fn=C_FN, cost_fp=C_FP, best_model=best_name,
    best_threshold_cost_optimal=float(best_row["threshold"]),
    threshold_top10=th_top10,
    q80=float(q80), q95=float(q95),
    results=results,
)
with open(f"{OUT}/model_metrics.json", "w", encoding="utf-8") as f:
    json.dump(metrics, f, indent=2, ensure_ascii=False)

# 分层汇总
print(scores.groupby("risk_tier").agg(users=("churn_prob", "size"), avg_p=("churn_prob", "mean"),
                                       actual_repeat=("repeat_120", "sum")).to_string())
print("TRAIN_DONE")
spark.stop()

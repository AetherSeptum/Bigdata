# -*- coding: utf-8 -*-
"""
04_strategy.py —— 策略层：四象限 + RFM 分层 + 挽回名单 + ROI 测算（纯 pandas，读取 03_train.py 的输出）

输入：output/churn_scores/（T2=2018-03-31 全量用户流失概率与分层）、output/model_metrics.json
输出：output/strategy/
  - quadrant_summary.csv      价值 × 流失概率 四象限汇总
  - rfm_summary.csv           RFM 8 类人群汇总
  - campaign_list.csv         挽回价值排序名单（Top N，含动作建议）
  - roi_scenarios.csv         ROI 情景测算（覆盖人数 × 券面额 × 响应率）
  - strategy_report.md        策略说明与结论

运行：python spark_offline/04_strategy.py
"""
import os, json
import numpy as np
import pandas as pd

ROOT = os.environ.get("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
OUT = f"{ROOT}/output/strategy"
os.makedirs(OUT, exist_ok=True)

scores = pd.read_parquet(f"{ROOT}/output/churn_scores")
metrics = json.load(open(f"{ROOT}/output/model_metrics.json", encoding="utf-8"))
df = scores.copy()
N = len(df)
print(f"scored users: {N}, positives(repeat_120)={int(df.repeat_120.sum())}, avg churn_prob={df.churn_prob.mean():.3f}")

# ---------------- 1) 价值 × 流失概率 四象限
# 价值口径：历史总支付金额 monetary_all >= 样本 P75（与 high_value_churn 的 is_high_value 一致）
# 流失风险高：churn_prob >= 样本 P80（与 risk_tier ∈ {中, 高} 一致）
p80 = float(df.churn_prob.quantile(0.80))
df["value_tier"] = np.where(df.monetary_all >= df.monetary_all.quantile(0.75), "高价值", "低价值")
df["risk_high"] = np.where(df.churn_prob >= p80, "高流失风险", "低流失风险")
quad_action = {
    ("高价值", "高流失风险"): ("重点挽回", "人工/专属顾问 1v1 触达 + 高面额专属券，优先级最高"),
    ("高价值", "低流失风险"): ("维护防流失", "VIP 权益/会员积分，新品优先，不做打折"),
    ("低价值", "高流失风险"): ("低成本自动化触达", "自动化邮件/短信 + 小额满减券，控成本"),
    ("低价值", "低流失风险"): ("自然运营", "不主动发券，只做内容/推荐位运营"),
}
df["quadrant"] = [quad_action[(v, r)][0] for v, r in zip(df.value_tier, df.risk_high)]
df["quadrant_action"] = [quad_action[(v, r)][1] for v, r in zip(df.value_tier, df.risk_high)]
quad = (df.groupby(["value_tier", "risk_high", "quadrant", "quadrant_action"])
        .agg(users=("churn_prob", "size"), avg_churn_prob=("churn_prob", "mean"),
             avg_monetary=("monetary_all", "mean"), sum_monetary=("monetary_all", "sum"),
             actual_repeat_users=("repeat_120", "sum"))
        .reset_index().sort_values(["value_tier", "risk_high"], ascending=[False, False]))
quad["user_share"] = quad.users / N
quad.to_csv(f"{OUT}/quadrant_summary.csv", index=False, encoding="utf-8-sig")

# ---------------- 2) RFM 8 类人群
# R：最近一次购买距截点 T ≤ 90 天为高（1）；F：历史 delivered 订单数 ≥ 2 为高；M：monetary_all ≥ P75 为高
df["R"] = (df.recency_days <= 90).astype(int)
df["F"] = (df.freq_all >= 2).astype(int)
df["M"] = (df.monetary_all >= df.monetary_all.quantile(0.75)).astype(int)
rfm_name = {
    (1, 1, 1): "重要价值客户", (1, 0, 1): "重要发展客户", (0, 1, 1): "重要保持客户", (0, 0, 1): "重要挽留客户",
    (1, 1, 0): "一般价值客户", (1, 0, 0): "一般发展客户", (0, 1, 0): "一般保持客户", (0, 0, 0): "一般挽留客户",
}
df["rfm_segment"] = [rfm_name[(r, f, m)] for r, f, m in zip(df.R, df.F, df.M)]
rfm_act = {
    "重要价值客户": "最高优先级维护：专属权益，避免过度促销",
    "重要发展客户": "提升频次：复购券 + 品类交叉推荐",
    "重要保持客户": "唤醒：高面额召回券 + 专属客服",
    "重要挽留客户": "最后挽回：限时大额券，人工回访",
    "一般价值客户": "提客单：满减/凑单推荐",
    "一般发展客户": "提频次：低成本自动化券",
    "一般保持客户": "低成本触达，观察",
    "一般挽留客户": "自然流失，不投入",
}
df["rfm_action"] = df.rfm_segment.map(rfm_act)
rfm = (df.groupby(["rfm_segment"], sort=False)
       .agg(users=("churn_prob", "size"), avg_churn_prob=("churn_prob", "mean"),
            avg_recency_days=("recency_days", "mean"), avg_freq=("freq_all", "mean"),
            avg_monetary=("monetary_all", "mean"), action=("rfm_action", "first"))
       .reset_index().sort_values("avg_monetary", ascending=False))
rfm["user_share"] = rfm.users / N
rfm.to_csv(f"{OUT}/rfm_summary.csv", index=False, encoding="utf-8-sig")

# ---------------- 3) 挽回价值排序名单（p × CLV × 响应率 − 券成本）
RESPONSE = 0.10       # 响应率假设（需 A/B 实验校准）
COUPON = 15.0         # 券/触达成本（BRL）
CLV_MULT = 2.0        # 预计挽回后未来 120 天内的订单数期望（用历史客单均值 × 2 近似 CLV）
df["clv_proxy"] = df.avg_order_value * CLV_MULT
df["expected_gmv"] = df.churn_prob * df.clv_proxy * RESPONSE
df["coupon_cost"] = COUPON
df["expected_net"] = df.expected_gmv - df.coupon_cost
df["expected_net_per_cost"] = df.expected_net / COUPON
df["strategy"] = df.quadrant_action
# 只对"高流失风险"人群发券；其余只观察
cand = df[df.risk_high == "高流失风险"].copy()
cand = cand.sort_values("expected_net", ascending=False).reset_index(drop=True)
cand.insert(0, "rank", cand.index + 1)
campaign = cand[["rank", "customer_unique_id", "churn_prob", "risk_tier", "risk_decile", "is_high_value",
                 "monetary_all", "avg_order_value", "clv_proxy", "recency_days", "freq_all",
                 "customer_state", "top_category", "avg_review", "quadrant", "rfm_segment",
                 "strategy", "expected_gmv", "coupon_cost", "expected_net"]]
campaign.round(3).to_csv(f"{OUT}/campaign_list.csv", index=False, encoding="utf-8-sig")
print("campaign candidates (高流失风险):", len(campaign), "| expected_net>0:", int((campaign.expected_net > 0).sum()))

# ---------------- 4) ROI 情景测算
rows = []
ranked = df.sort_values("expected_net", ascending=False).reset_index(drop=True)
for k in [500, 1000, 2000, 5000, len(df)]:
    sub = ranked.head(k)
    for resp in [0.05, 0.10, 0.15]:
        for coupon in [10.0, 15.0, 25.0]:
            cost = k * coupon
            gmv = float((sub.churn_prob * sub.clv_proxy * resp).sum())
            net = gmv - cost
            rows.append(dict(coverage=k, coverage_share=k / len(df), response_rate=resp, coupon=coupon,
                             cost=cost, expected_recovered_gmv=gmv, net=net, roi=net / cost,
                             roas=gmv / cost))
roi = pd.DataFrame(rows)
roi.to_csv(f"{OUT}/roi_scenarios.csv", index=False, encoding="utf-8-sig")

# 推荐方案
REC_K, REC_RESP, REC_COUPON = 2000, 0.10, 15.0
rec = roi[(roi.coverage == REC_K) & (roi.response_rate == REC_RESP) & (roi.coupon == REC_COUPON)].iloc[0]
base = roi[(roi.coverage == len(df)) & (roi.response_rate == REC_RESP) & (roi.coupon == REC_COUPON)].iloc[0]
brk = roi[(roi.coverage == REC_K) & (roi.response_rate == REC_RESP)].sort_values("coupon")
best_coupon = brk.loc[brk.net.idxmax()]

# ---------------- 5) 报告

def md_table(d):
    cols = list(d.columns)
    out = ["| " + " | ".join(str(c) for c in cols) + " |", "|" + "---|" * len(cols)]
    for _, r in d.iterrows():
        vals = []
        for c in cols:
            v = r[c]
            if isinstance(v, float):
                vals.append(f"{v:.3f}" if abs(v) < 10 else f"{v:,.1f}")
            else:
                vals.append(str(v))
        out.append("| " + " | ".join(vals) + " |")
    return "\n".join(out)

L = []
L.append("# 策略层与 ROI 测算（自动生成）\n")
L.append(f"打分对象：截点 T2 = {metrics['valid_cutpoint']} 的 {N:,} 位近 180 天有购买的用户；"
         f"模型 {metrics['best_model']}（验证集 PR-AUC={metrics['results'][metrics['best_model']]['valid']['pr_auc']:.4f}，基线 {metrics['pos_valid']/metrics['n_valid']:.4f}）。\n")
L.append("## 1. 价值 × 流失概率 四象限\n")
L.append(md_table(quad[["value_tier", "risk_high", "quadrant", "users", "user_share", "avg_churn_prob", "avg_monetary", "quadrant_action"]]))
L.append("\n## 2. RFM 8 类人群\n")
L.append(md_table(rfm[["rfm_segment", "users", "user_share", "avg_churn_prob", "avg_recency_days", "avg_freq", "avg_monetary", "action"]]))
L.append("\n## 3. 挽回名单与 ROI\n")
L.append(f"- 挽回价值公式：`expected_net = p_churn × CLV_proxy × response_rate − coupon`，其中 CLV_proxy = 历史客单价 × {CLV_MULT:g}（预计未来 120 天可挽回订单数），response_rate={RESPONSE:.0%}，券成本 {COUPON:g} BRL。")
L.append(f"- 高流失风险（p ≥ P80 = {p80:.4f}）候选 {len(campaign):,} 人，expected_net > 0 的 {int((campaign.expected_net > 0).sum()):,} 人 → `campaign_list.csv`。")
L.append(f"- **推荐方案**：覆盖 Top {REC_K} 人（按 expected_net 排序）、响应率 {REC_RESP:.0%}、券面额 {REC_COUPON:g} BRL："
         f"成本 {rec.cost:,.0f}，预期挽回 GMV {rec.expected_recovered_gmv:,.0f}，净收益 {rec.net:,.0f}，ROI {rec.roi:.1%}，ROAS {rec.roas:.2f}。")
L.append(f"- **对照：无差别全量发券**（{len(df):,} 人、同响应率/券面额）：成本 {base.cost:,.0f}，预期 GMV {base.expected_recovered_gmv:,.0f}，净收益 {base.net:,.0f}，ROI {base.roi:.1%} → 精准圈人把 ROI 从 {base.roi:.1%} 提升到 {rec.roi:.1%}。")
L.append(f"- 在 Top {REC_K} 人里券面额 {brk.coupon.tolist()} 对应的净收益：{[f'{x:,.0f}' for x in brk.net.tolist()]}，最优券面额 {best_coupon.coupon:g}。\n")
L.append("## 4. 口径与边界\n")
L.append("- **因果边界**：以上只是相关性与机理层面的决策建议，response_rate 是假设值；真实效果必须用 A/B 实验（随机对照）验证，不能宣称数据证明了因果。")
L.append("- **概率口径**：模型用 weightCol 做了类别加权，概率偏高（均值约 0.46，而真实复购率仅 ~1%）；分层只用**排序**（分位数/十分位），阈值决策按排序与代价计算，不把概率当绝对流失率。")
L.append("- **成本参数**：C_FN=300（漏报：一个高价值用户流失的未来价值）、C_FP=15（错报：一张券）来自业务假设，可在 `03_train.py` / 本文件顶部修改后重算。")
L.append("- **名单落地**：`campaign_list.csv` 为 Top 候选，可直接导入营销系统/短信平台（课程演示用途）。\n")
with open(f"{OUT}/strategy_report.md", "w", encoding="utf-8") as f:
    f.write("\n".join(L))
print("\n".join(L[-12:]))
print("STRATEGY_DONE ->", OUT)

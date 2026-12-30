# -*- coding: utf-8 -*-
"""
dashboard/streamlit_app.py —— 应用层看板（Streamlit + Plotly）

五个页签：
  1. 数据总览        —— 数据档案要点、月度订单量、订单状态、评分分布、关键指标
  2. 用户分层与流失概率 —— 流失概率分布、风险分层、价值×风险四象限、RFM 8 类人群
  3. 策略名单        —— 挽回价值排序名单、ROI 情景测算
  4. 实时触发流      —— Flink 实时链产出的营销触发明细（3 组对照实验）
  5. 模型评估        —— LR/RF/GBT 指标对比、ROC/PR 曲线、特征重要度、阈值-代价

启动（WSL）：
  cd /mnt/c/.../bigdata_project && streamlit run dashboard/streamlit_app.py --server.port 8501 --server.address 0.0.0.0
  Windows 浏览器打开 http://localhost:8501
"""
import os, json
import numpy as np
import pandas as pd
import streamlit as st
import plotly.graph_objects as go

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "output")

# 配色：dataviz 参考调色板（categorical 固定顺序；sequential 蓝单一色相）；文字用文本色，不用系列色
C = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
BLUE_SEQ = {"高": "#1757ac", "中": "#338ced", "低": "#84b9f3"}
TEXT, TEXT2, GRID, SURF = "#191919", "#666666", "#efefef", "#ffffff"

st.set_page_config(page_title="用户复购/流失预测与精准营销", layout="wide", page_icon="📊")


def style(fig, height=340, legend=True):
    fig.update_layout(
        template="plotly_white", height=height, font=dict(color=TEXT, size=13),
        paper_bgcolor=SURF, plot_bgcolor=SURF, margin=dict(l=10, r=10, t=40, b=10),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1, title=None) if legend else None,
        hoverlabel=dict(bgcolor="#ffffff", font_color=TEXT),
    )
    fig.update_xaxes(gridcolor=GRID, linecolor=GRID, zerolinecolor=GRID, title_font_color=TEXT2)
    fig.update_yaxes(gridcolor=GRID, linecolor=GRID, zerolinecolor=GRID, title_font_color=TEXT2)
    return fig


@st.cache_data
def load_all():
    d = {}
    d["orders"] = pd.read_parquet(os.path.join(OUT, "cleaned_orders"))
    d["scores"] = pd.read_parquet(os.path.join(OUT, "churn_scores"))
    d["metrics"] = json.load(open(os.path.join(OUT, "model_metrics.json"), encoding="utf-8"))
    p = os.path.join(OUT, "valid_predictions.csv")
    d["valid"] = pd.read_csv(p) if os.path.exists(p) else None
    p = os.path.join(OUT, "feature_importance.csv")
    d["fi"] = pd.read_csv(p) if os.path.exists(p) else None
    p = os.path.join(OUT, "threshold_analysis.csv")
    d["th"] = pd.read_csv(p) if os.path.exists(p) else None
    sdir = os.path.join(OUT, "strategy")
    d["quad"] = pd.read_csv(os.path.join(sdir, "quadrant_summary.csv")) if os.path.exists(os.path.join(sdir, "quadrant_summary.csv")) else None
    d["rfm"] = pd.read_csv(os.path.join(sdir, "rfm_summary.csv")) if os.path.exists(os.path.join(sdir, "rfm_summary.csv")) else None
    d["campaign"] = pd.read_csv(os.path.join(sdir, "campaign_list.csv")) if os.path.exists(os.path.join(sdir, "campaign_list.csv")) else None
    d["roi"] = pd.read_csv(os.path.join(sdir, "roi_scenarios.csv")) if os.path.exists(os.path.join(sdir, "roi_scenarios.csv")) else None
    p = os.path.join(OUT, "triggers_demo.csv")
    d["trig"] = pd.read_csv(p) if os.path.exists(p) else None
    return d


D = load_all()
st.title("用户复购/流失预测与精准营销")
st.caption("Spark 离线（清洗→特征→MLlib 建模→策略）+ Flink 实时（MQTT→Kafka→事件时间触发）双链路看板 · 数据：Olist Brazilian E-Commerce（CC BY-NC-SA 4.0）")

t1, t2, t3, t4, t5 = st.tabs(["① 数据总览", "② 用户分层与流失概率", "③ 策略名单", "④ 实时触发流", "⑤ 模型评估"])

# ============================================================ ① 数据总览
with t1:
    o = D["orders"]
    dl = o[o.is_delivered == 1]
    m = D["metrics"]
    c = st.columns(5)
    c[0].metric("订单总数", f"{len(o):,}", help="99,441 笔订单 / 96,096 个 customer_unique_id")
    c[1].metric("独立用户", f"{o.customer_unique_id.nunique():,}")
    c[2].metric("delivered 占比", f"{(o.order_status=='delivered').mean():.2%}")
    c[3].metric("GMV（delivered，BRL）", f"{dl.revenue.sum():,.0f}")
    c[4].metric("客单价中位数（BRL）", f"{dl.revenue.median():,.2f}")

    col1, col2 = st.columns([3, 2])
    with col1:
        o2 = o.assign(ym=pd.to_datetime(o.purchase_ts).dt.strftime("%Y-%m"))
        dd = o.assign(ym=o2.ym, is_dl=(o.is_delivered == 1))
        mon = dd.groupby("ym").agg(all_orders=("order_id", "size"), delivered=("is_dl", "sum")).reset_index()
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=mon.ym, y=mon.all_orders, name="全部订单", mode="lines", line=dict(color=C[0], width=2)))
        fig.add_trace(go.Scatter(x=mon.ym, y=mon.delivered, name="delivered", mode="lines", line=dict(color=C[1], width=2, dash="dot")))
        fig.update_layout(title="月度订单量（2016-09 ~ 2018-10）")
        st.plotly_chart(style(fig), use_container_width=True)
    with col2:
        st_ = o.groupby("order_status").size().sort_values(ascending=True).reset_index(name="n")
        fig = go.Figure(go.Bar(x=st_.n, y=st_.order_status, orientation="h", marker_color=C[0],
                               text=st_.n, textposition="outside", textfont=dict(color=TEXT2)))
        fig.update_layout(title="订单状态分布（delivered 97.0%）")
        st.plotly_chart(style(fig, legend=False), use_container_width=True)
    col3, col4 = st.columns([2, 3])
    with col3:
        rv = dl.review_score.dropna().astype(int)
        vc = rv.value_counts().sort_index().reset_index()
        vc.columns = ["score", "n"]
        fig = go.Figure(go.Bar(x=vc.score.astype(str), y=vc.n, marker_color=C[0],
                               text=vc.n, textposition="outside", textfont=dict(color=TEXT2)))
        fig.update_layout(title="评价分分布（1–5 分；已剔除 0/90 异常值）", xaxis_title="review_score", yaxis_title="订单数")
        st.plotly_chart(style(fig, legend=False), use_container_width=True)
    with col4:
        st.markdown("**数据档案要点**（完整版见 `data/data_profile.md`）")
        st.markdown(
            "- 来源：Kaggle `olistbr/brazilian-ecommerce`，CC BY-NC-SA 4.0（非商用、需署名）\n"
            "- 用户主键是 `customer_unique_id`，不是每单一个的 `customer_id`\n"
            "- 无点击流 → 实时链回放订单生命周期事件：created → approved → shipped → delivered → reviewed\n"
            "- 已知缺陷：时间戳为字符串、approved 缺失 160 / delivered 缺失 2,965、review_score 有 0 分与 90 分异常、"
            "geolocation 重复 26.2%、payments 一单多笔、canceled/unavailable 非收入单\n"
            "- 标签口径：截点 T1=2018-02-28（训练）/ T2=2018-03-31（验证与打分），窗口 W=120 天，"
            "正样本率约 1%（固定窗口复购）→ 用 PR-AUC / Lift@TopK，不用准确率\n"
            "- 阶段时长（delivered）：支付确认中位数 0.34h（P90 34.6h）；签收中位数 10.2 天；超时签收率 8.1% → Flink 阈值依据"
        )

# ============================================================ ② 用户分层
with t2:
    s = D["scores"]
    m = D["metrics"]
    c = st.columns(4)
    c[0].metric("打分用户（T2 截点）", f"{len(s):,}")
    c[1].metric("高流失风险（Top 20%）", f"{(s.risk_tier!='低').sum():,}")
    c[2].metric("高价值用户（P75）", f"{int(s.is_high_value.sum()):,}")
    c[3].metric("验证集实际复购率", f"{m['pos_valid']/m['n_valid']:.2%}")
    col1, col2 = st.columns(2)
    with col1:
        fig = go.Figure(go.Histogram(x=s.churn_prob, nbinsx=50, marker_color=C[0], opacity=0.9))
        fig.update_layout(title="流失概率分布（RF 加权模型，仅用于排序分层）", xaxis_title="churn_prob", yaxis_title="用户数")
        st.plotly_chart(style(fig, legend=False), use_container_width=True)
    with col2:
        g = s.groupby("risk_tier").agg(users=("churn_prob", "size"), avg_p=("churn_prob", "mean"),
                                       actual_repeat=("repeat_120", "mean")).reindex(["高", "中", "低"]).reset_index()
        fig = go.Figure(go.Bar(x=g.risk_tier, y=g.users, marker_color=[BLUE_SEQ[x] for x in g.risk_tier],
                               text=[f"{u:,} 人<br>实际复购率 {a:.2%}" for u, a in zip(g.users, g.actual_repeat)],
                               textposition="outside", textfont=dict(color=TEXT2)))
        fig.update_layout(title="风险分层（按概率分位：高 Top 5% / 中 5–20% / 低 80%）", xaxis_title="风险层", yaxis_title="用户数")
        st.plotly_chart(style(fig, legend=False), use_container_width=True)
    col3, col4 = st.columns(2)
    with col3:
        smp = s.sample(min(6000, len(s)), random_state=42)
        fig = go.Figure()
        for tier in ["低", "中", "高"]:
            q = smp[smp.risk_tier == tier]
            fig.add_trace(go.Scatter(x=q.recency_days, y=q.monetary_all, mode="markers", name=f"风险{tier}",
                                     marker=dict(color=BLUE_SEQ[tier], size=7, opacity=0.75, line=dict(width=0.5, color=SURF))))
        fig.update_layout(title="距上次购买天数 × 历史金额（随机抽样 6,000 人）", xaxis_title="recency_days", yaxis_title="monetary_all（BRL）")
        fig.update_yaxes(type="log")
        st.plotly_chart(style(fig), use_container_width=True)
    with col4:
        qd = D["quad"]
        if qd is not None:
            qd2 = qd.copy()
            qd2["label"] = qd2.value_tier + "·" + qd2.risk_high
            fig = go.Figure(go.Bar(x=qd2.users, y=qd2.label, orientation="h", marker_color=C[0],
                                   text=[f"{u:,}（{sh:.0%}）" for u, sh in zip(qd2.users, qd2.user_share)],
                                   textposition="outside", textfont=dict(color=TEXT2)))
            fig.update_layout(title="价值 × 流失风险 四象限（人数）", xaxis_title="用户数")
            st.plotly_chart(style(fig, legend=False), use_container_width=True)
    rfm = D["rfm"]
    if rfm is not None:
        col5, col6 = st.columns([3, 2])
        with col5:
            r2 = rfm.sort_values("users")
            fig = go.Figure(go.Bar(x=r2.users, y=r2.rfm_segment, orientation="h", marker_color=C[1],
                                   text=[f"{u:,}" for u in r2.users], textposition="outside", textfont=dict(color=TEXT2)))
            fig.update_layout(title="RFM 8 类人群（R≤90 天 / F≥2 单 / M≥P75）", xaxis_title="用户数")
            st.plotly_chart(style(fig, legend=False), use_container_width=True)
        with col6:
            st.dataframe(rfm[["rfm_segment", "users", "avg_churn_prob", "avg_monetary", "action"]], hide_index=True, use_container_width=True)
    qd = D["quad"]
    if qd is not None:
        st.dataframe(qd[["quadrant", "users", "avg_churn_prob", "avg_monetary", "quadrant_action"]], hide_index=True, use_container_width=True)

# ============================================================ ③ 策略名单
with t3:
    camp, roi = D["campaign"], D["roi"]
    if camp is not None:
        st.markdown("**挽回价值排序**：`expected_net = p_churn × 客单价 × 2 × 响应率 − 券成本`（高流失风险候选按 expected_net 降序）")
        n_show = st.slider("显示名单人数", 20, 2000, 200, step=20)
        show = camp.head(n_show)[["rank", "customer_unique_id", "churn_prob", "risk_tier", "monetary_all", "avg_order_value",
                                  "recency_days", "freq_all", "customer_state", "top_category", "quadrant", "rfm_segment",
                                  "strategy", "expected_gmv", "coupon_cost", "expected_net"]]
        st.dataframe(show, hide_index=True, use_container_width=True, height=320)
        st.download_button("下载完整名单 CSV", camp.to_csv(index=False).encode("utf-8-sig"), file_name="campaign_list.csv")
    if roi is not None:
        col1, col2 = st.columns(2)
        with col1:
            resp = st.selectbox("响应率假设", sorted(roi.response_rate.unique()), index=1, format_func=lambda x: f"{x:.0%}")
            coupon = st.selectbox("券面额（BRL）", sorted(roi.coupon.unique()), index=1)
            r2 = roi[(roi.response_rate == resp) & (roi.coupon == coupon)].sort_values("coverage")
            fig = go.Figure(go.Bar(x=[f"{int(k):,}" for k in r2.coverage], y=r2.roi * 100, marker_color=C[0],
                                   text=[f"{v:.0f}%" for v in r2.roi * 100], textposition="outside", textfont=dict(color=TEXT2)))
            fig.update_layout(title=f"ROI（%）按覆盖人数 · 响应率 {resp:.0%} · 券 {coupon:g} BRL", xaxis_title="覆盖人数（按 expected_net 排序）", yaxis_title="ROI %")
            st.plotly_chart(style(fig, legend=False), use_container_width=True)
        with col2:
            r2 = roi[(roi.response_rate == resp) & (roi.coupon == coupon)].sort_values("coverage")
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=r2.coverage, y=r2.expected_recovered_gmv, name="预期挽回 GMV", mode="lines+markers", line=dict(color=C[0], width=2)))
            fig.add_trace(go.Scatter(x=r2.coverage, y=r2.cost, name="营销成本", mode="lines+markers", line=dict(color=C[1], width=2, dash="dot")))
            fig.update_layout(title="预期挽回 GMV vs 成本（BRL）", xaxis_title="覆盖人数", yaxis_title="BRL")
            st.plotly_chart(style(fig), use_container_width=True)
        with st.expander("ROI 情景测算明细（roi_scenarios.csv）"):
            st.dataframe(roi, hide_index=True, use_container_width=True)

# ============================================================ ④ 实时触发流
with t4:
    tr = D["trig"]
    if tr is None or len(tr) == 0:
        st.warning("未找到 output/triggers_demo.csv，请先运行 replay/run_experiment.py 与 replay/analyze_experiments.py")
    else:
        exps = st.multiselect("对照实验", sorted(tr.experiment.unique()), default=sorted(tr.experiment.unique()))
        tx = tr[tr.experiment.isin(exps)]
        c = st.columns(4)
        c[0].metric("营销触发总数", f"{len(tx):,}")
        c[1].metric("规则数", f"{tx.rule.nunique()}")
        c[2].metric("高优先级触发", f"{(tx.priority=='高').sum():,}")
        c[3].metric("事件时间延迟 P50", f"{tx.delay_sec.median():,.0f} s")
        col1, col2 = st.columns(2)
        with col1:
            g = tx.groupby(["rule_cn", "experiment"]).size().reset_index(name="n")
            fig = go.Figure()
            for i, e in enumerate(exps):
                ge = g[g.experiment == e]
                fig.add_trace(go.Bar(x=ge.n, y=ge.rule_cn, orientation="h", name=e, marker_color=C[i % len(C)]))
            fig.update_layout(title="各规则触发数（按实验）", barmode="group", xaxis_title="触发数")
            st.plotly_chart(style(fig), use_container_width=True)
        with col2:
            g2 = tx.groupby(["rule_cn"]).agg(n=("delay_sec", "size"), p50=("delay_sec", "median")).reset_index()
            fig = go.Figure(go.Bar(x=g2.rule_cn, y=g2.p50, marker_color=C[0], text=[f"{v:,.0f}s" for v in g2.p50],
                                   textposition="outside", textfont=dict(color=TEXT2)))
            fig.update_layout(title="各规则触发延迟 P50（事件时间，秒）", yaxis_title="delay_sec")
            st.plotly_chart(style(fig, legend=False), use_container_width=True)
        st.markdown("**触发明细**（`olist-marketing-trigger` topic 落盘）")
        cols = ["experiment", "trigger_time", "rule_cn", "priority", "customer_unique_id", "order_id", "delay_sec", "is_high_value", "detail", "suggestion"]
        st.dataframe(tx[cols].sort_values(["experiment", "trigger_time"]), hide_index=True, use_container_width=True, height=280)
        st.info("说明：实时链回放 2018-01-01 ~ 2018-01-03 的 3 天切片（1,892 条事件，约 9 万倍加速）。"
                "`baseline`=支付超时阈值 30min、滑窗 30min；`compare_5min`=阈值 5min、滑窗 5min；`dirty_inject`=注入重复/时钟漂移/缺 ID/缺字段/乱序。"
                "对照结论见 `output/experiments/comparison.md`。")

# ============================================================ ⑤ 模型评估
with t5:
    m = D["metrics"]
    st.markdown(f"**数据**：训练截点 T1={m['train_cutpoint']}（{m['n_train']:,} 人，正样本 {m['pos_train']}）；"
                f"时间外验证 T2={m['valid_cutpoint']}（{m['n_valid']:,} 人，正样本 {m['pos_valid']}，正样本率 {m['pos_valid']/m['n_valid']:.2%}）· "
                f"标签 = 截点后 120 天内是否有新的 delivered 订单 · 最优模型：**{m['best_model']}**")
    rows = []
    for name, r in m["results"].items():
        v, t = r["valid"], r["train"]
        rows.append(dict(model=name, train_AUC=round(t["auc_roc"], 4), valid_AUC=round(v["auc_roc"], 4),
                         valid_PR_AUC=round(v["pr_auc"], 4), KS=round(v["ks"], 4),
                         Recall_Top10=round(v["recall@top10"], 4), Lift_Top10=round(v["lift@top10"], 2),
                         Lift_Top20=round(v["lift@top20"], 2)))
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
    col1, col2 = st.columns(2)
    vp = D["valid"]
    with col1:
        if vp is not None:
            y = vp["repeat_120"].values; p = vp["churn_prob"].values
            order = np.argsort(-p); ys = y[order]
            tpr = np.cumsum(ys) / ys.sum(); fpr = np.cumsum(1 - ys) / (len(ys) - ys.sum())
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=fpr, y=tpr, mode="lines", name=f"{m['best_model']} (AUC={m['results'][m['best_model']]['valid']['auc_roc']:.3f})", line=dict(color=C[0], width=2)))
            fig.add_trace(go.Scatter(x=[0, 1], y=[0, 1], mode="lines", name="随机", line=dict(color=TEXT2, width=1, dash="dot")))
            fig.update_layout(title="验证集 ROC 曲线（时间外）", xaxis_title="FPR", yaxis_title="TPR")
            st.plotly_chart(style(fig), use_container_width=True)
    with col2:
        if vp is not None:
            precision = np.cumsum(ys) / np.arange(1, len(ys) + 1)
            recall = np.cumsum(ys) / ys.sum()
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=recall, y=precision, mode="lines", name=f"{m['best_model']} (PR-AUC={m['results'][m['best_model']]['valid']['pr_auc']:.3f})", line=dict(color=C[0], width=2)))
            fig.add_hline(y=m["pos_valid"] / m["n_valid"], line=dict(color=TEXT2, width=1, dash="dot"), annotation_text="随机基线（正样本率）")
            fig.update_layout(title="验证集 Precision-Recall 曲线", xaxis_title="Recall", yaxis_title="Precision")
            st.plotly_chart(style(fig), use_container_width=True)
    col3, col4 = st.columns(2)
    with col3:
        fi = D["fi"]
        if fi is not None:
            f2 = fi.head(15).iloc[::-1]
            fig = go.Figure(go.Bar(x=f2.importance, y=f2.feature, orientation="h", marker_color=C[0]))
            fig.update_layout(title=f"{m['best_model']} 特征重要度 Top 15")
            st.plotly_chart(style(fig, legend=False, height=420), use_container_width=True)
    with col4:
        th = D["th"]
        if th is not None:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=th.flagged_rate, y=th.recall, mode="lines", name="Recall（召回流失用户）", line=dict(color=C[0], width=2)))
            fig.add_trace(go.Scatter(x=th.flagged_rate, y=th.precision, mode="lines", name="Precision（名单命中率）", line=dict(color=C[1], width=2)))
            fig.add_vline(x=th.loc[th.expected_cost.idxmin(), "flagged_rate"], line=dict(color=TEXT2, dash="dot"),
                          annotation_text=f"代价最优阈值 {m['best_threshold_cost_optimal']:.2f}")
            fig.update_layout(title=f"阈值-覆盖率曲线（错报成本 {m['cost_fp']:g} vs 漏报成本 {m['cost_fn']:g} BRL）", xaxis_title="触达覆盖率", yaxis_title="比例", height=420)
            st.plotly_chart(style(fig), use_container_width=True)
    st.caption("模型用 weightCol 平衡类别，概率绝对值偏高（均值≈0.46），因此分层采用分位数排序而非绝对概率；"
               "业务阈值在 `02/03_*.py` 的 C_FN / C_FP 参数中调整。")

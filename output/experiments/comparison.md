# 实时链对照实验汇总（自动生成）

回放窗口：2018-01-01 ~ 2018-01-03 23:59:59（3 天切片，1,892 条事件 ≈ 654 条/秒，事件时间加速 ≈ 9 万倍）

## 1. 触发量对比（按规则）

| 规则 | baseline(30min) | compare_5min(5min) | dirty_inject | 说明 |
|---|---|---|---|---|
| 支付超时提醒 `payment_timeout` | 133 | 138 | 96 | |
| 差评挽回 `bad_review_recover` | 37 | 37 | 37 | |
| 连单礼遇 `multi_order_gift` | 2 | 1 | 2 | |
| 配送超时关怀 `delivery_overdue` | 0 | 0 | 0 | |
| 超时签收补偿 `late_delivery_care` | 0 | 0 | 0 | |
| 高价值复购提醒 `high_value_repurchase_reminder` | 0 | 0 | 0 | |
| **合计** | 172 | 176 | 135 | |
| 死信队列 olist-dead-letter | 0 | 0 | 2 | id_missing 事件 |

## 2. 对照实验：支付超时阈值/窗口 30min vs 5min

| 配置 | 触发数 | 事件时间延迟 P50 / P90 | 水位线容忍 | 离线真值：无支付确认(阈值) | 真值误报率(最终仍付款) |
|---|---|---|---|---|---|
| baseline | 133 | 1800s / 1800s | 15min | 173 | 42% (72/173) |
| compare_5min | 138 | 300s / 300s | 15min | 503 | 80% (402/503) |

- 结论：阈值越小告警越早（30min→5min 延迟 1800s→300s），但把大量'最终会付款'的订单也催了，误报率显著升高；阈值/窗口是业务参数，由错报（券/触达成本）与漏报（流失）的代价权衡决定，与第 7 章 CNC 实验结论一致。

- 有效判定阈值 ≈ 配置阈值 + 水位线容忍（15min）：可容忍乱序的事件在定时器到期前到达会正常撤销提醒。

## 3. 滑动窗口 30min vs 5min（连单礼遇 R6）

- baseline：触发 2 条，延迟 P50=216s
- compare_5min：触发 1 条，延迟 P50=241s
- 窗口越小越聚焦'真正同时连单'但召回下降；窗口越大召回高、触发更迟（窗口闭合更晚）。

## 4. 脏数据注入实验（dirty_inject）

模拟器注入计数：`dup_qos1=1, clock_drift=1, id_missing=1, field_missing=1, out_of_order=2`（另 dup 复制了 id_missing 报文）

| 注入类型 | 链路中的表现 | 处理结果 |
|---|---|---|
| dup_qos1（QoS1 重发） | 同一报文发两次 | Flink `seen` MapState 按 (order_id,event_type,event_time) 幂等去重；bad_review 仍为 37，无重复触发 |
| id_missing（缺 customer_unique_id） | 2 条报文无用户 ID | 桥接器不丢弃、原样转发（key 退回 order_id）；Flink 过滤进死信 topic，dead_letter=2 |
| clock_drift（时间倒流 3h） | 事件时间早于水位线 | 判为迟到直接丢弃，不产生'立刻到期'的误触发 |
| field_missing（payment_value 空） | 数值缺失 | 规则不依赖该字段，正常处理 |
| out_of_order（乱序 3 条） | 事件晚到 | 有界乱序水位线（15min）消化，不影响结果 |

```
[sim] DONE published=1893 wall=2.9s rate=644 msg/s | event span=3.0 days | effective speedup=88211x
[sim] injected: {'dup_qos1': 1, 'clock_drift': 1, 'id_missing': 1, 'field_missing': 1, 'out_of_order': 2}
```

## 5. 基线运行观测

- **baseline**：模拟器 `[sim] DONE published=1892 wall=2.9s rate=654 msg/s | event span=3.0 days | effective speedup=89534x`；桥接器 `[bridge] DONE recv=1892 sent=1892 bad_json=0 missing_uid=0 elapsed=19.2s rate=99 msg/s`
- **compare_5min**：模拟器 `[sim] DONE published=1892 wall=2.9s rate=654 msg/s | event span=3.0 days | effective speedup=89503x`；桥接器 `[bridge] DONE recv=1892 sent=1892 bad_json=0 missing_uid=0 elapsed=22.0s rate=86 msg/s`
- **dirty_inject**：模拟器 `[sim] DONE published=1893 wall=2.9s rate=644 msg/s | event span=3.0 days | effective speedup=88211x`；桥接器 `[bridge] DONE recv=1893 sent=1893 bad_json=0 missing_uid=2 elapsed=17.1s rate=111 msg/s`

> 注：Kafka topic `olist-events` 8 分区、key=`customer_unique_id`；Flink 作业 `flink_trigger.py` 事件时间 + Watermark(15min 有界乱序) + keyBy + 事件时间定时器 + 滑动窗口；结果写入 `olist-marketing-trigger`。

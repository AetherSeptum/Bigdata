# -*- coding: utf-8 -*-
"""
flink_realtime/flink_trigger.py —— PyFlink 实时营销触发作业（计算层 · 实时链）

  Kafka(olist-events, 8 分区, key=customer_unique_id)
      → 事件时间 + Watermark（有界乱序）
      → 死信分支：缺 customer_unique_id / 未知事件类型 → Kafka olist-dead-letter
      → keyBy(customer_unique_id) → KeyedProcessFunction（事件时间定时器 + 去重 MapState）
            R1 支付超时提醒      created 后 payment-timeout-min 分钟仍无 approved
            R2 配送超时关怀      超过承诺送达日（estimated 当日 24:00）仍未签收
            R3 超时签收补偿      签收时间晚于承诺送达日
            R4 差评挽回          reviewed 且 review_score ≤ 2
            R5 高价值复购提醒    高价值用户签收后 repurchase-days 天内无新下单
      → 滑动事件时间窗口（长度 window-minutes，步长 window-slide-minutes）
            R6 连单礼遇         同一用户窗口内 ≥2 笔不同订单 created
      → Kafka(olist-marketing-trigger)

提交（WSL）：
  flink run -m localhost:8081 -py /mnt/c/.../flink_realtime/flink_trigger.py -- \
      --payment-timeout-min 30 --window-minutes 30 --watermark-sec 120 --group-id trig-001
本地调试：
  python flink_realtime/flink_trigger.py --payment-timeout-min 30 ...（会用本地 mini cluster）
"""
import sys, os, json, time, calendar, argparse, uuid
from datetime import datetime

from pyflink.common import WatermarkStrategy, Duration, Types, SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment, KeyedProcessFunction, ProcessWindowFunction
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaSink, KafkaOffsetsInitializer, KafkaRecordSerializationSchema, DeliveryGuarantee,
)
from pyflink.datastream.state import MapStateDescriptor
from pyflink.datastream.window import SlidingEventTimeWindows

FMT = "%Y-%m-%d %H:%M:%S"
VALID_TYPES = {"created", "approved", "shipped", "delivered", "reviewed"}
KAFKA_JAR = "file:///mnt/e/dev/lib/java/flink/flink-sql-connector-kafka-1.17.2.jar"

RULE_CN = {
    "payment_timeout": "支付超时提醒",
    "delivery_overdue": "配送超时关怀",
    "late_delivery_care": "超时签收补偿",
    "bad_review_recover": "差评挽回",
    "high_value_repurchase_reminder": "高价值复购提醒",
    "multi_order_gift": "连单礼遇",
}
SUGGESTION = {
    "payment_timeout": "发送支付提醒（App/短信）+ 限时免运费券",
    "delivery_overdue": "物流进度关怀 + 运费补偿券，降低差评与取消",
    "late_delivery_care": "致歉 + 运费券，避免差评与流失",
    "bad_review_recover": "7 天内客服回访 + 补偿券，优先挽回高价值用户",
    "high_value_repurchase_reminder": "专属复购券（按历史客单 × 折扣），高价值沉默召回",
    "multi_order_gift": "连单礼遇 / 凑单推荐，提升客单",
}
DAY_MS = 86400_000


def parse_ts_ms(s):
    return calendar.timegm(time.strptime(s, FMT)) * 1000


def fmt_ms(ms):
    return datetime.utcfromtimestamp(ms / 1000.0).strftime(FMT)


class EventTimeAssigner(TimestampAssigner):
    """从 JSON 的 event_time 字段提取事件时间（毫秒）"""
    def extract_timestamp(self, value, record_timestamp):
        try:
            return parse_ts_ms(json.loads(value)["event_time"])
        except Exception:
            return 0


def tag_event(raw):
    """标记脏数据进入死信分支（不静默丢弃：生产上死信队列可观测、可重放）"""
    try:
        j = json.loads(raw)
    except Exception:
        return json.dumps({"_dlq": "bad_json", "raw": raw[:500]}, ensure_ascii=False)
    if not str(j.get("customer_unique_id") or "").strip():
        j["_dlq"] = "id_missing"
    elif j.get("event_type") not in VALID_TYPES:
        j["_dlq"] = "unknown_event_type"
    elif not j.get("event_time"):
        j["_dlq"] = "event_time_missing"
    return json.dumps(j, ensure_ascii=False)


def make_trigger(rule, uid, oid, event_time_ms, trigger_time_ms, priority, high, detail):
    return json.dumps({
        "trigger_id": f"{rule}|{oid}|{event_time_ms}",
        "rule": rule,
        "rule_cn": RULE_CN.get(rule, rule),
        "customer_unique_id": uid,
        "order_id": oid,
        "event_time": fmt_ms(event_time_ms),
        "trigger_time": fmt_ms(trigger_time_ms),
        "delay_sec": round((trigger_time_ms - event_time_ms) / 1000.0, 1),
        "priority": priority,
        "is_high_value": int(high),
        "detail": detail,
        "suggestion": SUGGESTION.get(rule, ""),
    }, ensure_ascii=False)


class TriggerFn(KeyedProcessFunction):
    """按用户 keyBy 的营销规则引擎（事件时间定时器 + keyed state）"""

    def __init__(self, payment_timeout_ms, repurchase_ms, payment_timeout_min, repurchase_days):
        self.payment_timeout_ms = payment_timeout_ms
        self.repurchase_ms = repurchase_ms
        self.payment_timeout_min = payment_timeout_min
        self.repurchase_days = repurchase_days

    def open(self, runtime_context):
        S, L = Types.STRING(), Types.LONG()
        self.pay_deadline = runtime_context.get_map_state(MapStateDescriptor("pay_deadline", S, L))
        self.deliver_deadline = runtime_context.get_map_state(MapStateDescriptor("deliver_deadline", S, L))
        self.delivery_alerted = runtime_context.get_map_state(MapStateDescriptor("delivery_alerted", S, L))
        self.repurchase_deadline = runtime_context.get_map_state(MapStateDescriptor("repurchase_deadline", S, L))
        self.order_info = runtime_context.get_map_state(MapStateDescriptor("order_info", S, S))
        self.seen = runtime_context.get_map_state(MapStateDescriptor("seen", S, L))
        self._cnt = {"total": 0, "dup": 0, "late": 0, "emit": 0, "timers": 0, "wm_min": None, "wm_max": None, "ts_min": None, "ts_max": None}

    def close(self):
        if os.environ.get("OLIST_DEBUG_STATS"):
            with open(f"/tmp/trigger_stats_{os.getpid()}.json", "w") as f:
                json.dump(self._cnt, f)

    def process_element(self, value, ctx):
        j = json.loads(value)
        uid = j["customer_unique_id"]
        oid = j["order_id"]
        et = j["event_type"]
        ts = parse_ts_ms(j["event_time"])
        wm = ctx.timer_service().current_watermark()
        c = self._cnt
        c["total"] += 1
        c["wm_min"] = wm if c["wm_min"] is None else min(c["wm_min"], wm)
        c["wm_max"] = wm if c["wm_max"] is None else max(c["wm_max"], wm)
        c["ts_min"] = ts if c["ts_min"] is None else min(c["ts_min"], ts)
        c["ts_max"] = ts if c["ts_max"] is None else max(c["ts_max"], ts)
        if os.environ.get("OLIST_DEBUG_WM"):
            n_dbg = getattr(self, "_dbg", 0) + 1
            self._dbg = n_dbg
            if n_dbg <= 5 or n_dbg % 2000 == 0:
                sys.stderr.write(f"[wmdbg] n={n_dbg} ts={ts} wm={wm} type={et}\n")
        # QoS1 重发 / 重复报文：按 (order_id, event_type, event_time) 幂等去重
        seen_key = f"{oid}|{et}|{j['event_time']}"
        if self.seen.contains(seen_key):
            c["dup"] += 1
            return
        self.seen.put(seen_key, 1)
        # 时钟漂移导致的事件时间倒流：早于当前水位线的迟到事件直接丢弃（防止定时器立刻误触发）
        if wm > 0 and ts < wm:
            c["late"] += 1
            return
        high = int(j.get("is_high_value") or 0)
        info = json.dumps({"created": ts, "high": high,
                           "value": j.get("payment_value"), "est": j.get("estimated_delivery_date"),
                           "cat": j.get("primary_category")}, ensure_ascii=False)
        out = []

        if et == "created":
            # 新下单 → 取消该用户此前挂起的"复购提醒"定时器（说明已复购）
            for (o, dl) in list(self.repurchase_deadline.items()):
                ctx.timer_service().delete_event_time_timer(dl)
            self.repurchase_deadline.clear()
            # R1 支付超时定时器
            pay_at = ts + self.payment_timeout_ms
            self.pay_deadline.put(oid, pay_at)
            ctx.timer_service().register_event_time_timer(pay_at)
            # R2 配送超时定时器（承诺送达日当日 24:00 截止）
            est = j.get("estimated_delivery_date")
            if est:
                try:
                    deadline = parse_ts_ms(est) + DAY_MS
                except Exception:
                    deadline = ts + 7 * DAY_MS
                if deadline > ts:
                    self.deliver_deadline.put(oid, deadline)
                    ctx.timer_service().register_event_time_timer(deadline)
            if not self.order_info.contains(oid):
                self.order_info.put(oid, info)

        elif et == "approved":
            # 已支付：撤销支付超时定时器
            dl = self.pay_deadline.get(oid)
            if dl is not None:
                ctx.timer_service().delete_event_time_timer(dl)
                self.pay_deadline.remove(oid)

        elif et == "shipped":
            dl = self.pay_deadline.get(oid)
            if dl is not None:
                ctx.timer_service().delete_event_time_timer(dl)
                self.pay_deadline.remove(oid)

        elif et == "delivered":
            dl = self.pay_deadline.get(oid)
            if dl is not None:
                ctx.timer_service().delete_event_time_timer(dl)
                self.pay_deadline.remove(oid)
            # R2/R3 配送相关
            ddl = self.deliver_deadline.get(oid)
            alerted = self.delivery_alerted.get(oid)
            if ddl is not None:
                ctx.timer_service().delete_event_time_timer(ddl)
                self.deliver_deadline.remove(oid)
                if alerted is None and ts > ddl:
                    out.append(make_trigger("late_delivery_care", uid, oid, ddl, ts,
                                            "高" if high else "中", high,
                                            f"实际签收晚于承诺送达日 {(ts - ddl) / DAY_MS:.2f} 天"))
            if alerted is not None:
                self.delivery_alerted.remove(oid)
            # R5 高价值用户：签收后启动复购提醒定时器
            if high == 1:
                rp = ts + self.repurchase_ms
                self.repurchase_deadline.put(oid, rp)
                ctx.timer_service().register_event_time_timer(rp)

        elif et == "reviewed":
            score = j.get("review_score")
            if score is not None and float(score) <= 2:
                out.append(make_trigger("bad_review_recover", uid, oid, ts, ts,
                                        "高" if high else "中", high,
                                        f"评价 {int(float(score))} 分（≤2 差评），7 天内触达"))

        for o in out:
            c["emit"] += 1
            yield o

    def on_timer(self, timestamp, ctx):
        uid = ctx.get_current_key()
        c = self._cnt
        c["timers"] += 1
        # R1 支付超时
        for (oid, dl) in list(self.pay_deadline.items()):
            if dl == timestamp:
                info = json.loads(self.order_info.get(oid) or "{}")
                high = int(info.get("high") or 0)
                self.pay_deadline.remove(oid)
                c["emit"] += 1
                yield make_trigger("payment_timeout", uid, oid, info.get("created", timestamp - self.payment_timeout_ms),
                                   timestamp, "高" if high else "中", high,
                                   f"下单后 {self.payment_timeout_min} 分钟（事件时间）仍无支付确认")
        # R2 配送超时
        for (oid, dl) in list(self.deliver_deadline.items()):
            if dl == timestamp:
                info = json.loads(self.order_info.get(oid) or "{}")
                high = int(info.get("high") or 0)
                self.deliver_deadline.remove(oid)
                self.delivery_alerted.put(oid, timestamp)
                c["emit"] += 1
                yield make_trigger("delivery_overdue", uid, oid, dl, timestamp, "高" if high else "中", high,
                                   "超过承诺送达日（当日 24:00）仍未签收")
        # R5 高价值复购提醒
        for (oid, dl) in list(self.repurchase_deadline.items()):
            if dl == timestamp:
                self.repurchase_deadline.remove(oid)
                c["emit"] += 1
                yield make_trigger("high_value_repurchase_reminder", uid, oid, dl - self.repurchase_ms, timestamp,
                                   "高", 1, f"高价值用户签收后 {self.repurchase_days} 天（事件时间）内无新订单")


class MultiOrderWindowFn(ProcessWindowFunction):
    """R6：滑动事件时间窗口内同一用户 ≥2 笔不同订单 created → 连单礼遇"""

    def __init__(self, window_minutes, window_ms, slide_ms):
        self.window_minutes = window_minutes
        self.window_ms = window_ms
        self.slide_ms = slide_ms

    def process(self, key, context, elements):
        orders = {}
        for s in elements:
            j = json.loads(s)
            if j.get("event_type") != "created":
                continue
            ts = parse_ts_ms(j["event_time"])
            oid = j["order_id"]
            if oid not in orders or ts < orders[oid][0]:
                orders[oid] = (ts, j)
        if len(orders) < 2:
            return
        items = sorted(orders.items(), key=lambda kv: kv[1][0])
        t_max = items[-1][1][0]
        win_end = context.window().end
        # 只在"最早包含最新订单的那个窗口"输出一次，避免滑动窗口重复触发
        first_end = (t_max // self.slide_ms + 1) * self.slide_ms
        if win_end != first_end:
            return
        j = items[-1][1][1]
        high = int(j.get("is_high_value") or 0)
        yield make_trigger("multi_order_gift", key, items[-1][0], t_max, win_end,
                           "低", high,
                           f"{self.window_minutes} 分钟滑动窗口内连续下单 {len(items)} 笔（订单 {'/'.join(o[:8] for o, _ in items)}）")


def build_sink(brokers, topic):
    return (KafkaSink.builder()
            .set_bootstrap_servers(brokers)
            .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                   .set_topic(topic)
                                   .set_value_serialization_schema(SimpleStringSchema())
                                   .build())
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build())


def main():
    ap = argparse.ArgumentParser(description="PyFlink realtime marketing trigger job")
    ap.add_argument("--brokers", default="localhost:9092")
    ap.add_argument("--input-topic", default="olist-events")
    ap.add_argument("--trigger-topic", default="olist-marketing-trigger")
    ap.add_argument("--dead-letter-topic", default="olist-dead-letter")
    ap.add_argument("--group-id", default="olist-trigger")
    ap.add_argument("--payment-timeout-min", type=int, default=30, help="R1 支付超时阈值（分钟）")
    ap.add_argument("--repurchase-days", type=int, default=30, help="R5 复购提醒窗口（天），EDA 复购间隔中位数 29.4 天")
    ap.add_argument("--window-minutes", type=int, default=30, help="R6 滑动窗口长度（分钟）")
    ap.add_argument("--window-slide-minutes", type=int, default=5, help="R6 滑动步长（分钟）")
    ap.add_argument("--watermark-sec", type=int, default=120, help="有界乱序水位线（秒）")
    ap.add_argument("--parallelism", type=int, default=1)
    ap.add_argument("--checkpoint-ms", type=int, default=15000)
    ap.add_argument("--checkpoint-dir", default="file:///tmp/flink-checkpoints",
                    help="checkpoint 存储目录（默认内存型上限仅 5MB，状态稍大就会 CheckpointException）")
    ap.add_argument("--job-name", default="olist-marketing-trigger")
    ap.add_argument("--bounded", action="store_true", help="有界消费：读到最新位点后自动 FINISHED（UI 留痕用）")
    args, _unknown = ap.parse_known_args()

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(args.parallelism)
    env.enable_checkpointing(args.checkpoint_ms)
    env.get_checkpoint_config().set_checkpoint_storage_dir(args.checkpoint_dir)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(2000)
    env.add_jars(KAFKA_JAR)

    source = (KafkaSource.builder()
              .set_bootstrap_servers(args.brokers)
              .set_topics(args.input_topic)
              .set_group_id(args.group_id)
              .set_value_only_deserializer(SimpleStringSchema())
              .set_starting_offsets(KafkaOffsetsInitializer.earliest())
              # 回放是"压缩时间"的（2 个月→约 1 分钟），若按默认每分区几百条预取，
              # 各分区交付交错会让"取最大时间戳"的水位线冲到慢分区前面（事件被误判迟到）。
              # 限制单次 poll / 单分区 fetch 的条数，把分区之间的读取进度差控制在数条以内。
              .set_property("max.poll.records", "10")
              .set_property("max.partition.fetch.bytes", "1024"))
    if args.bounded:
        # 有界模式：读到提交时刻的最新位点后自动 FINISHED（Flink UI 留痕；需先往 Kafka 灌数据再提交）
        source = source.set_bounded(KafkaOffsetsInitializer.latest()).build()
    else:
        source = source.build()
    watermark_strategy = (WatermarkStrategy
                          .for_bounded_out_of_orderness(Duration.of_seconds(args.watermark_sec))
                          .with_timestamp_assigner(EventTimeAssigner()))
    # 注意：from_source() 只认 Java WatermarkStrategy，会忽略 Python 自定义 TimestampAssigner
    # （水位线会永远停在 Long.MIN_VALUE，定时器全部堆到结束才触发）。正确写法：先 no_watermarks
    # 取源，再 assign_timestamps_and_watermarks —— PyFlink 会生成 Extract-Timestamp → Java 水位线
    # → Remove-Timestamp 三段适配。
    raw = env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-olist-events")
    raw = raw.assign_timestamps_and_watermarks(watermark_strategy)

    tagged = raw.map(tag_event, output_type=Types.STRING())
    valid = tagged.filter(lambda s: '"_dlq"' not in s)
    dead = tagged.filter(lambda s: '"_dlq"' in s)
    dead.sink_to(build_sink(args.brokers, args.dead_letter_topic))

    key_fn = lambda s: json.loads(s)["customer_unique_id"]

    # R1–R5：定时器规则
    triggers = (valid
                .key_by(key_fn, key_type=Types.STRING())
                .process(TriggerFn(args.payment_timeout_min * 60_000,
                                   args.repurchase_days * DAY_MS,
                                   args.payment_timeout_min,
                                   args.repurchase_days),
                         output_type=Types.STRING()))
    triggers.sink_to(build_sink(args.brokers, args.trigger_topic))

    # R6：滑动窗口规则
    win_ms = args.window_minutes * 60_000
    slide_ms = args.window_slide_minutes * 60_000
    win_triggers = (valid
                    .key_by(key_fn, key_type=Types.STRING())
                    .window(SlidingEventTimeWindows.of(Time.minutes(args.window_minutes),
                                                       Time.minutes(args.window_slide_minutes)))
                    .process(MultiOrderWindowFn(args.window_minutes, win_ms, slide_ms),
                             output_type=Types.STRING()))
    win_triggers.sink_to(build_sink(args.brokers, args.trigger_topic))

    print(f"[flink] job={args.job_name} payment_timeout={args.payment_timeout_min}min "
          f"repurchase={args.repurchase_days}d window={args.window_minutes}min/{args.window_slide_minutes}min "
          f"watermark={args.watermark_sec}s group={args.group_id}")
    env.execute(args.job_name)


if __name__ == "__main__":
    main()

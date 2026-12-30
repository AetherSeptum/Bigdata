# -*- coding: utf-8 -*-
"""
replay/olist_event_simulator.py —— CSV 事件回放模拟器（感知层 → 接入层 MQTT）

读取 Spark 生成的订单生命周期事件流 output/order_events/*.csv（created → approved → shipped →
delivered → reviewed），按事件时间排序后以倍速发布到 MQTT（Mosquitto，主题 olist-order-events，QoS1）。

可注入脏数据（模拟真实链路中的 6 类问题）：
  --inject dup_qos1,clock_drift,id_missing,field_missing,out_of_order

用法：
  python replay/olist_event_simulator.py --dry-run 3
  python replay/olist_event_simulator.py --from-date "2018-01-01" --to-date "2018-03-31 23:59:59" \
         --speed 86400 --inject dup_qos1,clock_drift,id_missing,field_missing,out_of_order
  python replay/olist_event_simulator.py --speed max ...      # 不限速，尽快回放
"""
import os, sys, csv, json, glob, time, random, argparse
from datetime import datetime, timedelta

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None

ROOT = os.environ.get("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
FMT = "%Y-%m-%d %H:%M:%S"


def find_events(path):
    if os.path.isfile(path):
        return path
    cands = [p for p in glob.glob(os.path.join(path, "*.csv")) if "_SUCCESS" not in p and not os.path.basename(p).startswith(".")]
    if not cands:
        raise SystemExit(f"no event csv under {path}; run spark_offline/02_features.py first")
    return cands[0]


def load_events(path, from_date, to_date, limit):
    rows = []
    with open(path, "r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            t = r.get("event_time") or ""
            if not t:
                continue
            if from_date and t < from_date:
                continue
            if to_date and t > to_date:
                continue
            rows.append(r)
    rows.sort(key=lambda r: r["event_time"])   # 稳定排序：同一秒内保持原顺序
    if limit and limit > 0:
        rows = rows[:limit]
    return rows


def to_payload(r):
    """CSV 行 → 事件 JSON（字符串数值转成数值类型；空值为 null）"""
    def num(v, cast=float):
        if v is None or v == "":
            return None
        try:
            return cast(float(v))
        except ValueError:
            return None
    return {
        "event_type": r["event_type"],
        "order_id": r["order_id"],
        "customer_unique_id": r["customer_unique_id"],
        "customer_state": r.get("customer_state") or None,
        "event_time": r["event_time"],
        "payment_value": num(r.get("payment_value")),
        "estimated_delivery_date": r.get("estimated_delivery_date") or None,
        "primary_category": r.get("primary_category") or None,
        "is_high_value": int(float(r["is_high_value"])) if r.get("is_high_value") not in (None, "") else 0,
        "history_monetary": num(r.get("history_monetary")),
        "review_score": num(r.get("review_score"), int),
    }


def make_client(broker, port, client_id):
    if hasattr(mqtt, "CallbackAPIVersion"):          # paho-mqtt 2.x
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv311)
    else:                                              # paho-mqtt 1.x
        c = mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)
    connected = {"ok": False}

    def on_connect(cl, userdata, flags, rc, properties=None):
        connected["ok"] = (getattr(rc, "value", rc) == 0)
        print(f"[sim] connected to MQTT {broker}:{port} (rc={rc})")

    def on_disconnect(cl, userdata, *a):
        connected["ok"] = False
        print("[sim] disconnected from MQTT")

    c.on_connect = on_connect
    c.on_disconnect = on_disconnect
    c.connect(broker, port, keepalive=60)
    c.loop_start()
    for _ in range(50):
        if connected["ok"]:
            break
        time.sleep(0.1)
    if not connected["ok"]:
        c.loop_stop()
        raise SystemExit(f"cannot connect to MQTT broker {broker}:{port}; is mosquitto running?")
    return c


def main():
    ap = argparse.ArgumentParser(description="Olist order-event replay simulator -> MQTT (QoS1)")
    ap.add_argument("--events", default=f"{ROOT}/output/order_events", help="event csv file or directory")
    ap.add_argument("--broker", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--topic", default="olist-order-events")
    ap.add_argument("--qos", type=int, default=1)
    ap.add_argument("--from-date", default="", help="'2018-01-01' or '2018-01-01 00:00:00'")
    ap.add_argument("--to-date", default="", help="inclusive upper bound")
    ap.add_argument("--speed", default="86400",
                    help="event-time seconds per wall second (86400 = 1 day/s); 'max' = no pacing")
    ap.add_argument("--max-rate", type=float, default=1000.0,
                    help="max publish rate (msg/s) to protect the MQTT broker/bridge queue (0 = unlimited)")
    ap.add_argument("--limit", type=int, default=0, help="max events to publish (0 = all)")
    ap.add_argument("--inject", default="", help="comma list: dup_qos1,clock_drift,id_missing,field_missing,out_of_order")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run", type=int, default=0, help="print N messages and exit (no broker needed)")
    ap.add_argument("--progress-every", type=int, default=20000)
    args = ap.parse_args()

    from_date = args.from_date.strip()
    if from_date and len(from_date) == 10:
        from_date += " 00:00:00"
    to_date = args.to_date.strip()
    if to_date and len(to_date) == 10:
        to_date += " 23:59:59"

    path = find_events(args.events)
    rows = load_events(path, from_date, to_date, args.limit)
    if not rows:
        raise SystemExit("no events matched the date range")
    print(f"[sim] events={path}")
    print(f"[sim] selected={len(rows)} | event-time {rows[0]['event_time']} ~ {rows[-1]['event_time']} | "
          f"orders={len(set(r['order_id'] for r in rows))}")

    inject = set(x.strip() for x in args.inject.split(",") if x.strip())
    valid_inject = {"dup_qos1", "clock_drift", "id_missing", "field_missing", "out_of_order"}
    bad = inject - valid_inject
    if bad:
        raise SystemExit(f"unknown inject flag(s): {bad}; choose from {sorted(valid_inject)}")

    rng = random.Random(args.seed)
    speed = None if str(args.speed).lower() == "max" else float(args.speed)

    if args.dry_run > 0:
        for r in rows[:args.dry_run]:
            print(json.dumps(to_payload(r), ensure_ascii=False))
        return

    if mqtt is None:
        raise SystemExit("paho-mqtt not installed")
    client = make_client(args.broker, args.port, f"olist-sim-{os.getpid()}")

    t0_event = datetime.strptime(rows[0]["event_time"], FMT)
    wall0 = time.time()
    stats = {"published": 0, "dup_qos1": 0, "clock_drift": 0, "id_missing": 0,
             "field_missing": 0, "out_of_order": 0}
    pending_infos = []       # paho MQTTMessageInfo（QoS1 需要被 ack）
    hold = []                # out_of_order 缓冲
    last_event_time = rows[-1]["event_time"]

    def publish(payload, injected=None):
        inf = client.publish(args.topic, json.dumps(payload, ensure_ascii=False), qos=args.qos)
        pending_infos.append(inf)
        stats["published"] += 1

    def emit(idx, r):
        """对第 idx 条事件应用脏数据注入后发布"""
        p = to_payload(r)
        if "id_missing" in inject and idx % 25003 == 0:
            p["customer_unique_id"] = ""
            stats["id_missing"] += 1
        if "clock_drift" in inject and idx % 20011 == 0:
            # 时钟漂移：事件时间倒流 3 小时（乱序 + 迟到数据）
            p["event_time"] = (datetime.strptime(p["event_time"], FMT) - timedelta(hours=3)).strftime(FMT)
            p["_inject"] = "clock_drift"
            stats["clock_drift"] += 1
        if "field_missing" in inject and idx % 9001 == 0:
            p["payment_value"] = None
            p["_inject"] = "field_missing"
            stats["field_missing"] += 1
        publish(p)
        if "dup_qos1" in inject and idx % 3001 == 0:
            # QoS1 至少一次语义导致的重发：同一报文再发一次
            publish(dict(p))
            stats["dup_qos1"] += 1
        if len(pending_infos) > 5000:      # 防止缓冲无限增长
            pending_infos.pop(0).wait_for_publish(timeout=5)

    for i, r in enumerate(rows):
        if (speed is not None and speed > 0) or args.max_rate > 0:
            ev_t = datetime.strptime(r["event_time"], FMT)
            t_speed = (ev_t - t0_event).total_seconds() / speed if (speed is not None and speed > 0) else 0.0
            t_rate = stats["published"] / args.max_rate if args.max_rate > 0 else 0.0
            target = wall0 + max(t_speed, t_rate)
            wait = target - time.time()
            if wait > 0:
                time.sleep(wait)
        if "out_of_order" in inject and i % 1009 == 0:
            # 先把这条事件扣住，等 3 条之后再发（乱序到达）
            hold.append((i, r))
            continue
        emit(i, r)
        if hold and (i - hold[0][0]) >= 3:
            j, hr = hold.pop(0)
            emit(j, hr)
            stats["out_of_order"] += 1
        if args.progress_every and (i + 1) % args.progress_every == 0:
            el = time.time() - wall0
            print(f"[sim] progress {i+1}/{len(rows)} published={stats['published']} "
                  f"elapsed={el:.1f}s rate={stats['published']/max(el,1e-9):.0f}/s event_time={r['event_time']}")
    for j, hr in hold:
        emit(j, hr)

    # 等待 QoS1 PUBACK
    for inf in pending_infos:
        try:
            inf.wait_for_publish(timeout=10)
        except Exception:
            pass
    client.loop_stop()
    client.disconnect()
    el = time.time() - wall0
    span = (datetime.strptime(last_event_time, FMT) - t0_event).total_seconds()
    print(f"[sim] DONE published={stats['published']} wall={el:.1f}s rate={stats['published']/max(el,1e-9):.0f} msg/s "
          f"| event span={span/86400:.1f} days | effective speedup={span/max(el,1e-9):.0f}x")
    print("[sim] injected:", {k: v for k, v in stats.items() if k in valid_inject})


if __name__ == "__main__":
    main()

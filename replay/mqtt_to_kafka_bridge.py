# -*- coding: utf-8 -*-
"""
replay/mqtt_to_kafka_bridge.py —— MQTT → Kafka 桥接器（接入层 → 缓冲层）

订阅 MQTT 主题 olist-order-events（QoS1），把每条报文原样转发到 Kafka topic olist-events，
key = customer_unique_id（保证同一用户的事件落在同一分区，Flink keyBy 后有序），8 分区。

启动顺序（反了会丢数据）：Kafka 建 topic → Mosquitto → 桥接器 → 模拟器

用法：
  python replay/mqtt_to_kafka_bridge.py --dry-run 2
  python replay/mqtt_to_kafka_bridge.py --brokers localhost:9092 --mqtt-broker 127.0.0.1
  python replay/mqtt_to_kafka_bridge.py --count 100000        # 转发 N 条后自动退出
"""
import os, sys, json, time, argparse, threading

ROOT = os.environ.get("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))


def main():
    ap = argparse.ArgumentParser(description="MQTT -> Kafka bridge (key=customer_unique_id)")
    ap.add_argument("--mqtt-broker", default="127.0.0.1")
    ap.add_argument("--mqtt-port", type=int, default=1883)
    ap.add_argument("--mqtt-topic", default="olist-order-events")
    ap.add_argument("--qos", type=int, default=1)
    ap.add_argument("--brokers", default="localhost:9092")
    ap.add_argument("--kafka-topic", default="olist-events")
    ap.add_argument("--client-id", default="olist-mqtt-bridge")
    ap.add_argument("--count", type=int, default=0, help="exit after forwarding N messages (0=forever)")
    ap.add_argument("--idle-timeout", type=int, default=0, help="exit after N seconds without messages (0=never)")
    ap.add_argument("--dry-run", type=int, default=0, help="subscribe, print N messages, exit")
    args = ap.parse_args()

    import paho.mqtt.client as mqtt
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.client_id, protocol=mqtt.MQTTv311)
    else:
        client = mqtt.Client(client_id=args.client_id, protocol=mqtt.MQTTv311)

    stats = {"recv": 0, "sent": 0, "bad": 0, "noid": 0}
    state = {"connected": False, "last_msg": time.time(), "stop": False}
    producer = None

    if args.dry_run <= 0:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.brokers,
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,
            acks=1, linger_ms=5, retries=5, max_in_flight_requests_per_connection=5,
        )
        print(f"[bridge] Kafka producer -> {args.brokers} topic={args.kafka_topic}")

    def on_connect(cl, userdata, flags, rc, properties=None):
        state["connected"] = (getattr(rc, "value", rc) == 0)
        cl.subscribe(args.mqtt_topic, qos=args.qos)
        print(f"[bridge] MQTT connected (rc={rc}), subscribed '{args.mqtt_topic}' (qos={args.qos})")

    def on_message(cl, userdata, msg):
        raw = msg.payload.decode("utf-8", errors="replace")
        stats["recv"] += 1
        state["last_msg"] = time.time()
        if args.dry_run > 0:
            print(f"[bridge][dry-run] {raw[:300]}")
            if stats["recv"] >= args.dry_run:
                state["stop"] = True
            return
        try:
            j = json.loads(raw)
            key = (j.get("customer_unique_id") or "").strip() or (j.get("order_id") or "")
            if not (j.get("customer_unique_id") or "").strip():
                stats["noid"] += 1
        except Exception:
            stats["bad"] += 1
            key = ""                      # 脏报文也必须转发（交下游死信队列），不能静默丢
        producer.send(args.kafka_topic, key=key or None, value=raw)
        stats["sent"] += 1
        if stats["sent"] % 20000 == 0:
            print(f"[bridge] forwarded={stats['sent']} recv={stats['recv']} bad={stats['bad']} noid={stats['noid']}")
        if args.count and stats["sent"] >= args.count:
            state["stop"] = True

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(args.mqtt_broker, args.mqtt_port, keepalive=60)
    client.loop_start()
    for _ in range(50):
        if state["connected"]:
            break
        time.sleep(0.1)
    if not state["connected"]:
        client.loop_stop()
        raise SystemExit(f"cannot connect MQTT {args.mqtt_broker}:{args.mqtt_port}")

    t0 = time.time()
    try:
        while not state["stop"]:
            time.sleep(0.2)
            if (args.idle_timeout and stats["recv"] > 0 and
                    time.time() - state["last_msg"] > args.idle_timeout):
                print(f"[bridge] idle {args.idle_timeout}s -> exit")
                break
            if args.count and stats["sent"] >= args.count:
                break
    except KeyboardInterrupt:
        print("[bridge] interrupted")
    client.loop_stop()
    client.disconnect()
    if producer is not None:
        producer.flush(timeout=30)
        producer.close(timeout=10)
    el = time.time() - t0
    print(f"[bridge] DONE recv={stats['recv']} sent={stats['sent']} bad_json={stats['bad']} "
          f"missing_uid={stats['noid']} elapsed={el:.1f}s rate={stats['sent']/max(el,1e-9):.0f} msg/s")


if __name__ == "__main__":
    main()

# -*- coding: utf-8 -*-
"""
replay/run_experiment.py —— 一键编排一次端到端实时链路实验

顺序（对齐指导书：先建 topic → 起 Flink 作业 → 起桥接器 → 起模拟器）：
  1. 删除并重建 Kafka topic：olist-events(8)、olist-marketing-trigger(8)、olist-dead-letter(3)
  2. 提交 PyFlink 作业到 Standalone 集群（flink run -d），等待 RUNNING
  3. 启动 MQTT→Kafka 桥接器（后台）
  4. 启动回放模拟器（可注入脏数据），回放指定日期区间的事件
  5. 等 Kafka 消费组 LAG 归零（作业处理完 + checkpoint 提交位点）
  6. 取消作业，消费 trigger / dead-letter topic 落盘，输出统计

用法：
  python replay/run_experiment.py --name baseline_30min
  python replay/run_experiment.py --name baseline_5min --payment-timeout-min 5 --window-minutes 5
  python replay/run_experiment.py --name dirty_inject --inject dup_qos1,clock_drift,id_missing,field_missing,out_of_order
"""
import os, re, sys, json, time, glob, signal, argparse, subprocess, urllib.request

ROOT = os.environ.get("PROJECT_ROOT", "/mnt/c/Users/AetherSeptum/Desktop/deskfile/bigdata_project")
PY = sys.executable
KAFKA = os.environ.get("KAFKA_HOME", "/opt/kafka")
FLINK = os.environ.get("FLINK_HOME", "/opt/flink")
BROKER = "localhost:9092"


def sh(cmd, timeout=120, check=False):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{r.stdout}\n{r.stderr}")
    return r


def recreate_topics():
    for t in ["olist-events", "olist-marketing-trigger", "olist-dead-letter"]:
        sh(f"{KAFKA}/bin/kafka-topics.sh --bootstrap-server {BROKER} --delete --topic {t} --if-exists")
    # 等待删除完成
    for _ in range(30):
        out = sh(f"{KAFKA}/bin/kafka-topics.sh --bootstrap-server {BROKER} --list").stdout
        if "olist-events" not in out:
            break
        time.sleep(1)
    for t, p in [("olist-events", 8), ("olist-marketing-trigger", 8), ("olist-dead-letter", 3)]:
        sh(f"{KAFKA}/bin/kafka-topics.sh --bootstrap-server {BROKER} --create --topic {t} "
           f"--partitions {p} --replication-factor 1", check=True)
    print("[exp] topics recreated: olist-events(8) olist-marketing-trigger(8) olist-dead-letter(3)")


_NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def flink_job_status(job_id):
    try:
        with _NO_PROXY.open(f"http://localhost:8081/jobs/{job_id}", timeout=5) as r:
            j = json.loads(r.read().decode())
            return j.get("state") or j.get("status")
    except Exception:
        return None


def consumer_group_lag(group):
    """返回 (是否查到消费组, 总 LAG)。输出列：GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ..."""
    r = sh(f"{KAFKA}/bin/kafka-consumer-groups.sh --bootstrap-server {BROKER} --describe --group {group}", timeout=60)
    total, found = 0, False
    for line in r.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group and parts[5].lstrip("-").isdigit():
            found = True
            total += max(int(parts[5]), 0)
    return found, total


def consume_topic(topic, timeout_ms=4000):
    from kafka import KafkaConsumer
    c = KafkaConsumer(topic, bootstrap_servers=BROKER, auto_offset_reset="earliest",
                      enable_auto_commit=False, consumer_timeout_ms=timeout_ms,
                      group_id=None, key_deserializer=lambda b: b.decode("utf-8", "replace") if b else None,
                      value_deserializer=lambda b: b.decode("utf-8", "replace"))
    rows = []
    for m in c:
        rows.append({"key": m.key, "partition": m.partition, "offset": m.offset, "value": m.value})
    c.close()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--from-date", default="2018-01-01")
    ap.add_argument("--to-date", default="2018-02-28 23:59:59")
    ap.add_argument("--payment-timeout-min", type=int, default=30)
    ap.add_argument("--repurchase-days", type=int, default=30)
    ap.add_argument("--window-minutes", type=int, default=30)
    ap.add_argument("--window-slide-minutes", type=int, default=5)
    ap.add_argument("--watermark-sec", type=int, default=120)
    ap.add_argument("--inject", default="")
    ap.add_argument("--speed", default="max")
    ap.add_argument("--max-rate", type=float, default=1000.0)
    ap.add_argument("--parallelism", type=int, default=1)
    ap.add_argument("--lag-timeout", type=int, default=240)
    ap.add_argument("--bounded", action="store_true",
                    help="先回放灌满 Kafka 再提交有界作业，读到末尾自动 FINISHED（Flink UI 显示 FINISHED 留痕）")
    args = ap.parse_args()

    outdir = f"{ROOT}/output/experiments/{args.name}"
    os.makedirs(outdir, exist_ok=True)
    group = f"exp-{args.name}-{int(time.time())}"

    recreate_topics()

    # ---- 辅助：启动桥接器 + 回放模拟器，把事件灌进 Kafka
    def run_replay():
        bridge_log = open(f"{outdir}/bridge.log", "w")
        bridge = subprocess.Popen([PY, f"{ROOT}/replay/mqtt_to_kafka_bridge.py", "--brokers", BROKER,
                                   "--idle-timeout", "8"], stdout=bridge_log, stderr=subprocess.STDOUT)
        time.sleep(2)
        sim_cmd = [PY, f"{ROOT}/replay/olist_event_simulator.py", "--from-date", args.from_date,
                   "--to-date", args.to_date, "--speed", args.speed, "--max-rate", str(args.max_rate)]
        if args.inject:
            sim_cmd += ["--inject", args.inject]
        sim = subprocess.run(sim_cmd, capture_output=True, text=True)
        with open(f"{outdir}/simulator.log", "w") as f:
            f.write(sim.stdout + sim.stderr)
        print(sim.stdout.strip().splitlines()[-2:])
        try:
            bridge.wait(timeout=40)
        except subprocess.TimeoutExpired:
            bridge.terminate()
        bridge_log.close()

    # ---- 辅助：提交 Flink 作业
    def submit_job(extra=""):
        cmd = (f"{FLINK}/bin/flink run -d -m localhost:8081 -py {ROOT}/flink_realtime/flink_trigger.py -- "
               f"--brokers {BROKER} --group-id {group} --payment-timeout-min {args.payment_timeout_min} "
               f"--repurchase-days {args.repurchase_days} --window-minutes {args.window_minutes} "
               f"--window-slide-minutes {args.window_slide_minutes} --watermark-sec {args.watermark_sec} "
               f"--parallelism {args.parallelism} {extra} --job-name olist-{args.name}")
        r = sh(cmd, timeout=180)
        m = re.search(r"JobID ([0-9a-f]+)", r.stdout + r.stderr)
        if not m:
            print(r.stdout, r.stderr)
            raise SystemExit("failed to submit flink job")
        print(f"[exp] flink job submitted: {m.group(1)}")
        return m.group(1)

    if args.bounded:
        # 有界模式：先灌数据 → 提交有界作业 → 等 FINISHED（作业自己读完末尾结束，Flink UI 显示 FINISHED）
        run_replay()
        job_id = submit_job("--bounded")
        status = None
        for _ in range(args.lag_timeout):
            status = flink_job_status(job_id)
            if status in ("FINISHED", "FAILED", "CANCELED"):
                break
            time.sleep(2)
        print(f"[exp] bounded job final status: {status}")
    else:
        # 流式模式：先提交常驻作业 → 等 RUNNING → 回放 → 等 LAG 归零 → 取消作业
        job_id = submit_job()
        status = None
        for _ in range(60):
            status = flink_job_status(job_id)
            if status in ("RUNNING", "FAILED", "CANCELED"):
                break
            time.sleep(1)
        print(f"[exp] flink job status: {status}")
        if status != "RUNNING":
            sh(f"{FLINK}/bin/flink list -m localhost:8081")
            raise SystemExit("flink job not running")
        time.sleep(2)
        run_replay()
        ok = False
        t1 = time.time()
        while time.time() - t1 < args.lag_timeout:
            st = flink_job_status(job_id)
            if st != "RUNNING":
                print(f"[exp] WARN job status={st}")
                break
            found, lag = consumer_group_lag(group)
            if found and lag == 0 and time.time() - t1 > 8:
                ok = True
                break
            time.sleep(3)
        print(f"[exp] lag zero: {ok} (waited {time.time()-t1:.1f}s)")
        time.sleep(12)   # 等 KafkaSink 在下一个 checkpoint 刷出并提交位点
        r = sh(f"{FLINK}/bin/flink cancel -m localhost:8081 {job_id}", timeout=60)
        print("[exp] job cancelled:", (r.stdout + r.stderr).strip().splitlines()[-1] if (r.stdout + r.stderr).strip() else "")

    # ---- 消费结果
    trig = consume_topic("olist-marketing-trigger")
    dead = consume_topic("olist-dead-letter")
    with open(f"{outdir}/triggers.jsonl", "w", encoding="utf-8") as f:
        for x in trig:
            f.write(x["value"] + "\n")
    with open(f"{outdir}/dead_letter.jsonl", "w", encoding="utf-8") as f:
        for x in dead:
            f.write(x["value"] + "\n")

    recs = [json.loads(x["value"]) for x in trig]
    by_rule = {}
    for r in recs:
        by_rule.setdefault(r["rule"], []).append(r)
    summary = {"experiment": args.name, "args": vars(args), "job_id": job_id, "group": group,
               "total_triggers": len(recs), "dead_letter": len(dead),
               "by_rule": {}}
    for rule, rs in sorted(by_rule.items()):
        delays = sorted(x["delay_sec"] for x in rs)
        n = len(delays)
        summary["by_rule"][rule] = {
            "rule_cn": rs[0]["rule_cn"], "count": n,
            "delay_sec_p50": delays[n // 2], "delay_sec_p90": delays[int(n * 0.9)],
            "delay_sec_max": delays[-1],
            "high_priority": sum(1 for x in rs if x["priority"] == "高"),
            "sample": rs[0],
        }
    with open(f"{outdir}/summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(f"[exp] {args.name}: total triggers={len(recs)} dead_letter={len(dead)}")
    for rule, s in summary["by_rule"].items():
        print(f"   {rule:32s} {s['rule_cn']:8s} n={s['count']:6d} p50_delay={s['delay_sec_p50']:>9.1f}s "
              f"p90={s['delay_sec_p90']:>9.1f}s high={s['high_priority']}")


if __name__ == "__main__":
    main()

"""
export_run.py - export the results of a streaming run from the running containers.

Writes into output/:
  stream_batches.csv     one row per Spark micro-batch (batch_metrics table)
  stream_stats.json      live evaluation, throughput and latency summary
  consumer_groups.txt    kafka-consumer-groups.sh --describe for both groups
  topic_describe.txt     partition leaders / replicas / ISR of the topic

Run on the host while (or after) the system runs:  python analysis/export_run.py
"""
import csv
import io
import json
import os
import subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "output")
os.makedirs(OUT, exist_ok=True)
KAFKA_BIN = "/opt/kafka/bin"
BOOT = "kafka-1:19092"


def sh(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True).stdout


def psql_csv(sql):
    txt = sh("docker", "exec", "postgres", "psql", "-U", "spark", "-d", "analytics",
             "-c", f"COPY ({sql}) TO STDOUT WITH CSV HEADER")
    return list(csv.DictReader(io.StringIO(txt)))


def one(sql):
    return psql_csv(sql)[0]


batches = psql_csv("SELECT * FROM batch_metrics ORDER BY batch_id")
with open(os.path.join(OUT, "stream_batches.csv"), "w", newline="") as f:
    if batches:
        w = csv.DictWriter(f, fieldnames=batches[0].keys())
        w.writeheader()
        w.writerows(batches)

conf = one("SELECT count(*) n, count(DISTINCT udi) n_distinct, sum(prediction) alerts, "
           "sum(actual_failure) failures, "
           "sum(CASE WHEN prediction=1 AND actual_failure=1 THEN 1 ELSE 0 END) tp, "
           "sum(CASE WHEN prediction=1 AND actual_failure=0 THEN 1 ELSE 0 END) fp, "
           "sum(CASE WHEN prediction=0 AND actual_failure=0 THEN 1 ELSE 0 END) tn, "
           "sum(CASE WHEN prediction=0 AND actual_failure=1 THEN 1 ELSE 0 END) fn, "
           "min(event_time) first_event, max(event_time) last_event, "
           "percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at-event_time)) lat_p50, "
           "percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at-event_time)) lat_p95, "
           "max(extract(epoch FROM processed_at-event_time)) lat_max FROM predictions")
bstats = one("SELECT count(*) n, percentile_cont(0.5) WITHIN GROUP (ORDER BY num_rows) rows_p50, "
             "max(num_rows) rows_max, percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) dur_p50, "
             "percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) dur_p95, max(duration_ms) dur_max "
             "FROM batch_metrics")
raw = one("SELECT count(*) n, count(DISTINCT udi) n_distinct FROM raw_events")
parts = psql_csv("SELECT kafka_partition p, count(*) n FROM predictions GROUP BY 1 ORDER BY 1")
modes = psql_csv("SELECT failure_mode mode, count(*) n, sum(prediction) detected FROM predictions "
                 "WHERE actual_failure=1 GROUP BY 1 ORDER BY 1")

tp, fp, tn, fn = (int(conf[k]) for k in ("tp", "fp", "tn", "fn"))
stats = {
    "predictions": int(conf["n"]), "distinct_udi": int(conf["n_distinct"]),
    "alerts": int(conf["alerts"]), "failures": int(conf["failures"]),
    "tp": tp, "fp": fp, "tn": tn, "fn": fn,
    "precision": tp / (tp + fp) if tp + fp else None,
    "recall": tp / (tp + fn) if tp + fn else None,
    "f1": 2 * tp / (2 * tp + fp + fn) if tp else None,
    "accuracy": (tp + tn) / max(1, tp + fp + tn + fn),
    "first_event": conf["first_event"], "last_event": conf["last_event"],
    "latency_s_p50": float(conf["lat_p50"]), "latency_s_p95": float(conf["lat_p95"]),
    "latency_s_max": float(conf["lat_max"]),
    "batches": int(bstats["n"]), "rows_per_batch_p50": float(bstats["rows_p50"]),
    "rows_per_batch_max": int(bstats["rows_max"]),
    "batch_ms_p50": float(bstats["dur_p50"]), "batch_ms_p95": float(bstats["dur_p95"]),
    "batch_ms_max": int(bstats["dur_max"]),
    "raw_events": int(raw["n"]), "raw_distinct_udi": int(raw["n_distinct"]),
    "per_partition": {r["p"]: int(r["n"]) for r in parts},
    "modes": {r["mode"]: {"failures": int(r["n"]), "detected": int(r["detected"])} for r in modes},
}
with open(os.path.join(OUT, "stream_stats.json"), "w") as f:
    json.dump(stats, f, indent=2)
print(json.dumps(stats, indent=2))

groups = ""
for g in ("archive-consumer-group-b",):
    groups += sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-consumer-groups.sh",
                 "--bootstrap-server", BOOT, "--describe", "--group", g)
groups += "\n" + sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-consumer-groups.sh",
                    "--bootstrap-server", BOOT, "--list")
with open(os.path.join(OUT, "consumer_groups.txt"), "w") as f:
    f.write(groups)
with open(os.path.join(OUT, "topic_describe.txt"), "w") as f:
    f.write(sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server",
               BOOT, "--describe", "--topic", "machine-events"))
    f.write(sh("docker", "exec", "kafka-1", f"{KAFKA_BIN}/kafka-get-offsets.sh", "--bootstrap-server",
               BOOT, "--topic", "machine-events"))
print(groups)

"""
train_model.py - offline training of the machine-failure model (Spark MLlib).

  1. split the dataset into history (70 %) and stream (30 %)      prepare_data.py
  2. split history into train (80 %) and validation (20 %), stratified
  3. tune three candidate pipelines with 3-fold cross-validation on train
       - Logistic Regression, Random Forest, Gradient-Boosted Trees
     class imbalance (3.4 % failures) is handled with class weights
  4. pick the best model on validation AUC-PR and choose the decision
     threshold that maximises F1 on the validation set
  5. refit the winning pipeline on the full history
  6. evaluate once on the held-out test set (= the rows that will be streamed)
  7. save the fitted PipelineModel + metadata, write metrics to PostgreSQL

Run:  spark-submit train_model.py      (done automatically by docker compose)
"""
import csv
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone

from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

import common as C
import prepare_data

SEED = 42


def log(msg):
    print(f"[train {datetime.now():%H:%M:%S}] {msg}", flush=True)


# --------------------------------------------------------------------------
# metric helpers (computed on the driver - the sets are small)
# --------------------------------------------------------------------------
def confusion(pairs, thr):
    tp = fp = tn = fn = 0
    for p, y in pairs:
        pred = 1 if p >= thr else 0
        if pred == 1 and y == 1:
            tp += 1
        elif pred == 1 and y == 0:
            fp += 1
        elif pred == 0 and y == 0:
            tn += 1
        else:
            fn += 1
    return tp, fp, tn, fn


def scores(tp, fp, tn, fn):
    n = tp + fp + tn + fn
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"accuracy": (tp + tn) / n, "precision": precision,
            "recall": recall, "f1": f1,
            "tp": tp, "fp": fp, "tn": tn, "fn": fn}


def best_f1_threshold(pairs):
    """Threshold (between 0.05 and 0.95) that maximises F1."""
    best_t, best_f1 = 0.5, -1.0
    for i in range(5, 96):
        t = i / 100
        f1 = scores(*confusion(pairs, t))["f1"]
        if f1 > best_f1 + 1e-12:
            best_t, best_f1 = t, f1
    return best_t, best_f1


def with_prob(df):
    return df.withColumn("prob", vector_to_array("probability")[1])


def collect_pairs(pred_df):
    return [(r["prob"], int(r[C.LABEL])) for r in
            with_prob(pred_df).select("prob", C.LABEL).collect()]


def write_metrics_table(spark, metrics):
    """Publish the offline test metrics to PostgreSQL for the dashboard (best effort)."""
    t = metrics["test_at_threshold"]
    rows = [("selected_model", None, metrics["selected_model"]),
            ("threshold", float(metrics["threshold"]), None),
            ("test_auc_roc", float(metrics["test_auc_roc"]), None),
            ("test_auc_pr", float(metrics["test_auc_pr"]), None),
            ("test_accuracy", float(t["accuracy"]), None),
            ("test_precision", float(t["precision"]), None),
            ("test_recall", float(t["recall"]), None),
            ("test_f1", float(t["f1"]), None),
            ("baseline_accuracy", float(metrics["majority_baseline_accuracy"]), None)]
    try:
        (spark.createDataFrame(rows, "metric string, value double, text string")
         .withColumn("updated_at", F.current_timestamp())
         .write.mode("overwrite").option("truncate", "true")
         .jdbc(C.PG_URL, "model_metrics",
               properties={"user": C.PG_USER, "password": C.PG_PASSWORD,
                           "driver": "org.postgresql.Driver"}))
        log("model metrics written to PostgreSQL table model_metrics")
    except Exception as exc:  # the model itself is saved either way
        log(f"WARNING: could not write metrics to PostgreSQL: {exc}")


# --------------------------------------------------------------------------
def main():
    force = os.getenv("FORCE_RETRAIN", "0") == "1"
    prepare_data.main(C.DATA_DIR)

    if os.path.exists(C.META_PATH) and os.path.exists(C.MODEL_PATH) and not force:
        log(f"model already exists at {C.MODEL_PATH} - skipping training "
            "(set FORCE_RETRAIN=1 to retrain)")
        metrics_file = os.path.join(C.OUTPUT_DIR, "metrics.json")
        if os.path.exists(metrics_file):       # still publish the metrics for the dashboard
            spark = SparkSession.builder.appName("machine-failure-metrics").getOrCreate()
            with open(metrics_file) as f:
                write_metrics_table(spark, json.load(f))
            spark.stop()
        return

    t_start = time.time()
    spark = (SparkSession.builder.appName("machine-failure-training")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    csv_schema = StructType([f for f in C.EVENT_SCHEMA.fields if f.name != "event_time"])
    history = spark.read.csv(os.path.join(C.DATA_DIR, "history.csv"),
                             header=True, schema=csv_schema).cache()
    test = spark.read.csv(os.path.join(C.DATA_DIR, "stream.csv"),
                          header=True, schema=csv_schema).cache()

    n_hist, n_pos = history.count(), history.filter(F.col(C.LABEL) == 1).count()
    log(f"history rows={n_hist}, failures={n_pos} ({n_pos / n_hist:.2%}); test rows={test.count()}")

    # class weights:  w_c = N / (2 * N_c)
    w_pos, w_neg = n_hist / (2.0 * n_pos), n_hist / (2.0 * (n_hist - n_pos))
    log(f"class weights: failure={w_pos:.3f}, normal={w_neg:.3f}")

    def add_weight(df):
        return df.withColumn("weight", F.when(F.col(C.LABEL) == 1, F.lit(w_pos))
                             .otherwise(F.lit(w_neg)))

    history_w = add_weight(history)

    # stratified train / validation split of the history
    pos_tr, pos_va = history_w.filter(F.col(C.LABEL) == 1).randomSplit([0.8, 0.2], seed=SEED)
    neg_tr, neg_va = history_w.filter(F.col(C.LABEL) == 0).randomSplit([0.8, 0.2], seed=SEED)
    train, valid = pos_tr.union(neg_tr).cache(), pos_va.union(neg_va).cache()
    log(f"train rows={train.count()}, validation rows={valid.count()}")

    # ------------------------------------------------------------------ candidates
    lr = LogisticRegression(labelCol=C.LABEL, featuresCol="features",
                            weightCol="weight", maxIter=200)
    rf = RandomForestClassifier(labelCol=C.LABEL, featuresCol="features",
                                weightCol="weight", seed=SEED)
    gbt = GBTClassifier(labelCol=C.LABEL, featuresCol="features",
                        weightCol="weight", seed=SEED)

    candidates = [
        ("LogisticRegression", lr, ParamGridBuilder()
         .addGrid(lr.regParam, [0.0, 0.01, 0.1])
         .addGrid(lr.elasticNetParam, [0.0, 0.5]).build()),
        ("RandomForest", rf, ParamGridBuilder()
         .addGrid(rf.numTrees, [100, 200])
         .addGrid(rf.maxDepth, [8, 12]).build()),
        ("GBT", gbt, ParamGridBuilder()
         .addGrid(gbt.maxDepth, [3, 5])
         .addGrid(gbt.maxIter, [50, 100])
         .addGrid(gbt.stepSize, [0.1]).build()),
    ]

    ev_pr = BinaryClassificationEvaluator(labelCol=C.LABEL, rawPredictionCol="probability",
                                          metricName="areaUnderPR")
    ev_roc = BinaryClassificationEvaluator(labelCol=C.LABEL, rawPredictionCol="probability",
                                           metricName="areaUnderROC")

    comparison = []
    best = None
    for name, clf, grid in candidates:
        t0 = time.time()
        pipeline = C.build_pipeline(clf)
        cv = CrossValidator(estimator=pipeline, estimatorParamMaps=grid,
                            evaluator=ev_pr, numFolds=3, parallelism=3, seed=SEED)
        cv_model = cv.fit(train)
        best_idx = max(range(len(grid)), key=lambda i: cv_model.avgMetrics[i])
        best_params = {p.name: v for p, v in grid[best_idx].items()}

        val_pred = cv_model.bestModel.transform(valid).cache()
        val_pr, val_roc = ev_pr.evaluate(val_pred), ev_roc.evaluate(val_pred)
        pairs = collect_pairs(val_pred)
        thr, val_f1 = best_f1_threshold(pairs)
        val_scores = scores(*confusion(pairs, thr))
        secs = time.time() - t0
        row = {"model": name, "best_params": best_params,
               "cv_auc_pr": cv_model.avgMetrics[best_idx],
               "val_auc_pr": val_pr, "val_auc_roc": val_roc,
               "threshold": thr, "val_f1": val_f1,
               "val_precision": val_scores["precision"], "val_recall": val_scores["recall"],
               "train_seconds": secs}
        comparison.append(row)
        log(f"{name:<18} cvAUC-PR={row['cv_auc_pr']:.4f} valAUC-PR={val_pr:.4f} "
            f"valAUC-ROC={val_roc:.4f} thr={thr:.2f} valF1={val_f1:.4f} "
            f"params={best_params} ({secs:.0f}s)")
        if best is None or val_pr > best["row"]["val_auc_pr"]:
            best = {"row": row, "pipeline": pipeline, "params": grid[best_idx]}
        val_pred.unpersist()

    chosen = best["row"]
    log(f"selected model: {chosen['model']} (validation AUC-PR {chosen['val_auc_pr']:.4f}), "
        f"threshold {chosen['threshold']:.2f}")

    # ------------------------------------------------------------------ refit
    final_model = best["pipeline"].fit(history_w, params=best["params"])

    # ------------------------------------------------------------------ test
    test_pred = final_model.transform(test).cache()
    test_pr, test_roc = ev_pr.evaluate(test_pred), ev_roc.evaluate(test_pred)
    pairs = collect_pairs(test_pred)
    thr = chosen["threshold"]
    tuned = scores(*confusion(pairs, thr))
    default = scores(*confusion(pairs, 0.5))
    n_test, n_test_pos = len(pairs), sum(y for _, y in pairs)
    majority_acc = 1 - n_test_pos / n_test

    rows = (with_prob(test_pred)
            .select("udi", "product_id", "type", *C.NUMERIC_RAW, C.LABEL,
                    "twf", "hdf", "pwf", "osf", "rnf", "prob")
            .orderBy("udi").collect())
    mode_recall = {}
    for mode in ["twf", "hdf", "pwf", "osf", "rnf"]:
        hits = [r for r in rows if r[mode] == 1]
        caught = sum(1 for r in hits if r["prob"] >= thr)
        mode_recall[mode.upper()] = {"failures": len(hits), "detected": caught}

    log(f"TEST  AUC-ROC={test_roc:.4f}  AUC-PR={test_pr:.4f}")
    log(f"TEST  @thr={thr:.2f}: acc={tuned['accuracy']:.4f} prec={tuned['precision']:.4f} "
        f"rec={tuned['recall']:.4f} f1={tuned['f1']:.4f}  "
        f"TP={tuned['tp']} FP={tuned['fp']} TN={tuned['tn']} FN={tuned['fn']}")
    log(f"TEST  @thr=0.50: acc={default['accuracy']:.4f} prec={default['precision']:.4f} "
        f"rec={default['recall']:.4f} f1={default['f1']:.4f}")
    log(f"TEST  majority-class baseline accuracy={majority_acc:.4f}")
    log(f"TEST  detected per failure mode: {mode_recall}")

    # feature importance / coefficients of the final classifier
    clf_model = final_model.stages[-1]
    attrs = test_pred.schema["features_raw"].metadata.get("ml_attr", {}).get("attrs", {})
    names = [None] * sum(len(v) for v in attrs.values())
    for group in attrs.values():
        for a in group:
            names[a["idx"]] = a["name"]
    if not names or any(n is None for n in names):
        names = C.feature_names()
    names = [n.replace("_imp", "").replace("type_vec_", "type=") for n in names]
    if hasattr(clf_model, "featureImportances"):
        values = clf_model.featureImportances.toArray().tolist()
        importance_kind = "importance"
    else:
        values = clf_model.coefficients.toArray().tolist()
        importance_kind = "coefficient"
    importance = sorted(zip(names, values), key=lambda kv: -abs(kv[1]))

    # ------------------------------------------------------------------ save
    if os.path.exists(C.MODEL_PATH):
        shutil.rmtree(C.MODEL_PATH)
    final_model.write().overwrite().save(C.MODEL_PATH)

    meta = {
        "model": chosen["model"],
        "best_params": chosen["best_params"],
        "threshold": thr,
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "spark_version": spark.version,
        "history_rows": n_hist,
        "class_weights": {"failure": w_pos, "normal": w_neg},
        "features": names,
    }
    with open(C.META_PATH, "w") as f:
        json.dump(meta, f, indent=2)

    os.makedirs(C.OUTPUT_DIR, exist_ok=True)
    metrics = {
        "selected_model": chosen["model"], "threshold": thr,
        "test_rows": n_test, "test_failures": n_test_pos,
        "test_auc_roc": test_roc, "test_auc_pr": test_pr,
        "test_at_threshold": tuned, "test_at_0_5": default,
        "majority_baseline_accuracy": majority_acc,
        "failure_mode_detection": mode_recall,
        "comparison": comparison,
        "feature_" + importance_kind: importance,
        "training_seconds": time.time() - t_start,
    }
    with open(os.path.join(C.OUTPUT_DIR, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    with open(os.path.join(C.OUTPUT_DIR, "test_predictions.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["udi", "product_id", "type", *C.NUMERIC_RAW, C.LABEL,
                    "twf", "hdf", "pwf", "osf", "rnf", "prob", "prediction"])
        for r in rows:
            w.writerow([r["udi"], r["product_id"], r["type"], *[r[c] for c in C.NUMERIC_RAW],
                        r[C.LABEL], r["twf"], r["hdf"], r["pwf"], r["osf"], r["rnf"],
                        f"{r['prob']:.6f}", 1 if r["prob"] >= thr else 0])

    write_metrics_table(spark, metrics)

    log(f"model saved to {C.MODEL_PATH}; total time {time.time() - t_start:.0f}s")
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())

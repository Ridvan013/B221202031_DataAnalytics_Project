"""
build_dashboard.py - grafana/dashboards/machine_monitor.json dosyasını üretir (dashboard kodla tanımlı).

Grafana üretilen JSON'u açılışta otomatik yükler.
Yalnızca bir panel değişince yeniden çalıştırın:  python grafana/build_dashboard.py
"""
import json
import os

# Bütün panellerin kullandığı PostgreSQL veri kaynağı
DS = {"type": "grafana-postgresql-datasource", "uid": "pg-analytics"}
# Panel numarası sayacı
_next_id = [0]


# Her panele sıradaki benzersiz numarayı verir
def pid():
    _next_id[0] += 1
    return _next_id[0]


# Bir SQL sorgusunu Grafana'nın beklediği biçime çevirir
def target(sql, fmt="table", ref="A"):
    return {"refId": ref, "datasource": DS, "editorMode": "code",
            "format": fmt, "rawQuery": True, "rawSql": " ".join(sql.split())}


# Tek büyük sayı gösteren panel (örneğin "Failure alerts")
def stat(title, sql, x, y, w=4, h=4, unit="none", decimals=None, color="blue",
         thresholds=None, description="", field=None):
    # Renk eşiği verilmediyse tek renk kullan
    steps = thresholds or [{"color": color, "value": None}]
    defaults = {"unit": unit, "color": {"mode": "thresholds"},
                "thresholds": {"mode": "absolute", "steps": steps}}
    if decimals is not None:
        defaults["decimals"] = decimals
    # Panelin başlığı, yeri, sorgusu ve görünümü
    return {
        "id": pid(), "type": "stat", "title": title, "description": description,
        "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(sql)],
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": field or "",
                                      "values": False},
                    "colorMode": "value", "graphMode": "none", "justifyMode": "center",
                    "textMode": "value", "orientation": "auto", "wideLayout": True,
                    "showPercentChange": False},
    }


# Zaman grafiği (çizgi, nokta veya çubuk)
def timeseries(title, targets, x, y, w, h, unit="none", draw="line", overrides=None,
               description="", min_=None, max_=None, stack=False):
    # Çizim ayarları: kalınlık, dolgu, nokta boyutu
    custom = {"drawStyle": draw, "lineWidth": 2, "fillOpacity": 15 if draw != "points" else 0,
              "pointSize": 6 if draw == "points" else 4, "showPoints": "auto",
              "spanNulls": False, "axisPlacement": "auto",
              "stacking": {"mode": "normal" if stack else "none", "group": "A"},
              "barAlignment": 0, "gradientMode": "none"}
    defaults = {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"}}
    # İstenirse dikey eksenin alt ve üst sınırı sabitlenir
    if min_ is not None:
        defaults["min"] = min_
    if max_ is not None:
        defaults["max"] = max_
    return {
        "id": pid(), "type": "timeseries", "title": title, "description": description,
        "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": overrides or []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi", "sort": "none"}},
    }


# Bir seriye sabit renk (ve istenirse ek ayar) verir
def color_override(name, color, extra=None):
    props = [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]
    props += extra or []
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


# Çubuk grafik paneli
def barchart(title, sql, x, y, w, h, description="", overrides=None, stacking="none",
             orientation="auto", unit="none"):
    return {
        "id": pid(), "type": "barchart", "title": title, "description": description,
        "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(sql)],
        "fieldConfig": {"defaults": {"unit": unit, "color": {"mode": "palette-classic"},
                                     "custom": {"fillOpacity": 80, "lineWidth": 1}},
                        "overrides": overrides or []},
        "options": {"orientation": orientation, "stacking": stacking, "showValue": "auto",
                    "barWidth": 0.7, "groupWidth": 0.7, "xTickLabelRotation": 0,
                    "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi", "sort": "none"}},
    }


# Tablo paneli
def table(title, sql, x, y, w, h, description="", overrides=None):
    return {
        "id": pid(), "type": "table", "title": title, "description": description,
        "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(sql)],
        "fieldConfig": {"defaults": {"custom": {"align": "auto", "minWidth": 50,
                                                "cellOptions": {"type": "auto"}}},
                        "overrides": overrides or []},
        "options": {"showHeader": True, "cellHeight": "sm",
                    "footer": {"show": False, "reducer": ["sum"], "fields": ""}},
    }


# Seçilen zaman aralığını SQL'e ekleyen Grafana ifadesi
TF = "$__timeFilter(event_time)"
# Panellerde kullanılan renkler
GREEN, RED, ORANGE, BLUE, PURPLE = "green", "red", "orange", "blue", "purple"

# Bütün paneller. Yer: x, y (24 sütunluk ızgara); boyut: genişlik, yükseklik.
panels = [
    # ---------------------------------------------------------------- 1. sıra: canlı akış
    stat("Readings processed", f"SELECT count(*) AS value FROM predictions WHERE {TF}",  # <<<<<< ADIM 10: GRAFANA PANELLERİ
         0, 0, description="Machine readings scored by Spark in the selected time range"),
    stat("Readings / min", "SELECT count(*) AS value FROM predictions "
         "WHERE event_time > $__timeTo()::timestamptz - interval '60 seconds' "
         "AND event_time <= $__timeTo()::timestamptz", 4, 0,
         description="Throughput of the stream during the last 60 seconds"),
    stat("Failure alerts", f"SELECT coalesce(sum(prediction),0) AS value FROM predictions WHERE {TF}",
         8, 0, color=RED, description="Readings with P(failure) >= tuned threshold"),
    stat("Alert rate", f"SELECT avg(prediction) AS value FROM predictions WHERE {TF}",
         12, 0, unit="percentunit", decimals=2, color=ORANGE),
    stat("Live recall", "SELECT sum(prediction*actual_failure)::float / nullif(sum(actual_failure),0) "
         f"AS value FROM predictions WHERE {TF}", 16, 0, unit="percentunit", decimals=1,
         thresholds=[{"color": RED, "value": None}, {"color": ORANGE, "value": 0.6},
                     {"color": GREEN, "value": 0.8}],
         description="Share of real failures that raised an alert (labels arrive with the stream)"),
    stat("Live precision", "SELECT sum(prediction*actual_failure)::float / nullif(sum(prediction),0) "
         f"AS value FROM predictions WHERE {TF}", 20, 0, unit="percentunit", decimals=1,
         thresholds=[{"color": RED, "value": None}, {"color": ORANGE, "value": 0.5},
                     {"color": GREEN, "value": 0.7}],
         description="Share of alerts that were real failures"),
    # ---------------------------------------------------------------- 2. sıra: sistem ve model
    # Gönderimden Spark'ın işlemesine kadar geçen sürenin ortancası
    stat("Median latency", "SELECT percentile_cont(0.5) WITHIN GROUP "
         "(ORDER BY extract(epoch FROM processed_at - event_time)) AS value "
         f"FROM predictions WHERE {TF}", 0, 4, unit="s", decimals=2, color=PURPLE,
         description="Producer send time -> prediction stored in PostgreSQL (includes the 5 s trigger)"),
    # Bir veri grubunun yazılma süresinin ortancası
    stat("Batch time (median)", "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms) "
         "AS value FROM batch_metrics "
         "WHERE $__timeFilter(finished_at)", 4, 4, unit="ms", decimals=1, color=PURPLE,
         description="Median time Spark needs to score and store one micro-batch"),
    # Arşiv servisinin sakladığı ham mesaj sayısı
    stat("Raw events archived", "SELECT count(*) AS value FROM raw_events "
         "WHERE $__timeFilter(archived_at)", 8, 4, color=BLUE,
         description="Messages stored by the archive consumer (consumer group B)"),
    # Kullanılan modelin adı (GBT)
    stat("Deployed model", "SELECT text AS value FROM model_metrics WHERE metric='selected_model'",
         12, 4, color=BLUE, field="/^value$/", description="Model chosen by validation AUC-PR"),
    # Offline test puanları: canlı sonuçlarla karşılaştırmak için
    stat("Offline test AUC-PR", "SELECT value FROM model_metrics WHERE metric='test_auc_pr'",
         16, 4, decimals=3, color=GREEN, description="Measured once on the held-out test set"),
    stat("Offline test recall", "SELECT value FROM model_metrics WHERE metric='test_recall'",
         20, 4, unit="percentunit", decimals=1, color=GREEN,
         description="Expected recall; compare with the live recall above"),
    # ---------------------------------------------------------------- 3. sıra: zaman grafikleri
    # 30 saniyelik aralıklarla ölçüm ve alarm sayısı
    timeseries("Readings and failure alerts per 30 s",
               [target("SELECT $__timeGroupAlias(event_time, '30s'), count(*) AS readings, "
                       f"sum(prediction) AS alerts FROM predictions WHERE {TF} GROUP BY 1 ORDER BY 1",
                       fmt="time_series")],
               0, 8, 12, 8, draw="bars",
               overrides=[color_override("readings", BLUE),
                          color_override("alerts", RED,
                                         [{"id": "custom.axisPlacement", "value": "right"},
                                          {"id": "custom.drawStyle", "value": "line"},
                                          {"id": "custom.showPoints", "value": "always"},
                                          {"id": "custom.fillOpacity", "value": 0}])]),
    # Her ölçümün arıza skoru ve kesikli çizgiyle alarm eşiği
    timeseries("Failure probability of every reading",
               [target(f"SELECT event_time AS time, failure_prob AS \"P(failure)\" FROM predictions "
                       f"WHERE {TF} ORDER BY 1", fmt="time_series"),
                target("SELECT t AS time, (SELECT value FROM model_metrics WHERE metric='threshold') "
                       "AS \"alert threshold\" FROM (VALUES ($__timeFrom()::timestamptz), "
                       "($__timeTo()::timestamptz)) AS v(t)", fmt="time_series", ref="B")],
               12, 8, 12, 8, draw="points", min_=0, max_=1,
               overrides=[color_override("P(failure)", BLUE),
                          color_override("alert threshold", RED,
                                         [{"id": "custom.drawStyle", "value": "line"},
                                          {"id": "custom.lineStyle",
                                           "value": {"fill": "dash", "dash": [10, 10]}},
                                          {"id": "custom.showPoints", "value": "never"}])]),
    # ---------------------------------------------------------------- 4. sıra: sensörler ve doğruluk
    # Sensör değerlerinin 10 saniyelik ortalaması
    timeseries("Sensor readings (10 s average)",
               [target("SELECT $__timeGroupAlias(event_time, '10s'), avg(torque_nm) AS \"torque [Nm]\", "
                       "avg(temp_diff_k) * 10 AS \"process-air temp. diff x10 [K]\", "
                       "avg(rot_speed_rpm) AS \"rotational speed [rpm]\" "
                       f"FROM predictions WHERE {TF} GROUP BY 1 ORDER BY 1", fmt="time_series")],
               0, 16, 12, 8,
               overrides=[color_override("rotational speed [rpm]", PURPLE,
                                         [{"id": "custom.axisPlacement", "value": "right"},
                                          {"id": "unit", "value": "rotrpm"}]),
                          color_override("torque [Nm]", ORANGE),
                          color_override("process-air temp. diff x10 [K]", GREEN)]),
    # Arıza türüne göre yakalanan ve kaçırılan arızalar
    barchart("Real failures: detected vs missed, by mode",
             "SELECT m AS mode, sum(prediction) AS detected, sum(1 - prediction) AS missed "
             "FROM predictions, unnest(string_to_array(failure_mode, ',')) AS m "
             f"WHERE actual_failure = 1 AND {TF} GROUP BY 1 ORDER BY 1",
             12, 16, 6, 8, stacking="normal",
             overrides=[color_override("detected", GREEN), color_override("missed", RED)],
             description="Ground-truth failure modes of the real failures (a failure with two modes counts in both)"),
    table("Live confusion matrix",
          "SELECT CASE actual_failure WHEN 1 THEN 'failure' ELSE 'normal' END "
          "AS \"actual\", sum(prediction) AS \"pred. failure\", sum(1 - prediction) AS "
          f"\"pred. normal\" FROM predictions WHERE {TF} GROUP BY actual_failure "
          "ORDER BY actual_failure DESC", 18, 16, 6, 8,
          description="Counts of the streamed readings in the selected time range"),
    # ---------------------------------------------------------------- row 5: alerts + spark
    table("Latest failure alerts",
          "SELECT event_time AS \"time\", product_id AS \"product\", type, "
          "round(torque_nm::numeric,1) AS \"torque\", round(rot_speed_rpm::numeric) AS \"rpm\", "
          "round(tool_wear_min::numeric) AS \"tool wear\", round(temp_diff_k::numeric,1) AS \"dT [K]\", "
          "round(failure_prob::numeric,3) AS \"P(failure)\", "
          "CASE WHEN actual_failure = 1 THEN failure_mode ELSE 'false alarm' END AS outcome "
          f"FROM predictions WHERE prediction = 1 AND {TF} ORDER BY event_time DESC LIMIT 15",
          0, 24, 14, 9,
          overrides=[{"matcher": {"id": "byName", "options": "time"},
                      "properties": [{"id": "unit", "value": "time:HH:mm:ss"},
                                     {"id": "custom.width", "value": 90}]},
                     {"matcher": {"id": "byName", "options": "type"},
                      "properties": [{"id": "custom.width", "value": 55}]},
                     {"matcher": {"id": "byName", "options": "P(failure)"},
                      "properties": [{"id": "custom.cellOptions",
                                      "value": {"type": "color-background", "mode": "gradient"}},
                                     {"id": "color", "value": {"mode": "continuous-YlRd"}},
                                     {"id": "min", "value": 0}, {"id": "max", "value": 1}]},
                     {"matcher": {"id": "byName", "options": "outcome"},
                      "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                     {"id": "mappings", "value": [
                                         {"type": "value", "options": {
                                             "false alarm": {"color": "orange", "index": 0}}},
                                         {"type": "regex", "options": {
                                             "pattern": "^(?!false alarm).*$",
                                             "result": {"color": "green", "index": 1}}}]}]}]),
    # Her Spark grubundaki satır sayısı ve işlem süresi
    timeseries("Spark micro-batches",
               [target("SELECT finished_at AS time, num_rows AS \"rows per batch\", "
                       "duration_ms AS \"processing time [ms]\" FROM batch_metrics "
                       "WHERE $__timeFilter(finished_at) ORDER BY 1", fmt="time_series")],
               14, 24, 10, 9,
               overrides=[color_override("rows per batch", BLUE,
                                         [{"id": "custom.drawStyle", "value": "bars"}]),
                          color_override("processing time [ms]", PURPLE,
                                         [{"id": "custom.axisPlacement", "value": "right"},
                                          {"id": "unit", "value": "ms"}])]),
    # ---------------------------------------------------------------- 6. sıra: dağılımlar
    # Ölçümlerin 3 Kafka bölümüne dağılımı
    barchart("Readings per Kafka partition",
             f"SELECT 'P' || kafka_partition AS partition, count(*) AS readings FROM predictions "
             f"WHERE {TF} GROUP BY kafka_partition ORDER BY kafka_partition",
             0, 33, 8, 7, overrides=[color_override("readings", BLUE)],
             description="Messages are keyed by product id and spread over 3 partitions"),
    # Ürün tipine göre alarm oranı ve gerçek arıza oranı
    barchart("Alert rate by product type",
             "SELECT type, avg(prediction) AS \"alert rate\", avg(actual_failure) AS \"failure rate\" "
             f"FROM predictions WHERE {TF} GROUP BY type ORDER BY type",
             8, 33, 8, 7, unit="percentunit",
             overrides=[color_override("alert rate", ORANGE), color_override("failure rate", RED)]),
    # Her gruptaki ortalama uçtan uca gecikme
    timeseries("End-to-end latency per batch",
               [target("SELECT finished_at AS time, avg_latency_ms / 1000.0 AS \"avg latency [s]\" "
                       "FROM batch_metrics WHERE $__timeFilter(finished_at) ORDER BY 1",
                       fmt="time_series")],
               16, 33, 8, 7, unit="s", min_=0,
               overrides=[color_override("avg latency [s]", PURPLE)]),
]

dashboard = {
    "uid": "ai4i-machine-monitor",
    "title": "AI4I Machine Failure Monitor",
    "description": "Live predictive-maintenance dashboard: Kafka -> Spark MLlib -> PostgreSQL",
    "tags": ["kafka", "spark", "mllib", "streaming"],
    "timezone": "browser",
    "editable": False,
    "graphTooltip": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m"]},
    # Grafana dosya biçimi sürümü ve panellerin listesi
    "schemaVersion": 39,
    "version": 1,
    "panels": panels,
    "templating": {"list": []},
    "annotations": {"list": []},
}

# Sonucu Grafana'nın okuduğu JSON dosyasına yaz
out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards", "machine_monitor.json")
with open(out, "w", encoding="utf-8") as f:
    json.dump(dashboard, f, indent=2)
print(f"wrote {out} with {len(panels)} panels")

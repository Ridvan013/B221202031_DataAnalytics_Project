# Real-Time Predictive Maintenance with Kafka, Spark MLlib and Grafana

Semester project – Data Analytics · Student no. B221202031

Machine readings from the **AI4I 2020 Predictive Maintenance** dataset are replayed as a live
stream. Every reading travels through a 3-broker **Apache Kafka** cluster to **Spark Structured
Streaming**, where a fitted **MLlib pipeline** estimates the probability that the machine is
failing. Predictions are stored in **PostgreSQL** and shown on a live **Grafana** dashboard.
A second, independent consumer group archives every raw event.

```
data/stream.csv ─► producer ─► Kafka "machine-events" (3 partitions, RF 2, KRaft, 3 brokers)
                                   │                          │
                       consumer group A                consumer group B
                                   ▼                          ▼
                 Spark Structured Streaming          archive consumer (Python)
                 parse JSON → MLlib PipelineModel           │
                 → foreachBatch upsert                      ▼
                                   ▼                 PostgreSQL raw_events
                       PostgreSQL predictions, batch_metrics
                                   ▼
                       Grafana dashboard (refresh 5 s)
```

## Requirements

* Docker Desktop (Compose v2) with **≥ 6 GB RAM** assigned to Docker
* Free ports: 3000 (Grafana), 4040 (Spark UI), 5432 (PostgreSQL), 9092 / 9094 / 9096 (Kafka)
* Internet access for the first build (images and the Spark Kafka/JDBC jars)

## Run

```bash
docker compose up -d --build
```

That single command

1. starts the Kafka cluster (3 combined broker/controller nodes, KRaft – no ZooKeeper),
   creates topic `machine-events` (3 partitions, replication factor 2) and PostgreSQL,
2. runs the **trainer**: splits the data, tunes and compares 3 models, saves the best pipeline to
   `models/` and the evaluation to `output/metrics.json`. The fitted model is shipped in this archive,
   so on a normal start training is **skipped** and only the test metrics are published to PostgreSQL;
   a full retrain (`FORCE_RETRAIN=1`, see below) took about 28 min on the test laptop,
3. starts the **Spark streaming job**, the **archive consumer** and **Grafana**; the **producer** starts
   automatically as soon as the streaming query is running (health check), about 3–4 min after `up`.

| What | Where |
|---|---|
| Live dashboard | <http://localhost:3000> (opens directly, no login; admin / admin for editing) |
| Spark UI – Structured Streaming tab | <http://localhost:4040/StreamingQuery/> |
| Predictions printed per micro-batch | `docker compose logs -f spark-streaming` |
| Producer progress | `docker compose logs -f producer` |
| Training log and test metrics | `docker compose logs trainer`, `output/metrics.json` |

The producer sends 2 readings per second, so the 3 000-row stream lasts about 25 minutes.
Change the rate with an environment variable, e.g. `MESSAGES_PER_SECOND=5 docker compose up -d`.

Useful commands

```bash
docker compose ps                                     # service status
docker exec -it postgres psql -U spark -d analytics -c "SELECT count(*), sum(prediction) FROM predictions;"
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic machine-events
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group archive-consumer-group-b
docker compose run --rm -e FORCE_RETRAIN=1 trainer    # retrain the model
docker compose up -d --force-recreate producer        # replay the stream again
docker compose down -v                                # stop and remove all data
```

## Project layout

| Path | Content |
|---|---|
| `docker-compose.yml` | all services: kafka-1..3, kafka-init, postgres, trainer, spark-streaming, producer, archiver, grafana |
| `data/ai4i2020.csv` | original dataset (UCI ML Repository, id 601, CC BY 4.0) |
| `spark/prepare_data.py` | stratified 70 / 30 split into `history.csv` (training) and `stream.csv` (stream + test set) |
| `spark/common.py` | message schema and the pre-processing stages shared by training and streaming |
| `spark/train_model.py` | MLlib training: cross-validation of LR / RF / GBT, threshold tuning, test evaluation |
| `spark/stream_predict.py` | Structured Streaming job: Kafka → model → PostgreSQL (`foreachBatch`) |
| `producer/producer.py` | Kafka producer (idempotent, `acks=all`), one JSON message per row |
| `archiver/archive_consumer.py` | consumer group B: stores raw events in PostgreSQL |
| `postgres/init.sql` | results-store schema |
| `grafana/` | provisioned data source and dashboard (`build_dashboard.py` generates the JSON) |
| `models/`, `output/` | created by the trainer: fitted pipeline, metadata, metrics, test predictions |

## Dataset

S. Matzka, *AI4I 2020 Predictive Maintenance Dataset*, UCI Machine Learning Repository, 2020.
<https://doi.org/10.24432/C5HS5C> – 10 000 rows, 14 columns, 339 failures (3.39 %).
Also on Kaggle: <https://www.kaggle.com/datasets/stephanmatzka/predictive-maintenance-dataset-ai4i-2020>.

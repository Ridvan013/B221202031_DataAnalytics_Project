"""
common.py - definitions shared by the training job and the streaming job.

Keeping the schema and the pre-processing in one place guarantees that the
history (training) data and the streaming data are treated identically.
"""
import os

from pyspark.ml import Pipeline
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer,
                                StandardScaler, StringIndexer, VectorAssembler)
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

# --------------------------------------------------------------------------
# configuration (overridable through environment variables)
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/analytics")
PG_USER = os.getenv("PG_USER", "spark")
PG_PASSWORD = os.getenv("PG_PASSWORD", "spark")
DATA_DIR = os.getenv("DATA_DIR", "/data")
MODEL_DIR = os.getenv("MODEL_DIR", "/models")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/output")

MODEL_PATH = os.path.join(MODEL_DIR, "failure_pipeline")
META_PATH = os.path.join(MODEL_DIR, "model_meta.json")

LABEL = "machine_failure"

# raw sensor columns sent by the producer
NUMERIC_RAW = ["air_temp_k", "process_temp_k", "rot_speed_rpm",
               "torque_nm", "tool_wear_min"]
# engineered, physically motivated features (see documentation, section 4)
ENGINEERED = ["temp_diff_k", "power_w", "strain_nm_min"]
NUMERIC_ALL = NUMERIC_RAW + ENGINEERED
CATEGORICAL = "type"

# schema of one Kafka message (JSON). Failure-mode flags are carried only for
# the dashboard / evaluation - they are NOT used as model features (leakage).
EVENT_SCHEMA = StructType([
    StructField("udi", IntegerType()),
    StructField("product_id", StringType()),
    StructField("type", StringType()),
    StructField("air_temp_k", DoubleType()),
    StructField("process_temp_k", DoubleType()),
    StructField("rot_speed_rpm", DoubleType()),
    StructField("torque_nm", DoubleType()),
    StructField("tool_wear_min", DoubleType()),
    StructField("machine_failure", IntegerType()),
    StructField("twf", IntegerType()),
    StructField("hdf", IntegerType()),
    StructField("pwf", IntegerType()),
    StructField("osf", IntegerType()),
    StructField("rnf", IntegerType()),
    StructField("event_time", StringType()),
])


def preprocessing_stages():
    """Pre-processing stages that are put *inside* the ML pipeline."""
    feature_sql = SQLTransformer(statement=f"""
        SELECT *,
               process_temp_k - air_temp_k                  AS temp_diff_k,
               torque_nm * rot_speed_rpm * 2 * PI() / 60    AS power_w,
               tool_wear_min * torque_nm                    AS strain_nm_min
        FROM __THIS__
    """)
    imputer = Imputer(strategy="median",
                      inputCols=NUMERIC_ALL,
                      outputCols=[c + "_imp" for c in NUMERIC_ALL])
    indexer = StringIndexer(inputCol=CATEGORICAL, outputCol="type_idx",
                            handleInvalid="keep", stringOrderType="alphabetAsc")
    encoder = OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"],
                            handleInvalid="keep")
    assembler = VectorAssembler(inputCols=[c + "_imp" for c in NUMERIC_ALL] + ["type_vec"],
                                outputCol="features_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)
    return [feature_sql, imputer, indexer, encoder, assembler, scaler]


def feature_names():
    """Names of the entries of the assembled feature vector (for importances)."""
    # alphabetAsc order of the indexer -> H, L, M, plus the "__unknown" index that
    # StringIndexer(handleInvalid="keep") reserves for unseen types -> 4 one-hot slots.
    return NUMERIC_ALL + ["type=H", "type=L", "type=M", "type=__unknown"]


def build_pipeline(classifier):
    return Pipeline(stages=preprocessing_stages() + [classifier])

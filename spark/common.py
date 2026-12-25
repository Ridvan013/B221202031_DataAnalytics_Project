"""
common.py - eğitim ve canlı tahmin kodlarının ortak kullandığı tanımlar.

Mesaj şeması ve ön işleme tek yerde durur. Böylece geçmiş (eğitim) verisi ile
canlı akış verisi birebir aynı işlemlerden geçer.
"""
import os

# Pipeline: ön işleme adımlarını ve modeli tek zincirde birleştirir
from pyspark.ml import Pipeline
# Ön işlemede kullanılan hazır Spark MLlib dönüşümleri
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer,
                                StandardScaler, StringIndexer, VectorAssembler)
# Kafka mesajının sütun tiplerini tanımlamak için
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

# --------------------------------------------------------------------------
# ayarlar (ortam değişkeniyle değiştirilebilir, verilmezse ikinci değer kullanılır)
# --------------------------------------------------------------------------
# Kafka sunucularının adresleri (3 broker)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
# Mesajların okunduğu Kafka konusu (topic)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
# PostgreSQL bağlantı adresi, kullanıcısı ve şifresi
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/analytics")
PG_USER = os.getenv("PG_USER", "spark")
PG_PASSWORD = os.getenv("PG_PASSWORD", "spark")
# Klasörler: veri, kayıtlı model ve sonuç dosyaları
DATA_DIR = os.getenv("DATA_DIR", "/data")
MODEL_DIR = os.getenv("MODEL_DIR", "/models")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/output")

# Eğitilen modelin kaydedildiği klasör
MODEL_PATH = os.path.join(MODEL_DIR, "failure_pipeline")
# Eşik, eğitim tarihi gibi model bilgilerinin durduğu dosya
META_PATH = os.path.join(MODEL_DIR, "model_meta.json")

# Tahmin edilecek hedef sütun: 1 = arıza, 0 = normal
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
# Aşağıdaki şema: gelen JSON'daki her alanın adı ve tipi
EVENT_SCHEMA = StructType([
    # Ölçümün benzersiz numarası
    StructField("udi", IntegerType()),
    # Ürün kimliği (Kafka'da mesaj anahtarı) ve ürün tipi (L / M / H)
    StructField("product_id", StringType()),
    StructField("type", StringType()),
    # Sensör ölçümleri: sıcaklıklar, devir, tork, takım aşınması
    StructField("air_temp_k", DoubleType()),
    StructField("process_temp_k", DoubleType()),
    StructField("rot_speed_rpm", DoubleType()),
    StructField("torque_nm", DoubleType()),
    StructField("tool_wear_min", DoubleType()),
    # Gerçek arıza etiketi: yalnızca eğitimde hedef ve sonuç kontrolü için
    StructField("machine_failure", IntegerType()),
    # Arıza türleri: takım aşınması, ısı, güç, aşırı zorlanma, rastgele
    StructField("twf", IntegerType()),
    StructField("hdf", IntegerType()),
    StructField("pwf", IntegerType()),
    StructField("osf", IntegerType()),
    StructField("rnf", IntegerType()),
    # Producer'ın mesajı gönderdiği zaman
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
    """Model girdilerinin adları (özellik önemini yazdırırken kullanılır)."""
    # Tip göstergeleri alfabetik sırada: H, L, M. Sondaki "__unknown" yeri,
    # eğitimde hiç görülmemiş bir ürün tipi gelirse kullanılır (toplam 4 gösterge).
    return NUMERIC_ALL + ["type=H", "type=L", "type=M", "type=__unknown"]


# Ön işleme + model = tek Pipeline. Eğitim kodu her aday model için bunu çağırır.
def build_pipeline(classifier):
    # Önce ön işleme adımları, en sonda sınıflandırıcı çalışır
    return Pipeline(stages=preprocessing_stages() + [classifier])

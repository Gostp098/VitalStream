
import os
import yaml
import pandas as pd

from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    avg,
    min as spark_min,
    max as spark_max,
    count,
    first,
    when,
    lit,
    explode,
    array,
    struct,
    to_json
)


# ============================================================
# 1. CONFIGURATION
# ============================================================

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "vitalstream")

CHK = os.getenv("CHECKPOINT_DIR", "/tmp/chk")

WATERMARK = os.getenv("WATERMARK", "30 seconds")

CONFIG_PATH = os.getenv(
    "THRESHOLDS_FILE",
    "/app/config/thresholds.yaml"
)


# ============================================================
# 2. CHARGEMENT ET VALIDATION DES SEUILS YAML
# ============================================================

def load_thresholds():

    if not os.path.exists(CONFIG_PATH):
        raise FileNotFoundError(
            f"Fichier de seuils introuvable : {CONFIG_PATH}"
        )

    with open(CONFIG_PATH, "r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict) or not config:
        raise ValueError("Configuration YAML vide ou invalide")

    thresholds = {}

    for metric, values in config.items():

        if not isinstance(values, dict):
            raise ValueError(
                f"Configuration invalide pour {metric}"
            )

        warning = values.get("warning", {})
        critical = values.get("critical", {})

        if not isinstance(warning, dict):
            raise ValueError(
                f"Seuils warning invalides pour {metric}"
            )

        if not isinstance(critical, dict):
            raise ValueError(
                f"Seuils critical invalides pour {metric}"
            )

        thresholds[metric] = {}

        for level, source in [
            ("w_hi", warning.get("high")),
            ("w_lo", warning.get("low")),
            ("c_hi", critical.get("high")),
            ("c_lo", critical.get("low"))
        ]:

            if source is not None:
                if not isinstance(source, (int, float)):
                    raise ValueError(
                        f"Seuil {level} invalide pour {metric}"
                    )

                thresholds[metric][level] = float(source)

    return thresholds


THRESHOLDS = load_thresholds()


# ============================================================
# 3. PLAGES DE VALIDATION PHYSIOLOGIQUE
# ============================================================

PLAUSIBLE = {
    "heart_rate": (20, 250),
    "spo2": (50, 100),
    "temperature": (30, 45),
    "bp_sys": (50, 260),
    "bp_dia": (30, 160),
    "resp_rate": (4, 60)
}


# ============================================================
# 4. SCHÉMA DES ÉVÉNEMENTS
# ============================================================

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("patient_id", T.StringType(), True),
    T.StructField("device_id", T.StringType(), True),
    T.StructField("ts", T.StringType(), True),

    T.StructField("heart_rate", T.IntegerType(), True),
    T.StructField("spo2", T.DoubleType(), True),
    T.StructField("temperature", T.DoubleType(), True),

    T.StructField("bp_sys", T.IntegerType(), True),
    T.StructField("bp_dia", T.IntegerType(), True),

    T.StructField("resp_rate", T.IntegerType(), True),

    T.StructField("ward", T.StringType(), True),
    T.StructField("battery", T.IntegerType(), True),
    T.StructField("scenario", T.StringType(), True)
])


# ============================================================
# 5. INITIALISATION SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("VitalStream-Streaming")
    .getOrCreate()
)


class QueryProgressLogger(StreamingQueryListener):
    """Emit per-query rates, watermark and sink timing for operations."""

    def onQueryStarted(self, event):
        print(
            f"[STREAM_QUERY_STARTED] name={event.name} id={event.id}",
            flush=True
        )

    def onQueryProgress(self, event):
        print(f"[STREAM_PROGRESS] {event.progress.json}", flush=True)

    def onQueryTerminated(self, event):
        print(
            f"[STREAM_QUERY_TERMINATED] id={event.id} exception={event.exception}",
            flush=True
        )

    def onQueryIdle(self, event):
        pass


spark.streams.addListener(QueryProgressLogger())

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 6. CONNEXION MONGODB
# ============================================================

def mongo_sink(collection, key_fields):
    """
    Écrit les données dans MongoDB avec UpdateOne et upsert.

    Les champs key_fields constituent la clé naturelle.
    L'upsert permet d'éviter les insertions répétées
    pour une même clé.
    """

    def _write(batch_df, batch_id):

        from pymongo import MongoClient, UpdateOne

        def write_partition(rows):

            client = None
            operations = []

            try:

                for row in rows:

                    if client is None:
                        client = MongoClient(MONGO_URI)

                    document = row.asDict(recursive=True)

                    operations.append(
                        UpdateOne(
                            {
                                key: document[key]
                                for key in key_fields
                            },
                            {
                                "$set": document
                            },
                            upsert=True
                        )
                    )

                    if len(operations) >= 500:

                        client[MONGO_DB][collection].bulk_write(
                            operations,
                            ordered=False
                        )

                        operations = []

                if operations:

                    client[MONGO_DB][collection].bulk_write(
                        operations,
                        ordered=False
                    )

            finally:

                if client is not None:
                    client.close()

        batch_df.foreachPartition(write_partition)

    return _write


# ============================================================
# 7. SORTIE KAFKA
# ============================================================

def to_kafka(df, topic, key_col, name):
    """
    Envoie un DataFrame vers un topic Kafka.

    Chaque requête utilise son propre checkpoint.
    """

    kafka_df = df.select(
        F.col(key_col).cast("string").alias("key"),
        to_json(
            struct(*[F.col(c) for c in df.columns])
        ).alias("value")
    )

    return (
        kafka_df.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", topic)
        .option("queryName", name)
        .option("checkpointLocation", f"{CHK}/{name}")
        .outputMode("append")
        .trigger(processingTime="5 seconds")
        .start()
    )


# ============================================================
# 8. LECTURE DU TOPIC KAFKA RAW
# ============================================================

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "vitals.raw")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)


# ============================================================
# 9. PARSING DES ÉVÉNEMENTS JSON
# ============================================================

parsed = raw.select(
    col("value").cast("string").alias("json")
).withColumn(
    "v",
    from_json(col("json"), SCHEMA)
)


# ============================================================
# 10. VALIDATION DES DONNÉES
# ============================================================

required_text_fields = ["event_id", "patient_id", "device_id", "ts", "ward"]
required_fields_valid = reduce(
    lambda left, right: left & right,
    [F.length(F.trim(col(f"v.{field}"))) > 0 for field in required_text_fields]
    + [col(f"v.{field}").isNotNull() for field in [
        "heart_rate", "spo2", "temperature", "bp_sys", "bp_dia",
        "resp_rate", "battery", "scenario"
    ]]
)
timestamp_valid = to_timestamp(col("v.ts")).isNotNull()
measurements_valid = reduce(
    lambda left, right: left & right,
    [col(f"v.{metric}").between(low, high) for metric, (low, high) in PLAUSIBLE.items()]
    + [col("v.battery").between(0, 100)]
)
scenario_valid = col("v.scenario").isin(
    "normal", "synthetic_anomaly", "simulated_sensor_error"
)
bp_order_valid = col("v.bp_dia") < col("v.bp_sys")

dlq_reason = (
    when(col("v").isNull(), lit("invalid_json_or_event"))
    .when(~F.coalesce(required_fields_valid, F.lit(False)), lit("missing_or_invalid_required_field"))
    .when(~F.coalesce(timestamp_valid, F.lit(False)), lit("invalid_timestamp"))
    .when(~F.coalesce(measurements_valid, F.lit(False)), lit("measurement_out_of_range"))
    .when(~F.coalesce(bp_order_valid, F.lit(False)), lit("invalid_blood_pressure_order"))
    .when(~F.coalesce(scenario_valid, F.lit(False)), lit("invalid_scenario"))
)

validated = parsed.withColumn("dlq_reason", dlq_reason).withColumn(
    "is_valid", col("dlq_reason").isNull()
)


# ============================================================
# 11. DEAD LETTER QUEUE (DLQ)
# ============================================================

dlq = (
    validated
    .filter(~col("is_valid"))
    .select(
        to_json(struct(
            col("json").alias("event"),
            col("dlq_reason").alias("reason")
        )).alias("value")
    )
)

q_dlq = (
    dlq.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("topic", "vitals.dlq")
    .option("queryName", "dlq")
    .option("checkpointLocation", f"{CHK}/dlq")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)


# ============================================================
# 12. DONNÉES VALIDÉES
# ============================================================

clean = (
    validated
    .filter(col("is_valid"))
    .select("v.*")
    .withColumn(
        "ts_event",
        to_timestamp(col("ts"))
    )
    .withWatermark("ts_event", WATERMARK)
    .dropDuplicatesWithinWatermark(["event_id"])
)


# ============================================================
# 13. AGRÉGATIONS TEMPORELLES
# ============================================================

def build_agg(df, window_size, slide_duration, name):

    aggregated = (
        df.groupBy(
            window(
                col("ts_event"),
                window_size,
                slide_duration
            ),
            col("patient_id")
        )
        .agg(
            avg("heart_rate").alias("avg_heart_rate"),
            spark_min("heart_rate").alias("min_heart_rate"),
            spark_max("heart_rate").alias("max_heart_rate"),

            avg("spo2").alias("avg_spo2"),
            spark_min("spo2").alias("min_spo2"),
            spark_max("spo2").alias("max_spo2"),

            avg("temperature").alias("avg_temperature"),
            spark_min("temperature").alias("min_temperature"),
            spark_max("temperature").alias("max_temperature"),

            avg("bp_sys").alias("avg_bp_sys"),
            avg("bp_dia").alias("avg_bp_dia"),

            avg("resp_rate").alias("avg_resp_rate"),

            count("*").alias("event_count"),

            first("ward", ignorenulls=True).alias("ward")
        )
    )

    result = aggregated.select(
        col("patient_id"),

        F.date_format(
            col("window.start"),
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("window_start"),

        F.date_format(
            col("window.end"),
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("window_end"),

        lit(name).alias("window_size"),

        col("avg_heart_rate"),
        col("min_heart_rate"),
        col("max_heart_rate"),

        col("avg_spo2"),
        col("min_spo2"),
        col("max_spo2"),

        col("avg_temperature"),
        col("min_temperature"),
        col("max_temperature"),

        col("avg_bp_sys"),
        col("avg_bp_dia"),

        col("avg_resp_rate"),

        col("event_count"),
        col("ward")
    )

    return result


# ============================================================
# 14. FENÊTRE 1 MINUTE
# ============================================================

agg_1m = build_agg(
    clean,
    "1 minute",
    "10 seconds",
    "1m"
)

q_agg_1m_kafka = to_kafka(
    agg_1m,
    "vitals.agg",
    "patient_id",
    "agg_1m_kafka_event_id_v2"
)

q_agg_1m_mongo = (
    agg_1m.writeStream
    .queryName("agg_1m_mongo")
    .outputMode("update")
    .option("checkpointLocation", f"{CHK}/agg_1m_mongo_event_id_v2")
    .foreachBatch(
        mongo_sink(
            "vitals_agg",
            [
                "patient_id",
                "window_start",
                "window_size"
            ]
        )
    )
    .trigger(processingTime="5 seconds")
    .start()
)


# ============================================================
# 15. FENÊTRE 5 MINUTES
# ============================================================

agg_5m = build_agg(
    clean,
    "5 minutes",
    "1 minute",
    "5m"
)

q_agg_5m_kafka = to_kafka(
    agg_5m,
    "vitals.agg",
    "patient_id",
    "agg_5m_kafka_event_id_v2"
)

q_agg_5m_mongo = (
    agg_5m.writeStream
    .queryName("agg_5m_mongo")
    .outputMode("update")
    .option("checkpointLocation", f"{CHK}/agg_5m_mongo_event_id_v2")
    .foreachBatch(
        mongo_sink(
            "vitals_agg",
            [
                "patient_id",
                "window_start",
                "window_size"
            ]
        )
    )
    .trigger(processingTime="5 seconds")
    .start()
)


# ============================================================
# 16. DÉTECTION DES ANOMALIES PAR SEUILS YAML
# ============================================================

def severity_expr(metric, value_col):

    thresholds = THRESHOLDS.get(metric, {})

    critical_conditions = []
    warning_conditions = []

    if "c_hi" in thresholds:
        critical_conditions.append(
            col(value_col) > thresholds["c_hi"]
        )

    if "c_lo" in thresholds:
        critical_conditions.append(
            col(value_col) < thresholds["c_lo"]
        )

    if "w_hi" in thresholds:
        warning_conditions.append(
            col(value_col) > thresholds["w_hi"]
        )

    if "w_lo" in thresholds:
        warning_conditions.append(
            col(value_col) < thresholds["w_lo"]
        )

    if critical_conditions:

        critical_condition = reduce(
            lambda a, b: a | b,
            critical_conditions
        )

    else:
        critical_condition = lit(False)

    if warning_conditions:

        warning_condition = reduce(
            lambda a, b: a | b,
            warning_conditions
        )

    else:
        warning_condition = lit(False)

    return (
        when(critical_condition, lit("CRITICAL"))
        .when(warning_condition, lit("WARNING"))
        .otherwise(lit(None).cast("string"))
    )


# ============================================================
# 17. CONSTRUCTION DES ALERTES
# ============================================================

metric_columns = [
    "heart_rate",
    "spo2",
    "temperature",
    "bp_sys",
    "resp_rate"
]

metric_structs = []

for metric in metric_columns:

    metric_structs.append(
        struct(
            lit(metric).alias("metric"),
            col(metric).cast("double").alias("value"),
            severity_expr(
                metric,
                metric
            ).alias("severity")
        )
    )


alerts = (
    clean
    .select(
        "patient_id",
        "device_id",
        "ward",
        "ts_event",
        explode(
            array(*metric_structs)
        ).alias("measurement")
    )
    .select(
        "patient_id",
        "device_id",
        "ward",
        "ts_event",

        col("measurement.metric").alias("metric"),
        col("measurement.value").alias("value"),
        col("measurement.severity").alias("severity")
    )
    .filter(col("severity").isNotNull())
    .select(
        "patient_id",
        "device_id",
        "ward",

        F.date_format(
            col("ts_event"),
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("ts"),

        "metric",
        "value",
        "severity",

        F.concat(
            col("metric"),
            lit("_threshold")
        ).alias("rule"),

        lit("rule").alias("source"),
        lit("open").alias("status")
    )
)


# ============================================================
# 18. DÉTECTION STATISTIQUE PAR Z-SCORE (BASELINE GLISSANTE)
# ============================================================

ZSCORE_WINDOW = 300
ZSCORE_MIN_SAMPLES = 30
ZSCORE_WARNING = 3.0
ZSCORE_CRITICAL = 5.0

# Une ligne par patient, indicateur et mesure.
metric_values = clean.select(
    "patient_id",
    "device_id",
    "ward",
    "ts_event",
    explode(
        array(*[
            struct(
                lit(metric).alias("metric"),
                col(metric).cast("double").alias("value")
            )
            for metric in metric_columns
        ])
    ).alias("measurement")
).select(
    "patient_id",
    "device_id",
    "ward",
    "ts_event",
    col("measurement.metric").alias("metric"),
    col("measurement.value").alias("value")
)

# Schéma des alertes Z-Score : identique à celui des alertes YAML.
zscore_output_schema = T.StructType([
    T.StructField("patient_id", T.StringType(), True),
    T.StructField("device_id", T.StringType(), True),
    T.StructField("ward", T.StringType(), True),
    T.StructField("ts", T.StringType(), True),
    T.StructField("metric", T.StringType(), True),
    T.StructField("value", T.DoubleType(), True),
    T.StructField("severity", T.StringType(), True),
    T.StructField("rule", T.StringType(), True),
    T.StructField("source", T.StringType(), True),
    T.StructField("status", T.StringType(), True)
])

# L'état contient les 300 dernières valeurs pour un patient et un indicateur.
zscore_state_schema = T.StructType([
    T.StructField(
        "values",
        T.ArrayType(T.DoubleType(), containsNull=False),
        True
    )
])


def detect_zscore(key, pdf_iter, state):
    """Détecte les valeurs atypiques avec une baseline glissante par groupe."""

    patient_id, metric = key

    if state.exists:
        history = list(state.get[0])
    else:
        history = []

    pdf_list = list(pdf_iter)

    if not pdf_list:
        yield pd.DataFrame(columns=[field.name for field in zscore_output_schema.fields])
        return

    batch_pdf = pd.concat(pdf_list, ignore_index=True)
    batch_pdf = batch_pdf.sort_values("ts_event", kind="stable")

    output_rows = []

    for row in batch_pdf.itertuples(index=False):
        value = float(row.value)
        z_score = None

        # Le score est calculé avant d'ajouter la mesure courante à la baseline.
        if len(history) >= ZSCORE_MIN_SAMPLES:
            mean_value = sum(history) / len(history)
            variance = sum(
                (item - mean_value) ** 2 for item in history
            ) / len(history)
            std_value = variance ** 0.5

            if std_value > 0:
                z_score = (value - mean_value) / std_value

        history.append(value)
        if len(history) > ZSCORE_WINDOW:
            history = history[-ZSCORE_WINDOW:]

        if z_score is not None and abs(z_score) > ZSCORE_WARNING:
            severity = (
                "CRITICAL"
                if abs(z_score) >= ZSCORE_CRITICAL
                else "WARNING"
            )

            timestamp = pd.Timestamp(row.ts_event)
            timestamp_text = (
                timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
            )

            output_rows.append({
                "patient_id": str(patient_id),
                "device_id": row.device_id,
                "ward": row.ward,
                "ts": timestamp_text,
                "metric": str(metric),
                "value": value,
                "severity": severity,
                "rule": "zscore_anomaly",
                "source": "zscore",
                "status": "open"
            })

    # L'état est sauvegardé par Spark et restauré après redémarrage.
    state.update((history,))

    yield pd.DataFrame(
        output_rows,
        columns=[field.name for field in zscore_output_schema.fields]
    )


zscore_alerts = (
    metric_values
    .groupBy("patient_id", "metric")
    .applyInPandasWithState(
        detect_zscore,
        outputStructType=zscore_output_schema,
        stateStructType=zscore_state_schema,
        outputMode="Append",
        timeoutConf=GroupStateTimeout.NoTimeout
    )
)

# Fusion : les alertes YAML sont conservées et les alertes Z-Score ajoutées.
all_alerts = alerts.unionByName(zscore_alerts)


# ============================================================
# 19. SORTIE DES ALERTES VERS KAFKA
# ============================================================


# ============================================================
# 19. F7 - PUBLICATION DES ALERTES BRUTES
# ============================================================

# Les alertes YAML et Z-Score sont envoyées vers Kafka.
# Elles seront ensuite filtrées par une deuxième requête Spark.

q_alerts_raw_kafka = to_kafka(
    all_alerts,
    "alerts.raw",
    "patient_id",
    "alerts_raw_kafka_f7_event_id_v2"
)


# ============================================================
# 20. F7 - LECTURE DES ALERTES BRUTES
# ============================================================

alert_input_schema = zscore_output_schema

raw_alerts = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "alerts.raw")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_alerts = (
    raw_alerts
    .select(
        from_json(
            col("value").cast("string"),
            alert_input_schema
        ).alias("alert")
    )
    .select("alert.*")
    .withColumn("ts_event", to_timestamp(col("ts")))
    .filter(col("ts_event").isNotNull())
)


# ============================================================
# 21. F7 - ETAT PERSISTANT DU FILTRE
# ============================================================

COOLDOWN_SECONDS = 300

storm_state_schema = T.StructType([
    T.StructField(
        "last_emitted_ts",
        T.TimestampType(),
        True
    )
])


def filter_alert_storm(key, pdf_iter, state):
    """
    Filtre les alertes répétitives.

    Clé :
        patient_id + metric + severity

    Cooldown :
        300 secondes

    L'état est sauvegardé par Spark dans le checkpoint.
    """

    columns = [
        field.name
        for field in zscore_output_schema.fields
    ]

    pdf_list = list(pdf_iter)

    if not pdf_list:
        yield pd.DataFrame(columns=columns)
        return

    batch_pdf = pd.concat(pdf_list, ignore_index=True)

    batch_pdf = batch_pdf.sort_values(
        "ts_event",
        kind="stable"
    )

    last_emitted_ts = None

    if state.exists:
        last_emitted_ts = pd.Timestamp(state.get[0])

    output_rows = []

    for row in batch_pdf.itertuples(index=False):

        event_ts = pd.Timestamp(row.ts_event)

        if pd.isna(event_ts):
            continue

        should_emit = (
            last_emitted_ts is None
            or (
                event_ts - last_emitted_ts
            ).total_seconds() >= COOLDOWN_SECONDS
        )

        if should_emit:

            output_rows.append({
                "patient_id": row.patient_id,
                "device_id": row.device_id,
                "ward": row.ward,
                "ts": row.ts,
                "metric": row.metric,
                "value": float(row.value),
                "severity": row.severity,
                "rule": row.rule,
                "source": row.source,
                "status": row.status
            })

            last_emitted_ts = event_ts

    if last_emitted_ts is not None:
        state.update((
            last_emitted_ts.to_pydatetime(),
        ))

    yield pd.DataFrame(
        output_rows,
        columns=columns
    )


# ============================================================
# 22. F7 - APPLICATION DU FILTRE SPARK
# ============================================================

filtered_alerts = (
    parsed_alerts
    .groupBy(
        "patient_id",
        "metric",
        "severity"
    )
    .applyInPandasWithState(
        filter_alert_storm,
        outputStructType=zscore_output_schema,
        stateStructType=storm_state_schema,
        outputMode="Append",
        timeoutConf=GroupStateTimeout.NoTimeout
    )
)


# ============================================================
# 23. F7 - SORTIE DES ALERTES FILTREES VERS KAFKA
# ============================================================

q_alerts_kafka = to_kafka(
    filtered_alerts,
    "alerts",
    "patient_id",
    "alerts_kafka_f7"
)


# ============================================================
# 24. F7 - SORTIE DES ALERTES FILTREES VERS MONGODB
# ============================================================

q_alerts_mongo = (
    filtered_alerts.writeStream
    .queryName("alerts_mongo")
    .outputMode("append")
    .option(
        "checkpointLocation",
        f"{CHK}/alerts_mongo_f7"
    )
    .foreachBatch(
        mongo_sink(
            "alerts",
            [
                "patient_id",
                "ts",
                "metric",
                "source"
            ]
        )
    )
    .trigger(processingTime="5 seconds")
    .start()
)


# ============================================================
# 21. SURVEILLANCE DES REQUÊTES STREAMING
# ============================================================

print("============================================")
print("       VITALSTREAM STREAMING STARTED")
print("============================================")

print("Kafka bootstrap :", KAFKA)
print("MongoDB URI     :", MONGO_URI)
print("MongoDB database:", MONGO_DB)
print("Checkpoint dir  :", CHK)
print("Watermark       :", WATERMARK)
print("Thresholds file :", CONFIG_PATH)

print("Active queries:")

for query in spark.streams.active:
    print("-", query.name, query.id)

spark.streams.awaitAnyTermination()

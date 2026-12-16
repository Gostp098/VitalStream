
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

# Cadence des micro-batchs : les alertes visent une latence courte, les
# agrégats suivent le pas de glissement des fenêtres (10 s pour 1m).
ALERT_TRIGGER = os.getenv("ALERT_TRIGGER", "2 seconds")
AGG_TRIGGER = os.getenv("AGG_TRIGGER", "10 seconds")
# Borne la taille d'un batch lors d'un rattrapage (redémarrage, pic) au lieu
# de lire tout l'arriéré d'un coup.
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "10000")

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


PROGRESS_COLLECTION = "pipeline_progress"
PROGRESS_CAP_BYTES = 20 * 1024 * 1024   # collection plafonnée : ~ plusieurs jours de micro-batches


def record_progress(progress):
    """
    Résumé d'un micro-batch dans MongoDB (page Monitoring de l'API).
    Ne doit jamais interrompre le streaming : toute erreur est seulement journalisée.
    """

    try:
        target = mongo_collection(PROGRESS_COLLECTION)
        if not getattr(record_progress, "_ready", False):
            database = target.database
            if PROGRESS_COLLECTION not in database.list_collection_names():
                database.create_collection(PROGRESS_COLLECTION, capped=True, size=PROGRESS_CAP_BYTES)
            target.create_index("ts")
            record_progress._ready = True
        durations = dict(progress.durationMs or {})
        target.insert_one({
            "query": progress.name,
            "batch_id": progress.batchId,
            "ts": progress.timestamp,                      # ISO UTC, début du trigger
            "num_input_rows": progress.numInputRows,
            "input_rows_per_second": progress.inputRowsPerSecond,
            "processed_rows_per_second": progress.processedRowsPerSecond,
            "duration_ms": durations.get("triggerExecution"),
            "add_batch_ms": durations.get("addBatch"),
        })
    except Exception as exc:  # noqa: BLE001
        print(f"[STREAM_PROGRESS_STORE_ERROR] {exc}", flush=True)


class QueryProgressLogger(StreamingQueryListener):
    """Emit per-query rates, watermark and sink timing for operations."""

    def onQueryStarted(self, event):
        print(
            f"[STREAM_QUERY_STARTED] name={event.name} id={event.id}",
            flush=True
        )

    def onQueryProgress(self, event):
        print(f"[STREAM_PROGRESS] {event.progress.json}", flush=True)
        record_progress(event.progress)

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
# 6. SORTIES MONGODB ET KAFKA (APPELÉES DANS foreachBatch)
# ============================================================

MONGO_BULK_SIZE = 1000
_mongo_client = None


def mongo_collection(name):
    """Client MongoDB unique pour le driver, réutilisé d'un batch à l'autre."""

    global _mongo_client
    if _mongo_client is None:
        from pymongo import MongoClient
        _mongo_client = MongoClient(MONGO_URI, maxPoolSize=4)
    return _mongo_client[MONGO_DB][name]


def mongo_upsert(rows, collection, key_fields):
    """
    Upsert idempotent (clé naturelle key_fields) par bulk_write non ordonné,
    par paquets de MONGO_BULK_SIZE opérations.
    """

    from pymongo import UpdateOne

    target = mongo_collection(collection)
    operations = []
    for row in rows:
        document = row.asDict(recursive=True)
        operations.append(UpdateOne(
            {key: document[key] for key in key_fields},
            {"$set": document},
            upsert=True
        ))
        if len(operations) >= MONGO_BULK_SIZE:
            target.bulk_write(operations, ordered=False)
            operations = []
    if operations:
        target.bulk_write(operations, ordered=False)


def kafka_write(batch_df, key_col, topic=None):
    """
    Écrit un DataFrame statique (batch) dans Kafka.

    Sans topic, la colonne "topic" de chaque ligne choisit la destination.
    """

    value_cols = [c for c in batch_df.columns if c != "topic"]
    out = batch_df.select(
        *([col("topic")] if topic is None else []),
        F.col(key_col).cast("string").alias("key"),
        to_json(struct(*[col(c) for c in value_cols])).alias("value")
    )
    writer = (
        out.write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("kafka.linger.ms", "10")
    )
    if topic is not None:
        writer = writer.option("topic", topic)
    writer.save()


def mongo_and_kafka(collection, key_fields, topic, key_col):
    """
    foreachBatch : le batch est calculé une seule fois (persist), puis écrit
    dans MongoDB et dans Kafka.

    Un seul collect() alimente MongoDB : les micro-batchs font quelques
    centaines de lignes, et un collect lance un job Spark là où
    isEmpty() + toLocalIterator() en lançaient un par partition.
    L'écriture Kafka relit le cache.
    """

    def _write(batch_df, batch_id):
        batch_df.persist()
        try:
            rows = batch_df.collect()
            if not rows:
                return
            mongo_upsert(rows, collection, key_fields)
            kafka_write(batch_df, key_col, topic)
        finally:
            batch_df.unpersist()

    return _write


def start_foreach(df, name, output_mode, trigger, writer, checkpoint=None):
    return (
        df.writeStream
        .queryName(name)
        .outputMode(output_mode)
        .option("checkpointLocation", f"{CHK}/{checkpoint or name}")
        .foreachBatch(writer)
        .trigger(processingTime=trigger)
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
    .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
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

# from_json (mode PERMISSIVE) renvoie une structure aux champs nuls pour un
# texte mal formé, et non null : on teste donc la syntaxe JSON séparément.
json_object_valid = (
    F.get_json_object(col("json"), "$").isNotNull()
    & col("json").rlike(r"^\s*\{")
)

dlq_reason = (
    when(col("v").isNull() | ~F.coalesce(json_object_valid, F.lit(False)), lit("invalid_json_or_event"))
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

# Message DLQ : {"event": <JSON reçu>, "reason": <motif>}. Il est publié par la
# requête des alertes brutes (section 19) via une colonne "topic", ce qui évite
# une requête et une lecture de vitals.raw supplémentaires.
dlq_messages = (
    validated
    .filter(~col("is_valid"))
    .select(
        lit("vitals.dlq").alias("topic"),
        lit(None).cast("string").alias("key"),
        to_json(struct(
            col("json").alias("event"),
            col("dlq_reason").alias("reason")
        )).alias("value")
    )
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

# Mode update : chaque batch publie les fenêtres modifiées vers MongoDB et
# vitals.agg (Logstash -> Elasticsearch). Les deux sorties sont idempotentes
# (upsert MongoDB, _id SHA-256 côté Elasticsearch) : la dernière mise à jour
# d'une fenêtre remplace les précédentes.
AGG_KEYS = ["patient_id", "window_start", "window_size"]

q_agg_1m = start_foreach(
    agg_1m, "agg_1m", "update", AGG_TRIGGER,
    mongo_and_kafka("vitals_agg", AGG_KEYS, "vitals.agg", "patient_id")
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

q_agg_5m = start_foreach(
    agg_5m, "agg_5m", "update", AGG_TRIGGER,
    mongo_and_kafka("vitals_agg", AGG_KEYS, "vitals.agg", "patient_id")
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

# Une ligne par mesure ; les 5 indicateurs sont traités dans le même groupe
# patient (un appel Python par patient et non par patient x indicateur).
zscore_input = clean.select(
    "patient_id",
    "device_id",
    "ward",
    "ts_event",
    *[col(metric).cast("double").alias(metric) for metric in metric_columns]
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

# L'état d'un patient contient, pour chaque indicateur, ses 300 dernières valeurs.
zscore_state_schema = T.StructType([
    T.StructField(metric, T.ArrayType(T.DoubleType(), containsNull=False), True)
    for metric in metric_columns
])


ALERT_COLUMNS = [field.name for field in zscore_output_schema.fields]


def concat_sorted(pdf_iter):
    """Concatène et trie par ts_event, sans copie si un seul fragment trié."""

    pdf_list = [pdf for pdf in pdf_iter if len(pdf)]
    if not pdf_list:
        return None
    batch_pdf = pdf_list[0] if len(pdf_list) == 1 else pd.concat(pdf_list, ignore_index=True)
    if len(batch_pdf) > 1 and not batch_pdf["ts_event"].is_monotonic_increasing:
        batch_pdf = batch_pdf.sort_values("ts_event", kind="stable")
    return batch_pdf


def zscore_step(history, value):
    """
    Score de la valeur par rapport à la baseline, puis ajout à la baseline.

    Retourne (z_score ou None, historique mis à jour). Le score est calculé
    avant d'ajouter la mesure courante à la baseline.
    """

    z_score = None
    if len(history) >= ZSCORE_MIN_SAMPLES:
        mean_value = sum(history) / len(history)
        variance = sum((item - mean_value) ** 2 for item in history) / len(history)
        std_value = variance ** 0.5
        if std_value > 0:
            z_score = (value - mean_value) / std_value

    history.append(value)
    if len(history) > ZSCORE_WINDOW:
        history = history[-ZSCORE_WINDOW:]
    return z_score, history


def detect_zscore(key, pdf_iter, state):
    """Détecte les valeurs atypiques avec une baseline glissante par patient et indicateur."""

    (patient_id,) = key

    batch_pdf = concat_sorted(pdf_iter)

    # Aucun DataFrame n'est produit pour un groupe sans alerte : Spark accepte
    # un itérateur vide, ce qui évite une allocation pandas par groupe.
    if batch_pdf is None:
        return

    if state.exists:
        saved = state.get
        histories = {m: list(saved[i] or []) for i, m in enumerate(metric_columns)}
    else:
        histories = {m: [] for m in metric_columns}

    output_rows = []

    for row in batch_pdf.itertuples(index=False):
        for metric in metric_columns:
            value = float(getattr(row, metric))
            z_score, histories[metric] = zscore_step(histories[metric], value)

            if z_score is not None and abs(z_score) > ZSCORE_WARNING:
                severity = "CRITICAL" if abs(z_score) >= ZSCORE_CRITICAL else "WARNING"
                timestamp = pd.Timestamp(row.ts_event)
                output_rows.append({
                    "patient_id": str(patient_id),
                    "device_id": row.device_id,
                    "ward": row.ward,
                    "ts": timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                    "metric": metric,
                    "value": value,
                    "severity": severity,
                    "rule": "zscore_anomaly",
                    "source": "zscore",
                    "status": "open"
                })

    # L'état est sauvegardé par Spark et restauré après redémarrage.
    state.update(tuple(histories[m] for m in metric_columns))

    if output_rows:
        yield pd.DataFrame(output_rows, columns=ALERT_COLUMNS)


zscore_alerts = (
    zscore_input
    .groupBy("patient_id")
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

# Une seule requête publie les alertes brutes (alerts.raw) et les rejets
# (vitals.dlq) : la colonne "topic" choisit la destination de chaque ligne.
alert_messages = all_alerts.select(
    lit("alerts.raw").alias("topic"),
    col("patient_id").cast("string").alias("key"),
    to_json(struct(*[col(c) for c in all_alerts.columns])).alias("value")
)

q_alerts_raw = (
    alert_messages.unionByName(dlq_messages)
    .writeStream
    .format("kafka")
    .queryName("alerts_raw_dlq")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("kafka.linger.ms", "5")
    # Checkpoint renommé : état Z-score groupé par patient (schéma différent).
    .option("checkpointLocation", f"{CHK}/alerts_raw_dlq_zscore_by_patient")
    .outputMode("append")
    .trigger(processingTime=ALERT_TRIGGER)
    .start()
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
    .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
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
        patient_id + metric + severity + source

    Cooldown :
        300 secondes

    L'état est sauvegardé par Spark dans le checkpoint.
    """

    batch_pdf = concat_sorted(pdf_iter)

    if batch_pdf is None:
        return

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

    if output_rows:
        yield pd.DataFrame(output_rows, columns=ALERT_COLUMNS)


# ============================================================
# 22. F7 - APPLICATION DU FILTRE SPARK
# ============================================================

filtered_alerts = (
    parsed_alerts
    # La source fait partie de la clé : une alerte Z-score ne doit pas masquer
    # pendant 300 s une alerte de seuil de même gravité (et inversement).
    .groupBy(
        "patient_id",
        "metric",
        "severity",
        "source"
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
# 23. F7 - SORTIE DES ALERTES FILTRÉES (MONGODB + KAFKA)
# ============================================================

# Une seule requête et un seul état anti-rafale : MongoDB et le topic alerts
# reçoivent exactement les mêmes alertes, calculées une fois par batch.
q_alerts = start_foreach(
    filtered_alerts, "alerts", "append", ALERT_TRIGGER,
    mongo_and_kafka("alerts", ["patient_id", "ts", "metric", "source"], "alerts", "patient_id"),
    # Nouvel état : la clé de groupement a changé (ajout de source).
    checkpoint="alerts_storm_by_source",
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
print("Triggers        : alertes", ALERT_TRIGGER, "/ agrégats", AGG_TRIGGER)
print("maxOffsetsPerTrigger :", MAX_OFFSETS_PER_TRIGGER)
print("State store     :", spark.conf.get("spark.sql.streaming.stateStore.providerClass"))

print("Active queries:")

for query in spark.streams.active:
    print("-", query.name, query.id)

spark.streams.awaitAnyTermination()

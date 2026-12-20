import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, when, window
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# --- Configuration -----------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "client_tickets"

OUTPUT_TICKETS_PATH = "output/tickets_enrichis"
OUTPUT_STATS_PATH = "output/tickets_stats"
CHECKPOINT_PATH = "checkpoint"

# --- Session Spark -------------------------------------------------------

spark = (
    SparkSession.builder.appName("InduTechData-TicketsStreaming")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    )
    .config("spark.streaming.stopGracefullyOnShutdown", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.conf.set("spark.sql.shuffle.partitions", "4")

# --- Schéma du ticket ------------------------------------------------------

ticket_schema = StructType(
    [
        StructField("ticket_id", StringType()),
        StructField("client_id", IntegerType()),
        StructField("created_at", StringType()),
        StructField("demande", StringType()),
        StructField("type_demande", StringType()),
        StructField("priorite", StringType()),
    ]
)

# --- Lecture du flux Redpanda -----------------------------------------

raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC_NAME)
    .option("startingOffsets", "earliest")
    .load()
)

# --- Parsing JSON -> colonnes exploitables --------------------------------

tickets = raw_stream.select(
    from_json(col("value").cast("string"), ticket_schema).alias("data")
).select("data.*")

# --- Transformation : assignation d'une équipe de support -----------------

enriched_tickets = tickets.withColumn(
    "support_team",
    when(col("type_demande") == "Panne technique", "Support technique")
    .when(col("type_demande") == "Question facturation", "Service facturation")
    .when(col("type_demande") == "Réclamation", "Service client - réclamations")
    .when(col("type_demande") == "Résiliation", "Rétention client")
    .otherwise("Accueil général"),
)


enriched_tickets = enriched_tickets.withColumn(
    "created_at_ts", to_timestamp(col("created_at"))
)

enriched_tickets = enriched_tickets.withWatermark("created_at_ts", "30 seconds")

# --- Export 1 : les tickets enrichis, au fil de l'eau (Parquet) -----------

tickets_query = (
    enriched_tickets.writeStream.format("parquet")
    .option("path", OUTPUT_TICKETS_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH + "/tickets")
    .outputMode("append")
    .start()
)

# --- Agrégation : nombre de tickets par fenêtre de 30s / type / priorité --

ticket_stats = enriched_tickets.groupBy(
    window(col("created_at_ts"), "30 seconds"),
    col("type_demande"),
    col("priorite"),
).count()

# --- Export 2 : les statistiques, une fois chaque fenêtre définitivement close

stats_query = (
    ticket_stats.writeStream.format("parquet")
    .option("path", OUTPUT_STATS_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH + "/stats")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .start()
)

print("Streaming démarré. Ctrl+C pour arrêter.")
spark.streams.awaitAnyTermination()
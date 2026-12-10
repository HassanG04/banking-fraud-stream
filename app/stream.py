import math
import os
from functools import reduce
from operator import and_
from pathlib import Path

from pymongo import MongoClient, UpdateOne
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from events import BROKER, COMPONENTS, FEATURES, MONGO, TOPIC, training_rows

WIRE_SCHEMA = ("transaction_id STRING, source STRING, Time DOUBLE, Amount DOUBLE, " +
               ", ".join(f"{name} DOUBLE" for name in COMPONENTS) + ", _corrupt_record STRING")


def engineer(frame):
    hour = (F.floor(F.col("Time") / 3600) % 24).cast("int")
    return (frame.withColumn("relative_hour", hour)
            .withColumn("relative_hour_sin", F.sin(2 * math.pi * hour / 24))
            .withColumn("relative_hour_cos", F.cos(2 * math.pi * hour / 24))
            .withColumn("Amount_log", F.log1p("Amount")))


def load_model(spark):
    supplied = os.environ.get("PHASE1_MODEL")
    if supplied:
        return PipelineModel.load(supplied), f"Phase 1 / {Path(supplied).name}"
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withStd=True),
        LogisticRegression(maxIter=20, regParam=0.03)
    ])
    return pipeline.fit(engineer(spark.createDataFrame(list(training_rows())))), "Demo MLlib LR v1"


def valid_event():
    finite = [F.abs(F.col(name)) < float("inf") for name in ["Time", "Amount", *COMPONENTS]]
    valid = (F.col("_corrupt_record").isNull() &
             F.col("transaction_id").rlike("^[a-zA-Z0-9_-]{1,80}$") &
             F.col("source").isin("simulator", "presentation") &
             F.col("Time").between(0, 1e12) & (F.col("Amount") >= 0) &
             reduce(and_, finite))
    return F.coalesce(valid, F.lit(False))


def score(model, batch, model_name):
    result = model.transform(engineer(batch)).withColumn("score", vector_to_array("probability")[1])
    priority = (F.when(F.col("score") >= 0.90, "Urgent")
                .when(F.col("score") >= 0.50, "Review").otherwise("Routine"))
    return result.select("transaction_id", "source", "Amount", "received_at", "partition", "offset",
                         "score", priority.alias("priority"), F.lit(model_name).alias("model"),
                         F.current_timestamp().alias("scored_at"))


def persist(collection, rows, id_column):
    operations = []
    for row in rows.toLocalIterator():
        document = row.asDict()
        key = document.pop(id_column)
        operations.append(UpdateOne({"_id": key}, {"$setOnInsert": document}, upsert=True))
    if operations:
        collection.bulk_write(operations, ordered=True)


def main():
    spark = (SparkSession.builder.appName("Fraud stream").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 2).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    model, model_name = load_model(spark)
    db = MongoClient(MONGO).fraud
    db.events.create_index([("received_at", -1)])
    db.events.create_index([("priority", 1), ("received_at", -1)])
    db.rejected.create_index([("received_at", -1)])

    def write_batch(batch, batch_id):
        batch.persist()
        try:
            rejected = batch.where(~F.col("valid")).select("partition", "offset", "received_at",
                F.concat_ws("-", F.lit(TOPIC), "partition", "offset").alias("record_id"),
                F.lit("Invalid transaction schema or values").alias("reason"))
            persist(db.rejected, rejected, "record_id")
            persist(db.events, score(model, batch.where("valid"), model_name), "transaction_id")
        finally:
            batch.unpersist()

    records = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPIC).option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", 500).load())
    parsed = records.select("partition", "offset", F.col("timestamp").alias("received_at"),
                            F.from_json(F.col("value").cast("string"), WIRE_SCHEMA).alias("tx"))
    stream = parsed.select("partition", "offset", "received_at", "tx.*").withColumn("valid", valid_event())
    (stream.writeStream.foreachBatch(write_batch).option("checkpointLocation", "/state/checkpoint-v1")
     .trigger(processingTime="3 seconds").start().awaitTermination())


if __name__ == "__main__":
    main()

"""Smoke test réel Spark standalone → HDFS, destiné au conteneur spark-submit."""

from __future__ import annotations

import json

from pyspark.sql import SparkSession, functions as F


def main() -> int:
    output = "hdfs://namenode:9000/tmp/ciments_big_data/spark_hdfs_smoke"
    spark = SparkSession.builder.appName("spark-hdfs-smoke").getOrCreate()
    try:
        source = spark.range(0, 1000, numPartitions=4).withColumn("squared", F.col("id") * F.col("id"))
        source.write.mode("overwrite").parquet(output)
        loaded = spark.read.parquet(output)
        row = loaded.agg(F.count("*").alias("rows"), F.sum("id").alias("id_sum")).first()
        partitions = loaded.rdd.getNumPartitions()
        result = {
            "status": "SUCCESS" if row.rows == 1000 and row.id_sum == 499500 else "FAILED",
            "rows": row.rows,
            "id_sum": row.id_sum,
            "partitions": partitions,
            "master": spark.sparkContext.master,
            "output": output,
        }
        print(json.dumps(result))
        return 0 if result["status"] == "SUCCESS" else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())

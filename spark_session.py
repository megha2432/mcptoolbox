from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import os

def get_spark():
    builder = (
        SparkSession.builder
        .appName("MCP-Delta-Toolbox")
        .master("local[*]")

        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

        # GCS connector (LOCAL JAR)
        .config("spark.jars", os.path.expanduser("~/spark-jars/gcs-connector-hadoop3-2.2.19.jar"))

        # Tell Hadoop how to handle gs://
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")

        # Disable metadata server (VERY IMPORTANT for local)
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()
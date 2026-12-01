"""Spark session used by streaming and batch entrypoints."""

from pyspark.sql import SparkSession

from config.settings import Settings


def build_session(settings: Settings, app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    return spark

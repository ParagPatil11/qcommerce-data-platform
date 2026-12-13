"""Build-time check: start Spark with Delta + hadoop-aws so the jars land in the Ivy cache."""

import glob
import os
import re

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

jar = glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "hadoop-client-api-*.jar"))[0]
hadoop = re.search(r"hadoop-client-api-(.+)\.jar$", jar).group(1)
builder = (SparkSession.builder.master("local[1]").appName("warm")
           .config("spark.jars.ivy", os.environ["QC_IVY_DIR"])
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder, [f"org.apache.hadoop:hadoop-aws:{hadoop}"]).getOrCreate()
spark.range(3).write.format("delta").mode("overwrite").save("/tmp/warm_delta")
rows = spark.read.format("delta").load("/tmp/warm_delta").count()
print("Spark", spark.version, "| hadoop-aws", hadoop, "| delta rows:", rows)
spark.stop()

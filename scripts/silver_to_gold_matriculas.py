from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F

builder = (
    SparkSession.builder
    .appName("silver-to-gold-matriculas")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

df_silver = spark.read.format("delta").load("/opt/data/silver/matriculas_clean")

df_gold = (
    df_silver
    .groupBy("fecha", "curso")
    .agg(
        F.count("*").alias("total_alumnos"),
        F.sum("importe").alias("total_ingresos")
    )
)

print("=== Gold: ingresos_por_curso ===")
df_gold.orderBy("fecha", "curso").show(truncate=False)

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("fecha")
    .save("/opt/data/gold/ingresos_por_curso")
)

print("Tabla Gold generada correctamente en /opt/data/gold/ingresos_por_curso")

spark.stop()

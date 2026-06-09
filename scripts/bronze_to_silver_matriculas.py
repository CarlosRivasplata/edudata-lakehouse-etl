from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

builder = (
    SparkSession.builder
    .appName("bronze-to-silver-matriculas")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# 1. Carga de datos desde Bronze
df_bronze = spark.read.format("delta").load("/opt/data/bronze/matriculas_delta")

# 2. Normalización de fecha
df_bronze = df_bronze.withColumn("fecha", F.to_date("fecha", "yyyy-MM-dd"))

# --- LOGICA DE DUPLICADOS Y CALIDAD ---
# Usamos una ventana para identificar registros repetidos por nombre, curso y fecha
window_spec = Window.partitionBy("nombre", "curso", "fecha").orderBy("id_matricula")
df_with_checks = df_bronze.withColumn("row_num", F.row_number().over(window_spec))

# 3. Generación de registros inválidos (Cuarentena) con múltiples razones
df_invalid = (
    df_with_checks
    .filter((F.col("importe") <= 0) | (F.col("edad") < 18) | (F.col("row_num") > 1))
    .withColumn(
        "quarantine_reason",
        F.concat_ws(" | ",
            F.when(F.col("importe") <= 0, F.lit("importe<=0")),
            F.when(F.col("edad") < 18, F.lit("edad<18")),
            F.when(F.col("row_num") > 1, F.lit("registro duplicado"))
        )
    )
    .drop("row_num")
)

# 4. Generación de registros válidos (Limpia)
df_valid = (
    df_with_checks
    .filter((F.col("importe") > 0) & (F.col("edad") >= 18) & (F.col("row_num") == 1))
    .drop("row_num")
    .dropDuplicates(["id_matricula"])
)

print("=== Silver cuarentena: matriculas_cuarentena ===")
df_invalid.select("id_matricula", "nombre", "quarantine_reason").orderBy("id_matricula").show(truncate=False)

# 5. Escritura de resultados
(
    df_valid.write
    .format("delta")
    .mode("overwrite")
    .save("/opt/data/silver/matriculas_clean")
)

(
    df_invalid.write
    .format("delta")
    .mode("overwrite")
    .save("/opt/data/silver/matriculas_cuarentena")
)

print("Tablas Silver actualizadas correctamente.")
spark.stop()

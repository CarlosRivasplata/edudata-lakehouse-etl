from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Configuración de la sesión siguiendo buenas prácticas para Delta 3.2.0
builder = (
    SparkSession.builder
    .appName("EduData-Bronze-Load")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

# Esto integra delta-spark en la sesión
spark = configure_spark_with_delta_pip(builder).getOrCreate()

try:
    print(">>> Iniciando carga de capa Bronze...")
    
    # 1. Lectura del CSV original
    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/opt/input/matriculas_raw.csv")
    )
    
    print(">>> Datos leídos del CSV:")
    df_raw.show(5)
    
    # 2. Escritura en formato Delta
    (
        df_raw.write
        .format("delta")
        .mode("overwrite")
        .save("/opt/data/bronze/matriculas_delta")
    )
    
    print(">>> Capa Bronze cargada exitosamente en /opt/data/bronze/matriculas_delta")

except Exception as e:
    print(f"!!! Error durante la ejecución: {str(e)}")
finally:
    spark.stop()

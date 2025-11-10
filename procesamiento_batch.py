# procesamiento_batch.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os

def main():
    print("=== INICIANDO PROCESAMIENTO BATCH DESDE HDFS ===")
    
    # Configurar variables de entorno para Hadoop
    os.environ['HADOOP_HOME'] = '/opt/hadoop'
    os.environ['HADOOP_CONF_DIR'] = '/opt/hadoop/etc/hadoop'
    
    # Crear sesión Spark con configuración HDFS
    spark = SparkSession.builder \
        .appName("AccidentesVialesBatch") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

    # Esquema basado en la estructura que proporcionaste
    schema = StructType([
        StructField("FECHA", StringType(), True),
        StructField("HORA", StringType(), True),
        StructField("DIRECCION", StringType(), True),
        StructField("SENTIDO_VIAL", StringType(), True),
        StructField("IMPLICADOS", StringType(), True),
        StructField("FUENTE", StringType(), True),
        StructField("ENTIDADES_APOYO", StringType(), True),
        StructField("HIPOTESIS", StringType(), True),
        StructField("ESTADO_PROCEDIMIENTO", StringType(), True)
    ])

    # Cargar datos desde HDFS - RUTA CORRECTA
    hdfs_path = "hdfs:///Tarea3_Accidentes_viales/rows.csv"
    print(f"Cargando datos desde HDFS: {hdfs_path}")
    
    try:
        df = spark.read \
            .option("header", "true") \
            .option("delimiter", ",") \
            .option("encoding", "UTF-8") \
            .schema(schema) \
            .csv(hdfs_path)

        print("✅ Datos cargados exitosamente desde HDFS")
        print("Muestra de datos originales:")
        df.show(5, truncate=False)
        print(f"Número de registros originales: {df.count()}")
        
        # Mostrar esquema
        print("\nEsquema de datos:")
        df.printSchema()

    except Exception as e:
        print(f"❌ Error cargando datos desde HDFS: {e}")
        spark.stop()
        return

    # Operaciones de limpieza
    print("\nRealizando limpieza de datos...")
    
    # Limpieza básica
    df_clean = df \
        .filter(col("FECHA").isNotNull()) \
        .filter(col("HORA").isNotNull()) \
        .dropDuplicates()
    
    # Procesamiento de fechas
    try:
        df_clean = df_clean \
            .withColumn("FECHA_TIMESTAMP", 
                       when(length(col("FECHA")) == 10, to_date(col("FECHA"), "yyyy-MM-dd"))
                       .otherwise(to_date(col("FECHA"), "dd/MM/yyyy"))) \
            .withColumn("MES", month(col("FECHA_TIMESTAMP"))) \
            .withColumn("DIA_SEMANA", date_format(col("FECHA_TIMESTAMP"), "EEEE")) \
            .withColumn("AÑO", year(col("FECHA_TIMESTAMP"))) \
            .withColumn("HORA_LIMPIA", regexp_extract(col("HORA"), r'(\d{1,2}:\d{2})', 1))
    except Exception as e:
        print(f"⚠️  No se pudo procesar fechas: {e}")
        # Continuar sin las columnas de fecha

    print("Datos después de limpieza:")
    df_clean.show(5, truncate=False)
    print(f"Número de registros después de limpieza: {df_clean.count()}")

    # Análisis Exploratorio (EDA)
    print("\n=== ANÁLISIS EXPLORATORIO ===")

    # Estadísticas generales
    print("1. Resumen de datos:")
    df_clean.describe().show()

    # Conteo de nulos por columna
    print("2. Valores nulos por columna:")
    for col_name in df_clean.columns:
        null_count = df_clean.filter(col(col_name).isNull()).count()
        total_count = df_clean.count()
        porcentaje = (null_count / total_count) * 100 if total_count > 0 else 0
        print(f"   {col_name}: {null_count} nulos ({porcentaje:.2f}%)")

    # Análisis por columnas categóricas
    categorical_cols = ["IMPLICADOS", "ENTIDADES_APOYO", "HIPOTESIS", "ESTADO_PROCEDIMIENTO", "DIRECCION"]
    
    for col_name in categorical_cols:
        if col_name in df_clean.columns:
            print(f"3. Top 10 valores en {col_name}:")
            df_clean.groupBy(col_name).count().orderBy(desc("count")).show(10, truncate=False)

    # Análisis de fechas si están disponibles
    if "AÑO" in df_clean.columns:
        print("4. Accidentes por año:")
        df_clean.groupBy("AÑO").count().orderBy("AÑO").show()

    if "MES" in df_clean.columns:
        print("5. Accidentes por mes:")
        df_clean.groupBy("MES").count().orderBy("MES").show()

    if "DIA_SEMANA" in df_clean.columns:
        print("6. Accidentes por día de la semana:")
        df_clean.groupBy("DIA_SEMANA").count().orderBy(desc("count")).show()

    # Almacenar resultados procesados en HDFS
    print("\nGuardando datos procesados en HDFS...")
    try:
        output_hdfs_path = "hdfs:///Tarea3_Accidentes_viales/accidentes_procesados"
        df_clean.write \
            .mode("overwrite") \
            .option("header", "true") \
            .option("delimiter", "|") \
            .csv(output_hdfs_path)
        print(f"✅ Datos guardados en HDFS: {output_hdfs_path}")
        
    except Exception as e:
        print(f"❌ Error guardando en HDFS: {e}")

    print("✅ Procesamiento batch completado exitosamente")
    spark.stop()

if __name__ == "__main__":
    main()

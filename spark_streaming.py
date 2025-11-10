# spark_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os

def process_kafka_data(df, epoch_id):
    """Función para procesar cada batch de datos de Kafka"""
    if df.count() > 0:
        print(f"\n=== PROCESANDO BATCH {epoch_id} ===")
        print(f"📊 Registros en este batch: {df.count()}")
        
        # Esquema para los datos de streaming
        streaming_schema = StructType([
            StructField("FECHA", StringType(), True),
            StructField("HORA", StringType(), True),
            StructField("DIRECCION", StringType(), True),
            StructField("SENTIDO_VIAL", StringType(), True),
            StructField("IMPLICADOS", StringType(), True),
            StructField("FUENTE", StringType(), True),
            StructField("ENTIDADES_APOYO", StringType(), True),
            StructField("HIPOTESIS", StringType(), True),
            StructField("ESTADO_PROCEDIMIENTO", StringType(), True),
            StructField("TIMESTAMP", StringType(), True)
        ])
        
        # Convertir JSON a DataFrame estructurado
        json_df = df.select(
            from_json(col("value").cast("string"), streaming_schema).alias("data")
        ).select("data.*")
        
        # Análisis en tiempo real
        print("\n📈 ANÁLISIS EN TIEMPO REAL")
        
        # Conteo por tipo de implicado
        print("1. Conteo por tipo de implicado:")
        implicados_count = json_df.groupBy("IMPLICADOS").count().orderBy(desc("count"))
        implicados_count.show(truncate=False)
        
        # Conteo por entidad de apoyo
        print("2. Conteo por entidad de apoyo:")
        entidades_count = json_df.groupBy("ENTIDADES_APOYO").count().orderBy(desc("count"))
        entidades_count.show(truncate=False)
        
        # Conteo por hipótesis
        print("3. Conteo por hipótesis:")
        hipotesis_count = json_df.groupBy("HIPOTESIS").count().orderBy(desc("count"))
        hipotesis_count.show(truncate=False)
        
        # Últimos accidentes
        print("4. Últimos accidentes reportados:")
        json_df.select("FECHA", "HORA", "DIRECCION", "IMPLICADOS", "HIPOTESIS") \
              .orderBy(desc("TIMESTAMP")) \
              .show(5, truncate=False)
        
        # Estadísticas resumen
        total_accidentes = json_df.count()
        calles_afectadas = json_df.select("DIRECCION").distinct().count()
        
        print(f"\n📊 RESUMEN DEL BATCH:")
        print(f"   - Total accidentes: {total_accidentes}")
        print(f"   - Calles diferentes afectadas: {calles_afectadas}")
        
        # Guardar localmente
        output_dir = "/home/vboxuser/Tarea3_Accidentes_viales/streaming_results"
        os.makedirs(output_dir, exist_ok=True)
        json_df.write \
            .mode("append") \
            .option("header", "true") \
            .csv(f"file://{output_dir}")
            
        print("💾 Datos guardados localmente")
    else:
        print(f"⏳ Batch {epoch_id} vacío - esperando datos...")

def main():
    print("=== INICIANDO SPARK STREAMING ===")
    
    # Configurar variables de entorno para Hadoop
    os.environ['HADOOP_HOME'] = '/opt/hadoop'
    os.environ['HADOOP_CONF_DIR'] = '/opt/hadoop/etc/hadoop'
    
    # Configuración de Spark Streaming
    spark = SparkSession.builder \
        .appName("AccidentesStreaming") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("🔌 Conectando con Kafka...")
    
    try:
        # Leer desde Kafka
        kafka_stream = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "accidentes-viales") \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

        print("✅ Conectado a Kafka. Iniciando procesamiento de stream...")
        print("📡 Esperando datos del topic 'accidentes-viales'...")

        # Crear directorio de checkpoint local si no existe
        checkpoint_dir = "/home/vboxuser/Tarea3_Accidentes_viales/checkpoint"
        os.makedirs(checkpoint_dir, exist_ok=True)
        
        # Aplicar el procesamiento
        query = kafka_stream.writeStream \
            .foreachBatch(process_kafka_data) \
            .outputMode("update") \
            .option("checkpointLocation", f"file://{checkpoint_dir}") \
            .start()

        print("🚀 Streaming iniciado. Esperando datos...")
        
        # Esperar terminación
        query.awaitTermination()

    except Exception as e:
        print(f"❌ Error en Spark Streaming: {e}")
        print("💡 Asegúrate de que:")
        print("   1. Kafka esté ejecutándose")
        print("   2. El topic 'accidentes-viales' exista")
        print("   3. Los paquetes de Spark-Kafka estén incluidos")
        
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()


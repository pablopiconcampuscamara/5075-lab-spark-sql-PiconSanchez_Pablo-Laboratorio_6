from pyspark.sql import SparkSession


spark = SparkSession.builder.appName("StreamingEnriquecidoSQL").getOrCreate()

# Datos estáticos batch: sirven como tabla de enriquecimiento para los eventos
# que llegan por Kafka. Esta unión combina SQL batch y SQL streaming.
telemetria_batch = (
    spark.read
    .format("csv")
    .option("path", "hdfs://namenode:9000/datos/raw/telemetria_envios.csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load()
)
telemetria_batch.createOrReplaceTempView("telemetria_batch")

# Lee Kafka en streaming. Cada mensaje contiene su JSON en la columna value.
kafka_batch = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)
kafka_batch.createOrReplaceTempView("kafka_raw_explain")

kafka_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .load()
)
kafka_stream.createOrReplaceTempView("kafka_raw")

# Conversión híbrida:
# 1. El JSON de Kafka se transforma a columnas con from_json().
# 2. Se conservan únicamente las temperaturas superiores a 8 °C.
# 3. La alerta se enriquece con los datos batch por id_envio.
consulta_sql = """
    WITH eventos AS (
      SELECT from_json(
        CAST(value AS STRING),
        'id_envio STRING, id_ruta STRING, zona STRING, temperatura_c DOUBLE, marca_tiempo STRING'
      ) AS evento
      FROM kafka_raw
    ),
    alertas AS (
      SELECT
        evento.id_envio AS id_envio,
        evento.id_ruta AS id_ruta,
        evento.zona AS zona,
        evento.temperatura_c AS temperatura_c,
        evento.marca_tiempo AS marca_tiempo
      FROM eventos
      WHERE evento.temperatura_c IS NOT NULL
        AND evento.temperatura_c > 8.0
    ),
    temperaturas_media AS (
      SELECT
        id_ruta,
        AVG(temperatura_c) AS temp_media_c
      FROM telemetria_batch
      WHERE temperatura_c IS NOT NULL
      GROUP BY id_ruta
    )
    SELECT
      a.id_envio,
      a.id_ruta,
      a.zona,
      b.vehiculo_id,
      b.producto,
      a.temperatura_c,
      b.retraso_min,
      ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
      CASE
        WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
        ELSE 'ALTA'
      END AS nivel_alerta,
      a.marca_tiempo
    FROM alertas AS a
    LEFT JOIN telemetria_batch AS b
      ON a.id_envio = b.id_envio
    LEFT JOIN temperaturas_media AS c
      ON a.id_ruta = c.id_ruta
    """

alertas_enriquecidas.explain(True)

# Cada micro-lote enriquecido se persiste en una ruta independiente.
query = (
    alertas_enriquecidas.writeStream.format("parquet")
    .outputMode("append")
    .option(
        "path",
        "hdfs://namenode:9000/datos/alertas_enriquecidas/",
    )
    .option(
        "checkpointLocation",
        "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/",
    )
    .trigger(processingTime="10 seconds")
    .start()
)


query.awaitTermination()


from pyspark.sql import SparkSession


# Crea la sesión de Spark
spark = SparkSession.builder.appName("StreamingAlertasSQL").getOrCreate()

# Lee Kafka en straming. Cada mensaje llega en columnas como "key" y "value"
# El valor contiene el JSON. El resto de la transformación se hace en SQL.
kafka_stream = (
    spark.readStream.format("kafka")

    # Dirección interna del broker Kafka dentro de la red de Docker Compose.
    .option("kafka.bootstrap.servers", "kafka:29092")

    # Topic de Kafka.
    .option("subscribe", "telemetria-sensores")

    # Se usa al iniciar sin checkpoint; al recuperar, el checkpoint conserva
    # los offsets ya procesados y tiene prioridad para continuar el flujo.
    .option("startingOffsets", "earliest")
    .load()
)

# La vista es temporal: permite consultar el flujo desde SQL en esta sesión.
kafka_stream.createOrReplaceTempView("kafka_raw")

# SQL convierte el JSON de Kafka en columnas y conserva solo temperaturas
# estrictamente superiores a 8 °C (8.0 exactos no son una alerta).
alertas = spark.sql(
    """
    -- Primero se convierte el texto JSON de cada mensaje en un struct llamado
    -- evento. Los nombres y tipos del esquema deben coincidir con el productor.
    WITH eventos AS (
      SELECT from_json(
        CAST(value AS STRING),
        'id_envio STRING, id_ruta STRING, zona STRING, temperatura_c DOUBLE, marca_tiempo STRING'
      ) AS evento
      FROM kafka_raw
    )
    -- Después se eligen las columnas que se guardarán y se filtran las alertas.
    SELECT
      evento.id_envio AS id_envio,
      evento.id_ruta AS id_ruta,
      evento.zona AS zona,
      evento.temperatura_c AS temperatura_c,
      evento.marca_tiempo AS marca_tiempo
    FROM eventos
    WHERE evento.temperatura_c > 8.0
    """
)

# Escribe cada micro-lote como Parquet. El checkpoint en HDFS guarda el progreso
# necesario para recuperar offsets al reiniciar el proceso.
query = (
    alertas.writeStream.format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option(
        "checkpointLocation",
        "hdfs://namenode:9000/checkpoints/alertas_termicas/",
    )
    .trigger(processingTime="10 seconds")
    .start()
)

# Mantiene vivo el proceso mientras la consulta de streaming está activa.
query.awaitTermination()

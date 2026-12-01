# **Fase 0**

## Creación de carpetas

`docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas`

---

## Subir el dataset en RAW a la carpeta de /datos/raw
`docker exec namenode hdfs dfs -put /lab-data/telemetria_envios.csv /datos/raw/`

---

# **Fase 1**

## Ejecuta el script SQL de Spark dentro del contenedor 'spark-master'
`docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /lab-data/sql/etl_logistica.sql`

## Comprobar particiones y ficheros Parquet en HDFS
`docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/`

El propio script ejecuta `EXPLAIN EXTENDED` y una consulta de comprobación de la tabla. Para E2 se guardó también la salida del plan, donde aparecen `PushedFilters`, `ReadSchema` y el `Exchange` del agrupamiento.

---

# **Fase 2**

## Crear el topic Kafka (una vez)
`docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic telemetria-sensores --partitions 1 --replication-factor 1`

## Iniciar el streaming
Ejecutar en PowerShell y dejar esta terminal abierta mientras se procesa el flujo:

`docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /lab-data/src/streaming_alertas_sql.py`

---

## Enviar eventos de prueba al topic
Abrir otra terminal de PowerShell:

`docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic telemetria-sensores`

Escribir un JSON por línea. En la prueba inicial se enviaron seis eventos, con temperaturas normales, una de exactamente 8 °C y alertas:

```json
{"id_envio":"TEST-001","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":7.5,"marca_tiempo":"2026-12-01 19:50:00"}
{"id_envio":"TEST-002","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":8.0,"marca_tiempo":"2026-12-01 19:50:10"}
{"id_envio":"TEST-003","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":8.1,"marca_tiempo":"2026-12-01 19:50:20"}
{"id_envio":"TEST-004","id_ruta":"RUTA-S02","zona":"Sur","temperatura_c":9.2,"marca_tiempo":"2026-12-01 19:50:30"}
{"id_envio":"TEST-005","id_ruta":"RUTA-C01","zona":"Centro","temperatura_c":4.0,"marca_tiempo":"2026-12-01 19:50:40"}
{"id_envio":"TEST-006","id_ruta":"RUTA-E02","zona":"Este","temperatura_c":10.0,"marca_tiempo":"2026-12-01 19:50:50"}
```

Solo se guardan temperaturas estrictamente superiores a 8 °C. Salir del productor con `Ctrl+C`.

---

## Prueba de resiliencia
1. Detener el proceso de streaming con `Ctrl+C` en la terminal donde corre `spark-submit`.
2. Con el streaming detenido, abrir el productor con el comando anterior y enviar dos alertas nuevas, una por línea:

   ```json
   {"id_envio":"RES-001","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":9.1,"marca_tiempo":"2026-12-01 20:10:00"}
   {"id_envio":"RES-002","id_ruta":"RUTA-S02","zona":"Sur","temperatura_c":10.2,"marca_tiempo":"2026-12-01 20:10:10"}
   ```

3. Salir del productor con `Ctrl+C` y reiniciar `spark-submit` con el comando de inicio. Spark debe recuperar los offsets desde el checkpoint.

4. trigger de 10-20 segundos y detener el streaming con `Ctrl+C`.

---

## Verificar los datos y el checkpoint en HDFS
`docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas /checkpoints/alertas_termicas`

---

## Leer las alertas materializadas para comprobar que no hay duplicados

<!-- Al llevar ´ Tengo que ponerlo de esta forma para que sea más estético -->
```shell
docker exec spark-master /opt/spark/bin/spark-sql --master local[1] --conf spark.sql.catalogImplementation=in-memory -e 'SELECT id_envio, temperatura_c, zona FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio'
```
# **Fase 3**

## Publicar el puerto de la Spark Web UI
Se añadió `4040:4040` al servicio `spark-master` del Compose. Para aplicar el cambio recreando solo ese servicio (sin borrar volúmenes):

```powershell
docker compose -p laboratorio6 -f .\docker-compose.yml up -d --force-recreate spark-master
```

Comprobar que Docker publica el puerto:

```powershell
docker ps --filter "name=spark-master" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

La UI del Master está en `http://localhost:8080`. El puerto `http://localhost:4040` sirve la UI de una aplicación Spark y solo responde mientras esa aplicación está activa.

## Pendiente: ejecutar una consulta batch y auditar su DAG
En PowerShell, iniciar una sesión interactiva de Spark SQL y dejarla abierta:

```powershell
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.sql.catalogImplementation=in-memory
```

En el prompt `spark-sql>`, registrar la vista sobre el CSV de HDFS:

```sql
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);
```

Ejecutar la agregación para que Spark genere un DAG con shuffle:

```sql
SELECT
  id_ruta,
  zona,
  COUNT(id_envio) AS total_envios,
  ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;
```

Mientras se mantiene abierta la sesión, abrir `http://localhost:4040`. En **Jobs**, seleccionar el trabajo de la agregación; en el DAG localizar `Exchange` (shuffle del `GROUP BY`). Entrar en la etapa para capturar **Event Timeline** y **Summary Metrics**. La sesión interactiva aún no se ha iniciado.
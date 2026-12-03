# Laboratorio 6: Pipeline Unificado de Datos con Spark SQL

En el proyecto usaremos una arquitectura de procesamiento de datos sobre un contenedor Docker que incluye entre otras tecnologias HDFS, Kafka, y Spark. Está orientado al sector de logística farmaceutica y cadena de frío. Nuestro objetivo es mejorar la plataforma analítica con un motor de enfoque SQL, evitando duplicar la lógica de negocio entre cargas históricas y streaming. La solución contiene desde la depuración batch de la telemetría hacia el almacenamiento columnar de Parquet, hasta la monitorización de sensores con Kafka para detectar posibles anomalías térmicas con tolerancia a fallos con checkpointing en HDFS


---

## 1. Arquitectura y Estructura del Repositorio

### Componentes del Clúster
* **HDFS:** Sistema de archivos distribuidos que actua como almacenamiento persistente en la plataforma. Aloja los datos en `/datos/raw`, las tablas en formato parquet en `/datos/curated`, las alertas en `/datos/raw`, y los metadatos de control de estado del streaming `/checkpoints/alertas_termicas`.
* **Apache Kafka:** Ingesta los eventos JSON generados por los sensores de temperatura a través del topic `telemetria-sensores`.
* **Apache Spark (`spark-master` y `spark-worker`):** Motor de procesamiento unificado encargado tanto de ejecutar las transformaciones ETL históricas mediante `spark-sql` como de procesar el flujo continuo desde Kafka usando `spark.sql()`. Expone la interfaz del clúster en el puerto `8080` y la de monitorización de aplicaciones activas en el `4040`.

### Estructura de Carpetas

**5075-lab-spark-sql-PiconSanchez_Pablo** \
├── .gitignore \
├── README.md \
├── sql/ \
│   └── etl_logistica.sql \
├── src/ \
│   └── streaming_alertas_sql.py \
└── docs/ \
    └── informe_evidencias.pdf        
    └── comandos_usados.md *(extra)*

---

## 2. Prerrequisitos y Despliegue de Infraestructura (Fase 0)

### Requisitos Previos

Para esta práctica usaremos Docker como estamos acostumbrados, nuestro docker compose está ajustado para que tengamos en una sola red nuestro maestro y esclavo de hadoop (Namenode y Datanode), kafka y spark.

### Despliegue de Contenedores y Exposición de Puertos

Con nuestro docker ajustado, lo levantamos con

```powershell
docker-compose up -d
``` 
#### Nota: 

He cambiado y añadido puertos en spark, había conflicto con WSL y no había para el spark web ui.

### Preparación del Sistema de Archivos en HDFS

#### Creación de carpetas

```powershell
`docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas`
```

---

#### Subir el dataset en RAW a la carpeta de /datos/raw

```powershell
`docker exec namenode hdfs dfs -put /lab-data/telemetria_envios.csv /datos/raw/`
```

---

## 3. Pipeline Batch (Fase 1)

### Ejecución del Script Spark SQL

```bash
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /lab-data/sql/etl_logistica.sql
```

---

### Verificación de Particiones y Formato Parquet
Comprobar en HDFS que se han generado los directorios de partición (`zona=...`) y los ficheros `.parquet` 

```bash
docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

---

## 4. Streaming desde Kafka con el patrón híbrido spark.sql() (Fase 2)

### Creación del topic de Kafka

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-serverkafka:29092 --create --if-not-exists --topic telemetria-sensores--partitions 1 --replication-factor 1
```

#### Nota:

Si existe el topic de Kafka, este lo ignorará, lo vemos en `--create --if-not-exists --topic`

---

### Iniciar el streaming

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /lab-data/src/stre
```

#### Nota:

Dejar esta terminal abierta mientras dura la ejecución.

---

### Simulación de Eventos en tiempo real

#### **En otra terminal distinta al paso anterior**

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic telemetria-sensores
```

Introducir los mensajes JSON de prueba con valores normales y anomalías:

```json
{"id_envio":"TEST-001","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":7.5,"marca_tiempo":"2026-12-01 19:50:00"}
{"id_envio":"TEST-002","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":8.0,"marca_tiempo":"2026-12-01 19:50:10"}
{"id_envio":"TEST-003","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":8.1,"marca_tiempo":"2026-12-01 19:50:20"}
{"id_envio":"TEST-004","id_ruta":"RUTA-S02","zona":"Sur","temperatura_c":9.2,"marca_tiempo":"2026-12-01 19:50:30"}
{"id_envio":"TEST-005","id_ruta":"RUTA-C01","zona":"Centro","temperatura_c":4.0,"marca_tiempo":"2026-12-01 19:50:40"}
{"id_envio":"TEST-006","id_ruta":"RUTA-E02","zona":"Este","temperatura_c":10.0,"marca_tiempo":"2026-12-01 19:50:50"}
```

*Salir de la ejecución matando el proceso `Ctrl + C` y solo los test 003, 004 y 005 deben persistir en el HDFS*

### Prueba de Tolerancia a Fallos (Checkpointing)

#### Cerrar la terminal de spark-submit matando el proceso

---

#### Abrir el productor de Kafka y enviar dos nuevas incidencias como antes

```json
{"id_envio":"RES-001","id_ruta":"RUTA-N01","zona":"Norte","temperatura_c":9.1,"marca_tiempo":"2026-12-01 20:10:00"}
{"id_envio":"RES-002","id_ruta":"RUTA-S02","zona":"Sur","temperatura_c":10.2,"marca_tiempo":"2026-12-01 20:10:10"}
```

---

#### Salir del productor y volver a lanzar el streaming

---

#### Verificamos directorios y duplicados

```bash
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas /checkpoints/alertas_termicas
```

---

```bash
docker exec spark-master /opt/spark/bin/spark-sql --master local[1] --conf spark.sql.catalogImplementation=in-memory -e 'SELECT id_envio, temperatura_c, zona FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio'
```

---


## 5. Auditoría y ejecucion del spark web UI

#### Nota:

Solo podremos acceder al spark application UI en el `https://localhost:4040` mientras una sesión o trabajo de Spark está en ejecución.

Para auditar una consulta batch:

```bash
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.sql.catalogImplementation=in-memory
```

### Análisis:

* **DAG Visualization:** Lo que provocan que se dispare son las operaciones que necesitan juntar filas, en este caso el GROUP BY [1]
* **Event Timeline**
    * El Delay (Azul en mi captura) es prácticamente mínimo en comparación al resto lo que muestra que nuestra red es estable y no tenemos muchos recursos que tratar.

    * El task deserialization (rojo) es el tiempo que tarda en deserializar el código de la tarea, lo cual lleva un aproximado de 15% del tiempo de la tarea en 0.1s

    * Tiempo real de procesamiento en CPU (verde) es lo que con diferencia ocupa más y trata todo el procesamiento de la tarea

    * Suffle Write time (amarillo) Tiempo escribiendo datos en disco para la siguiente etapa

    * Result Serialization time (morado) Tiempo enviando los resultados de vuelta al Driver, que apenas se ve en la captura ya que apenas tarda 4ms.

---

* **Summary Metrics:** 
    * Todas las métricas tienen el mismo valor en todos sus campos de comparación

    * Duration como no puede ser de otra forma, la duración total que tarda en ejecutar la tarea

    * GC Time se refiere a cuanto tiempo está trabajando el JVC de Java 

    * Input size refiere al peso en KiB del csv en este caso

    * Shuffle Write Size viene a decir lo que usa para ejecutar el shuffle write, es este caso con datos tan pequeños apenas vemos gran cantidad de espacio ocupado[1]


## Bibliografía


[1] M. Mesa, “Shuffle Spark Fabric,” *Monica Mesa*. [En línea]. Disponible en: https://www.monicamesa.es/shuffle-spark-fabric/
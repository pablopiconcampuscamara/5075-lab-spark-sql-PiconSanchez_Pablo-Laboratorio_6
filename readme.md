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
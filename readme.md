# Laboratorio 6: Pipeline Unificado de Datos con Spark SQL

En el proyecto usaremos una arquitectura de procesamiento de datos sobre un contenedor Docker que incluye entre otras tecnologias HDFS, Kafka, y Spark. Está orientado al sector de logística farmaceutica y cadena de frío. Nuestro objetivo es mejorar la plataforma analítica con un motor de enfoque SQL, evitando duplicar la lógica de negocio entre cargas históricas y streaming. La solución contiene desde la depuración batch de la telemetría hacia el almacenamiento columnar de Parquet, hasta la monitorización de sensores con Kafka para detectar posibles anomalías térmicas con tolerancia a fallos con checkpointing en HDFS


---

## 1. Arquitectura y Estructura del Repositorio

### Componentes del Clúster
* **HDFS:** 
* **Apache Kafka:** 
* **Apache Spark:** 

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
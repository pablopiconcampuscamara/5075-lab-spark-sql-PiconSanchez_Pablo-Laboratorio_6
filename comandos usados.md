# Usado

## **Fase 0**

### Creación de carpetas

`docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas`

---

### Subir el dataset en RAW a la carpeta de /datos/raw
`docker exec namenode hdfs dfs -put /lab-data/telemetria_envios.csv /datos/raw/`

---

## **Fase 1**

### Ejecuta el script SQL de Spark dentro del contenedor 'spark-master'
`docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /lab-data/sql/etl_logistica.sql`
* Comprobar que existe:
`docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/`

# Por probar


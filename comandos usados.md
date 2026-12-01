# Usado

## **Fase 0**

### Creación de carpetas

`docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas`

---

### Subir el dataset en RAW a la carpeta de /datos/raw
`docker exec namenode hdfs dfs -put /lab-data/telemetria_envios.csv /datos/raw/`

---

## **Fase 1**



# Por probar


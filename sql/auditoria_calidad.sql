-- 1. Registrar vista temporal sobre el CSV bruto en HDFS
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw (
    id_envio STRING,
    id_ruta STRING,
    zona STRING,
    vehiculo_id STRING,
    producto STRING,
    temperatura_c DOUBLE,
    retraso_min INT,
    marca_tiempo STRING
)
USING csv
OPTIONS (
    path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
    header "true",
    inferSchema "false"
);

-- 2. Persistir en formato Parquet los registros defectuosos en la capa de cuarentena
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados'
USING parquet
SELECT
    id_envio,
    id_ruta,
    temperatura_c,
    retraso_min,
    marca_tiempo,
    CASE
        WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
        WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
        WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
    END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL OR retraso_min < 0;

-- 3. Consulta resumen de KPI de calidad e integridad del dato (Nivel DAW)
SELECT
    t.total AS total_registros_leidos,
    (t.total - c.defectuosos) AS registros_validos,
    c.defectuosos AS registros_cuarentena,
    ROUND(((t.total - c.defectuosos) * 100.0) / t.total, 2) AS porcentaje_integridad
FROM
    (SELECT COUNT(*) AS total FROM telemetria_raw) t,
    (SELECT COUNT(*) AS defectuosos FROM telemetria_raw WHERE temperatura_c IS NULL OR retraso_min < 0) c;
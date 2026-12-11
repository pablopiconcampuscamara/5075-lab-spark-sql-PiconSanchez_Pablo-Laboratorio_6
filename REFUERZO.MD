### Comparativa de Ejecución en Spark Web UI

El análisis entre la ejecución actual (`StreamingEnriquecidosSQL`) y la práctica de la semana pasada muestra diferencias significativas en el volumen de intercambio de datos en red (*shuffle*) y la estructura de etapas (*stages*), derivadas principalmente del cambio de procesamiento por lotes (*batch*) a flujos continuos (*Structured Streaming*) y el uso de optimizaciones de *join*[cite: 1, 3, 4].

| Métrica | Ejecución Actual (`Evidencia-3`) | Práctica Anterior (`E5`) |
| :--- | :--- | :--- |
| **Número de Stages** | **10 stages completados** (IDs 0 al 9) en toda la aplicación (2 etapas iniciales de carga y 4 etapas por cada *micro-batch*)[cite: 3]. | **Vista parcial (Stage 2)** en el DAG de ejecución por lotes; no se visualiza el listado global de etapas, aunque corresponde a una única ejecución estática[cite: 4]. |
| **Shuffle Write** | **1040.0 B** (13 registros) por cada etapa de agregación (`Stage 3` y `Stage 7`), sumando **2080.0 B** en total[cite: 2, 3]. | **1.4 KiB** (1433.6 B, 13 registros) registrados en el *Stage 2*[cite: 4]. |
| **Shuffle Read** | **1040.0 B** (13 registros) leídos en las etapas posteriores (`Stage 4` y `Stage 8`), totalizando **2080.0 B**[cite: 2, 3]. | No visible en la captura del *Stage 2* (etapa productora del *shuffle*)[cite: 4]. |

#### Análisis de Resultados

* **Comportamiento del Shuffle:** En la ejecución actual, el volumen de datos transferidos por *micro-batch* es ligeramente menor (**1040.0 B** frente a **1.4 KiB**) para la misma cantidad de registros (13), lo que refleja una serialización más compacta en la agregación (`HashAggregate`)[cite: 2, 3, 4]. Además, el cruce con los datos estáticos evita un *shuffle* masivo gracias al uso de `BroadcastHashJoin` (`BroadcastExchange` de 1040.0 KiB y 1025.0 KiB), manteniendo el tráfico de red en niveles mínimos[cite: 2].
* **Incremento de Stages:** Mientras que la práctica anterior ejecutaba un flujo finito por lotes, la aplicación actual mantiene una consulta continua que genera un nuevo conjunto de *jobs* y *stages* por cada intervalo de procesamiento (`batch = 0` y `batch = 1`), explicando el incremento hasta las **10 etapas** registradas[cite: 3, 4].

---

### Fuentes

[1] Apache Software Foundation, "Web UI - Spark 4.3.0 Documentation," *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html
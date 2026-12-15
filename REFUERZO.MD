**Autores:** Manuel Álvarez Estévez y Manuel Pablo Picón

---

### ¿Ha aplicado Catalyst un `BroadcastHashJoin` automáticamente sobre `catalogo_rutas`? ¿Por qué es preferible frente a un `SortMergeJoin` en un entorno de streaming?

Sí, Catalyst ha aplicado automáticamente un `BroadcastHashJoin` sobre `catalogo_rutas` [1]. Esto mismo se puede comprobar en la pestaña **SQL / DataFrame** de la Spark Web UI que se ha evidenciado en este mismo repositorio.

Es preferible usar esta técnica porque, en un entorno de *Streaming* como este, los datos llegan sin parar en micro-lotes pequeños (como los 5 registros inyectados de prueba). Un `SortMergeJoin` obligaría a redistribuir ambos conjuntos de datos por la red (*Shuffle*) y a ordenarlos (*Sort*) en cada micro-lote, añadiendo una latencia innecesaria para un catálogo que apenas ocupa unos pocos kilobytes.

En cambio, el `BroadcastHashJoin` envía una copia del catálogo completo a la memoria de todos los ejecutores y resuelve el cruce localmente al instante, sin mover los datos del *stream* por la red [1].

---

### Comparativa de Ejecución en Spark Web UI

El análisis entre la ejecución actual (`StreamingEnriquecidosSQL`) y la práctica de la semana pasada muestra diferencias significativas en el volumen de intercambio de datos en red (*shuffle*) y la estructura de etapas (*stages*), principalmente por el cambio de procesamiento por lotes (*batch*) a flujos continuos y el uso de optimizaciones de *join* [2].

| Métrica | Ejecución Actual (`Evidencia-3`) | Práctica Anterior (`E5`) |
| :--- | :--- | :--- |
| **Número de Stages** | **10 stages completados** (IDs 0 al 9) en toda la aplicación (2 etapas iniciales de carga y 4 etapas por cada *micro-batch*). | **Vista parcial (Stage 2)** en el DAG de ejecución por lotes; no se visualiza el listado global de etapas, aunque corresponde a una única ejecución estática. |
| **Shuffle Write** | **1040.0 B** (13 registros) por cada etapa de agregación, sumando **2080.0 B** en total. | **1.4 KiB** (1433.6 B, 13 registros) registrados en el *Stage 2*. |
| **Shuffle Read** | **1040.0 B** (13 registros) leídos en las etapas posteriores, totalizando **2080.0 B**. | No visible en la captura |

<!-- Tabla en html para una ayuda de comprension teniendo ambas capturas por delante (Generado parcialmente con IA) -->
<table>
  <thead>
    <tr>
      <th align="center">Esta semana: Refuerzo E3</th>
      <th align="center">Semana anterior: E5</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td valign="top">
        <p><strong>Plan físico del JOIN</strong></p>
        <img src="refuerzo-evidencias/Evidencia-3-sql-dataframe-1.png" alt="Plan físico E3, parte 1" width="100%">
        <img src="refuerzo-evidencias/Evidencia-3-sql-dataframe-2.png" alt="Plan físico E3, parte 2" width="100%">
      </td>
      <td valign="top">
        <p><strong>Auditoría de Spark Web UI</strong></p>
        <img src="evidencias/E5_Auditoria_spark_web_ui.png" alt="Evidencia E5 de la semana anterior" width="100%">
      </td>
    </tr>
  </tbody>
</table>


#### Análisis de Resultados

* **Comportamiento del Shuffle:** En la ejecución actual, el volumen de datos transferidos por *micro-batch* es ligeramente menor (**1040.0 B** - **1.4 KiB**) para la misma cantidad de registros (13), lo que refleja una serialización más compacta en la agregación (`HashAggregate`). Además, el cruce con los datos estáticos evita un *shuffle* masivo usando `BroadcastHashJoin`, manteniendo el tráfico de red en niveles mínimos.
* **Incremento de Stages:** Mientras que la práctica anterior ejecutaba un flujo finito por lotes, la aplicación actual mantiene una consulta continua que genera un nuevo conjunto de *jobs* y *stages* por cada intervalo de procesamiento, explicando el incremento hasta las **10 etapas** registradas [2].

---

## Evidencias

### Evidencia 1:

![Cuarentena y KPI de integridad](refuerzo-evidencias/Evidencia-1.png)

### Evidencia 2:

![Enriquecimiento Stream-Static](refuerzo-evidencias/Evidencia-2.png)

### Evidencia 3:

![Auditoría de Join y Shuffle](refuerzo-evidencias/Evidencia-3-sql-dataframe-1.png)

![Auditoría de Join y Shuffle - continuación](refuerzo-evidencias/Evidencia-3-sql-dataframe-2.png)

### Evidencia 3 (Stages):

![captura de la pestaña SQL / DataFrame o Stages](refuerzo-evidencias/Evidencia-3-stages.png)


---

### Referencias

[1] The Apache Software Foundation, «Performance Tuning - Spark SQL, DataFrames and Datasets Guide», *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html#join-strategy-hints. [Accedido: 11-dic-2026].

[2] Apache Software Foundation, «Web UI - Spark Documentation,» *Apache Spark Documentation*. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html

# Implementación — FINAL 9/12/2026

Este documento registra lo que se ejecutó en Google Colab y en AstraDB para la entrega final.

## Resumen

• Se procesaron tres CSV maestros a Bronze, se leyó el conjunto de eventos JSONL mediante Structured Streaming y se generaron Silver, cuarentena y el mart Gold `org_daily_usage_by_service`. 
• Registramos la implementación ejecutada en Google Colab y Astra DB, las validaciones realizadas y los pendientes para completar la reproducibilidad y el gobierno de datos.

• AstraDB se creó como base Serverless no vectorial. 

• Desde Colab se validó la conexión usando un token de aplicación y un Secure Connect Bundle almacenados fuera del notebook. 

## Matriz de cumplimiento


| Componente mínimo | Evidencia/resultado observado | Estado |
|---|---|---|
| Correcciones y arquitectura | Se aclaró la separación Landing/Raw y Bronze y se ajustó el requisito de consulta de top servicios por organización. El diagrama de diseño representa el flujo batch/streaming y serving. | Actualizado en el diseño; falta adjuntar la evidencia de ejecución al repo |
| Batch a Bronze | `customers_orgs.csv`: 80 filas; `users.csv`: 800; `billing_monthly.csv`: 240. Se escribieron en Parquet con esquema explícito y columnas `ingest_ts`, `ingest_date`, `source_file`, particionadas por `ingest_date`. | Ejecutado y validado |
| Streaming a Bronze | 120 archivos JSONL, 43.200 eventos de entrada. La corrida final con watermark de 60 días escribió 43.200 eventos. Se verificó `event_id` distinto para los 43.200 del input y cero `event_id` nulos en la salida. | Ejecutado y validado para este dataset |
| Silver y enriquecimiento | 41.162 eventos quedaron en Silver después del control de unidad y del join con organizaciones; 2.038 registros fueron enviados a cuarentena. Silver se enriqueció con atributos de organización. | Ejecutado y validado |
| Calidad | 0 `event_id` nulos; 0 `org_id` sin correspondencia; 211 costos menores que -0,01 marcados como anomalía; 2.038 eventos con `value` presente y `unit` faltante enviados a cuarentena. | Ejecutado y validado |
| Gold | 11.050 grupos de organización, fecha y servicio; la suma de `events_count` es 41.162. Se representaron 206 anomalías de costo en Gold. | Ejecutado y validado |
| Serving Cassandra/AstraDB | Base activa; conexión Colab correcta; keyspace `cloud_provider` confirmado; sentencia de creación condicional de `org_daily_usage_by_service` ejecutada. Se cargaron y verificaron filas. | Ejecutado y validado |
| Consultas CQL y resultados | Se ejecutaron dos consultas desde Colab contra Astra DB. La primera consultó costos y requests diarios de networking para org_kdgigatj entre el 18 y el 31/08/2025. La segunda obtuvo los costos diarios por servicio; Python los acumuló para calcular el Top 5. La tabla contiene 11.050 filas, sin errores de carga, verificadas en 160 particiones. | Completo |
| Analítica o ML | Se aplicó el método IQR por servicio sobre los costos diarios de Gold. Se analizaron 11.050 filas y se identificaron 417 casos (3,77 %): compute 96, storage 88, networking 77, database 72, analytics 43 y genai 41. Son casos para revisión, no errores confirmados. | Ejecutado y validado |
| Quickstart, notebook E2 y evidencia | Quickstart actualizado. Notebook E2 ejecutado de punta a punta en Colab. Evidencias de carga en Astra DB, recarga idempotente, consultas CQL, análisis IQR y validaciones finales incorporadas al repositorio. | Completo |
| Gobierno de datos | El notebook contiene la implementación, las consultas y las validaciones; evidencia en las rutas del repositorio. | Completo |


## Alcance implementado y no implementado

Se completó la ingesta de tres CSV maestros a Bronze y el procesamiento de 43.200 eventos JSONL con Structured Streaming y watermark de 60 días. El pipeline generó 41.162 filas Silver y 2.038 registros en cuarentena, y construyó un mart Gold de uso y costo diario con 11.050 filas.

El mart se cargó en Astra DB. Se ejecutaron dos consultas CQL desde Colab, se probó la recarga idempotente y la ejecución completa del notebook finalizó correctamente. También se aplicó un análisis IQR por servicio sobre Gold: se evaluaron 11.050 filas y se detectaron 417 casos de costo diario inusualmente alto para revisión.


## Flujo implementado

```text
CSV (3 maestros) ── batch PySpark ──> Bronze Parquet
JSONL (43.200 eventos) ── Structured Streaming ──> Bronze Parquet
Bronze ── reglas de calidad y join con organizaciones ──> Silver + cuarentena
Silver ── agregación diaria por organización y servicio ──> Gold
Gold ──> Astra DB ──> consultas CQL desde Colab
Gold ──> análisis estadístico IQR por servicio
```

Los archivos de origen se mantienen en Landing/Raw. Bronze registra los datos tipados y los metadatos de ingesta. Silver conserva los eventos utilizables, marca anomalías y separa los registros que incumplen la regla de unidad. Gold genera una fila por organización, día y servicio.


## Parámetros y decisiones observadas

- **Watermark:** se usó 60 días en la corrida final para abarcar el rango temporal del dataset reproducido. Con 1 día, el procesamiento de archivos fuera del orden de event-time dejó una salida parcial de 7.811 eventos. El valor de 60 días es una decisión que se tomo para poder abarcar todo el rango de registros. En producción se debería establecer el retraso máximo aceptable con el negocio y medir el costo de estado.
- **Deduplicación:** `event_id` se utilizó como identificador del evento. En la entrada del dataset no se observaron duplicados: 43.200 identificadores distintos para 43.200 eventos. Por eso, en esta muestra no se cuantificó una reducción por deduplicación. La deduplicación queda como protección para reintentos y duplicados futuros.
- **Anomalías de costo:** los valores menores que -0,01 se conservaron con marca para revisión, no se descartaron automáticamente. Gold representa 206 anomalías; cinco de los 211 eventos marcados no aparecen allí porque también fueron enviados a cuarentena por falta de unidad. Esta marca de eventos con costo negativo es distinta de la detección IQR sobre costos diarios Gold, que identificó 417 casos estadísticos.
- **Unidad faltante:** 2.038 eventos tenían `value` presente y `unit` faltante. Se separaron en cuarentena; no se afirmaron como registros limpios de Silver.
- **Carga idempotente a Astra DB:** se reejecutó la carga del mismo Gold con las mismas claves. Astra mantuvo 11.050 filas antes y después, sin errores; las filas existentes se actualizaron por su clave primaria, sin duplicarse.

## Serving en AstraDB

La siguiente tabla se diseñó para el patrón de consulta de uso/costo por organización y período mensual. La partición usa `(org_id, usage_month)` y las filas se ordenan por fecha y servicio.

```sql
CREATE TABLE IF NOT EXISTS cloud_provider.org_daily_usage_by_service (
    org_id text,
    usage_month text,
    usage_date date,
    service text,
    org_name text,
    daily_cost_usd double,
    requests double,
    genai_tokens bigint,
    carbon_kg double,
    events_count int,
    cost_anomaly_events int,
    PRIMARY KEY ((org_id, usage_month), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);
```

La conexión probada desde Colab utiliza el Cassandra Python driver. El token se guarda en Colab Secrets (`ASTRA_TOKEN`) y el SCB permanece como archivo privado de la sesión


### Consultas CQL ejecutadas desde Colab contra Astra DB

```sql
# Consulta 1: costos y requests diarios por organización y servicio
cql1 = f"""
SELECT usage_date, service, daily_cost_usd, requests
FROM {tabla}
WHERE org_id = ? AND usage_month = ?
  AND usage_date >= ? AND usage_date <= ?
"""
```
```sql
# Consulta 2: obtiene costos diarios por servicio;
# Python calcula después el acumulado y el Top 5
cql2 = f"""
SELECT service, daily_cost_usd, usage_date
FROM {tabla}
WHERE org_id = ? AND usage_month = ?
  AND usage_date >= ? AND usage_date <= ?
"""
```
**Top 5 por costo acumulado:** compute 327,1048; database 275,8585; genai 99,0054; analytics 91,0621; networking 59,5151. La acumulación se realizó en Python sobre las filas devueltas por CQL.

### Consulta 3 — Mart de tickets y SLA

Se construyó el mart Gold `tickets_by_org_date`, con una fila por organización y fecha. El agregado conserva el total de tickets y calcula tickets críticos, incumplimientos de SLA, tickets elegibles, tasa diaria de incumplimiento y CSAT cuando está disponible.

El mart contiene 944 filas diarias. La validación contra Silver confirmó 1.000 tickets, 56 críticos, 95 incumplimientos de SLA y 1.000 tickets elegibles. No se encontraron claves diarias duplicadas.

El mart se cargó en `cloud_provider.tickets_by_org_date`: 944 filas enviadas, 0 errores y 944 filas verificadas en 305 particiones. La clave primaria es `((org_id, ticket_month), ticket_date)`, lo que permite consultar una organización por mes y rango de fechas.

La consulta CQL de tendencia diaria utiliza `org_id`, `ticket_month` y un rango de `ticket_date`. En la evidencia para `org_kdgigatj`, entre el 2 y el 31 de agosto de 2025, se observó un ticket crítico el 9 de agosto y un incumplimiento de SLA el 20 de agosto. Ese día la tasa fue 1/1 (100%).

### Consulta 4 — Mart de revenue mensual

Se construyó el mart Gold `revenue_by_org_month`, con una fila por organización y mes. La carga en `cloud_provider.revenue_by_org_month` envió 240 filas sin errores; la verificación encontró 240 filas distribuidas entre 80 organizaciones.

El revenue neto se calcula como subtotal en USD menos créditos en USD. Los impuestos se informan por separado y se suman al revenue neto para obtener el total facturado. Se usó el tipo de cambio de origen para ARS y EUR; para USD se aplicó tipo de cambio 1 porque los valores fuente no eran 1. Los créditos nulos se tomaron como cero para el cálculo y se mantuvo un contador para identificarlos. Los subtotales negativos se conservaron.

La consulta CQL por organización y rango de meses devolvió los importes mensuales normalizados. Para `org_5935a0l7`, entre junio y agosto de 2025, se verificaron subtotales en USD de 678,43; 1.328,13 y 610,56, respectivamente. Los impuestos fueron 142,47; 278,91 y 128,22. En los tres meses se registró un crédito nulo y un ajuste de tipo de cambio USD.


### Consulta 5 — Consumo GenAI y costo diario

La consulta recupera los tokens GenAI y el costo diario desde `cloud_provider.org_daily_usage_by_service`, filtrando por organización, mes y rango de fechas. El servicio `genai` se filtra en el cliente después de recuperar las filas, dado que la clave de Astra permite restringir el rango sobre `usage_date`.

```sql
SELECT usage_date, service, genai_tokens, daily_cost_usd
FROM cloud_provider.org_daily_usage_by_service
WHERE org_id = ? AND usage_month = ?
  AND usage_date >= ? AND usage_date <= ?
```
## Pendientes para cerrar la entrega

- [x] Cargar Gold en Astra DB y validar las filas.
- [x] Ejecutar las dos consultas CQL y conservar sus resultados.
- [x] Probar la recarga idempotente.
- [x] Incorporar el análisis IQR y las validaciones finales.
- [x] Completar la ejecución del notebook desde una sesión limpia.
- [x] Incorporar o confirmar el notebook E2 y las evidencias en el repositorio.
- [x] Completar la propuesta de gobierno formal de datos.
## Protección de credenciales

No incluir en el repositorio ni en capturas el valor del token, el Secure Connect Bundle, variables de entorno con secretos ni celdas de salida que revelen credenciales. El nombre del secreto puede documentarse; su valor no.

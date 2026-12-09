# Cloud Provider Analytics

Proyecto integrador de Minería de Datos II — ISTEA, 2C 2026.

## Integrante

Dadino Cristian

## Objetivo

Construir un MVP reproducible para integrar fuentes batch CSV y eventos JSONL, procesarlos con PySpark y publicar métricas de uso y costos para consultas analíticas.

## Estado



```diff
2026/11/18:

Se finalizo con la carga de datos a AStraDB y las consultas CQL posterior a la hora de entrega.

2026/12/09:
Se ejecuto nuevamente el Data Serving para poder comprobar idempotencia, terminar los pendientes y también avanzar con las correcciones y sugerencias del profesor.
  ```

## Documentación

- [Diseño del proyecto](docs/diseno.md)
- [Perfilado de datos](docs/perfilado_datos.md)
- [Avance e implementación de la segunda entrega](docs/implementacion_parcial2.md)

## Fuentes

Los CSV y archivos JSONL se entregan como dataset del proyecto y no se incluyen en este repositorio. Consultar `docs/perfilado_datos.md` para el inventario y los hallazgos observados.

## Evidencias

La carpeta `evidencia/` conserva capturas de la exploración de la primera entrega y `evidencia2/` la segunda.

## Reproducibilidad
Quickstart 
— exploración de datos (correccion parcial 1)
1. Descargar el ZIP del dataset provisto para el proyecto.
2. Abrir evidencia/exploracion_de_datos.ipynb en Google Colab.
3. Ejecutar las celdas en orden y cargar el ZIP cuando el notebook lo solicite.
4. Revisar las salidas de perfilado: 7 CSV, 4.112 filas CSV y 43.200 eventos JSONL.
El dataset no está incluido en este repositorio; debe obtenerse desde el material provisto.

### Quickstart — FINAL

1. Obtener el dataset desde el material provisto por la materia; no está incluido en este repositorio.
2. Abrir [`evidencia3_final/3) final_mineria_comprobaciones_finales`](evidencia3_final/3) final_mineria_comprobaciones_finales) en Google Colab.
3. Cargar o montar las fuentes donde espera encontrarlas el notebook y ejecutar las celdas en orden.
4. Para las celdas de Serving, reanudar Astra DB si está hibernada, configurar `ASTRA_TOKEN` en Colab Secrets y cargar el SCB cuando Colab lo solicite.
5. Verificar las salidas finales: Silver 41.162, cuarentena 2.038, Gold 11.050, cero claves nulas y duplicadas, 417 casos IQR y resultados de las consultas CQL.

El token y el SCB son privados: no se incluyen en el repositorio.


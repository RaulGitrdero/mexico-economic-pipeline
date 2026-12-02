# Arquitectura del pipeline

El proyecto procesa microdatos de la ENOE y series económicas públicas de México con Python, PySpark y Parquet. El flujo se organiza en tres capas: Bronce para la ingesta, Plata para la limpieza y la integración, y Oro para los indicadores que utiliza el análisis de la Actividad 12.

## Flujo de datos

```mermaid
flowchart TD
    B["Bronce · ENOE, INPC, IGAE y SHCP"]
    P["Plata · Panel ENOE–INPC"]
    I["Plata · Serie IGAE preparada"]
    G["Oro · Tablas analíticas"]
    A["Consumo · Consultas y visualizaciones"]

    B -->|ENOE e INPC| P
    B -->|IGAE| I
    P --> G
    I --> G
    G --> A
```

La SHCP se procesa en Bronce. Su serie queda disponible como producto de ingesta y está fuera de las tablas analíticas de la Actividad 12.

## Bronce — Ingesta

Los notebooks de ingesta leen los archivos de origen y generan salidas en Parquet. Esta capa conserva los datos necesarios para repetir las transformaciones posteriores.

| Fuente | Datos procesados | Uso en el flujo |
| --- | --- | --- |
| ENOE | Microdatos laborales y sociodemográficos | Base del análisis de empleo e ingreso laboral. |
| INPC | Serie mensual de precios al consumidor | Deflactación del ingreso laboral. |
| IGAE | Serie mensual de actividad económica | Contexto macroeconómico para el análisis. |
| SHCP | Series de finanzas públicas | Salida de ingesta en Bronce. |

Consulta la [documentación de fuentes](fuentes.md) para ver la cobertura y el alcance de cada conjunto de datos.

## Plata — Limpieza e integración

1. Se seleccionan las variables de la ENOE, se homologan nombres y tipos entre periodos y se aplican las reglas de limpieza y validación.
2. Se prepara el INPC para integrarlo con la ENOE por año y trimestre. El índice de precios permite expresar los ingresos nominales en pesos constantes.
3. Se escribe el panel integrado en `data/silver/panel_enoe_inpc/`.
4. Se prepara la serie del IGAE para su uso en el análisis de actividad económica.

El panel de Plata conserva la granularidad de los registros laborales de la ENOE. El año y el trimestre funcionan como llave para incorporar el índice de precios del periodo.

## Oro — Tablas analíticas

La construcción de Oro reutiliza el panel de Plata y las series macroeconómicas preparadas. Las tablas se escriben en `data/gold/` y contienen los agregados que utiliza el análisis de la Actividad 12.

Entre los indicadores analizados están el ingreso laboral real y la brecha salarial por sexo. El IGAE aporta el contexto para comparar indicadores laborales con la evolución de la actividad económica.

## Consumo analítico

El notebook de análisis lee las tablas Parquet de Oro y genera las consultas, comparaciones, correlaciones y visualizaciones de la Actividad 12. Si las tablas ya están generadas, se puede ejecutar el notebook de análisis directamente.

## Orden de ejecución

1. Ejecutar la ingesta de las fuentes requeridas.
2. Limpiar los microdatos de la ENOE y preparar las series económicas.
3. Generar el panel ENOE–INPC en Plata.
4. Construir las tablas analíticas en Oro.
5. Ejecutar el notebook de consumo.

Consulta el [README del proyecto](../README.md) para acceder a los notebooks, las instrucciones de ejecución y los resultados. La [evidencia de la Actividad 11](evidencia_pipeline.md) documenta el flujo de ingesta, limpieza e integración.
```

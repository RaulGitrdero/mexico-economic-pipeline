# Mexico Economic Pipeline

**Proyecto Integrador · Procesamiento de Grandes Bases de Datos**  
**Maestría en Ciencia de los Datos · CUCEA · Universidad de Guadalajara**  
**Semestre 2026-B**

Pipeline reproducible en PySpark para analizar la evolución del empleo, del ingreso laboral real y de la brecha salarial por sexo en México. El proyecto utiliza microdatos de la ENOE y series del INPC y del IGAE. También procesa series de finanzas públicas de la SHCP en la etapa de ingesta.

## Problema y objetivo

Los microdatos laborales se publican por trimestre, mientras que las series de precios y actividad económica se publican por mes. Para analizarlos en conjunto, el pipeline homologa los periodos, valida las llaves de integración y expresa el ingreso laboral en pesos constantes del cuarto trimestre de 2018.

El objetivo es generar un conjunto analítico reproducible, desde la preparación de los archivos originales hasta las tablas e indicadores que se utilizan en las visualizaciones.

## Fuentes de datos

| Fuente | Institución | Frecuencia de origen | Uso en el proyecto |
| --- | --- | --- | --- |
| Encuesta Nacional de Ocupación y Empleo (ENOE) | INEGI | Trimestral | Fuente principal de microdatos sobre empleo, ingresos y características de la población. Se utilizan los módulos SDEM y COE1. |
| Índice Nacional de Precios al Consumidor (INPC) | INEGI | Mensual | Se agrega por trimestre y se utiliza para expresar los ingresos en pesos constantes de T4-2018. |
| Indicador Global de la Actividad Económica (IGAE) | INEGI | Mensual | Complementa el análisis con indicadores de actividad económica. |
| Finanzas públicas | SHCP | Mensual | Las series de ingresos y gasto público se procesan en Bronce. |
| Registros de puestos de trabajo afiliados | IMSS | Mensual | Fuente candidata para contrastar tendencias del empleo formal en una ampliación del proyecto. |

El IMSS permite comparar tendencias del empleo formal, pero su unidad de registro es el puesto afiliado y su cobertura excluye el empleo informal. Quedó fuera del pipeline de la Actividad 12 porque una comparación directa con la población ocupada de la ENOE mezclaría universos distintos.

Consulta las variables, los criterios de integración y el alcance de cada fuente en [Fuentes de datos](docs/fuentes.md).

## Arquitectura del pipeline

```mermaid
flowchart TD
    A["Fuentes oficiales: ENOE, INPC, IGAE y SHCP"] --> B["Preparación: extracción y normalización UTF-8 de la ENOE"]
    B --> C["Bronce: ingesta y almacenamiento en Parquet"]
    C --> D["Plata: limpieza de la ENOE e integración trimestral"]
    D --> E["Oro: agregados e indicadores"]
    E --> F["Consumo: análisis y visualizaciones"]
```

| Etapa | Archivo principal | Resultado |
| --- | --- | --- |
| Preparación | [Instructivo de normalización UTF-8](docs/normalizacion_utf8.md) | Extracción de los módulos SDEM y COE1 y normalización de la codificación. |
| Bronce | [Ingesta general](notebooks/ingesta_general.ipynb) | Archivos Parquet por fuente. La ENOE se valida por trimestre. |
| Plata | [Limpieza ENOE](notebooks/05_limpieza_enoe.ipynb) | Microdatos con tipos homologados, validación de duplicados, filtros de población y tratamiento de valores faltantes. |
| Plata | [Integración](notebooks/06_integracion.ipynb) | Panel por persona y trimestre. Incluye el ingreso laboral real, calculado con el INPC trimestral. |
| Oro | [Capa Oro](notebooks/07_capa_oro.ipynb) | Cinco tablas agregadas para consultar indicadores laborales y macroeconómicos. |
| Consumo | [Análisis de la capa Oro](notebooks/08_analisis_gold.ipynb) | Consultas, gráficos e interpretación a partir de las tablas Oro. |

Las salidas se guardan localmente en Parquet. El particionamiento por año permite a Spark leer los años pertinentes cuando la consulta aplica ese filtro. Para incorporar un nuevo trimestre, se agregan los archivos de origen y se ejecutan las etapas en orden, verificando los conteos por periodo antes de regenerar los indicadores.

El diseño general se describe en [Arquitectura del pipeline](docs/arquitectura.md).

## Actividades del proyecto

| Actividad | Trabajo realizado | Evidencia |
| --- | --- | --- |
| **10 · Estandarización** | Organización de carpetas, documentación de fuentes y arquitectura, asignación de roles y convenciones de colaboración. | [Arquitectura](docs/arquitectura.md) · [Roles](docs/roles.md) · [Contribución](CONTRIBUTING.md) |
| **11 · Pipeline modular** | Preparación de archivos, ingesta, limpieza e integración en PySpark. | [Ejecución y evidencia](docs/evidencia_pipeline.md) · [PR de normalización](https://github.com/RaulGitrdero/mexico-economic-pipeline/pull/6) · [PR de la Actividad 11](https://github.com/RaulGitrdero/mexico-economic-pipeline/pull/8) |
| **12 · Consumo analítico** | Ejecución del flujo de punta a punta, generación de tablas Oro, análisis, visualización y validación de indicadores. | [Notebook de análisis](notebooks/08_analisis_gold.ipynb) · [Instructivo y hallazgos](docs/instructivo_y_hallazgos_enoe.md) · [Figuras](reports/figures/) |

<!-- Actividad 12: agregar el enlace directo al Pull Request revisado antes de la entrega. -->

## Dataset final y capa de consumo

El panel de Plata se almacena en `data/silver/panel_enoe_inpc/`. Su granularidad es **persona × trimestre** y contiene, entre otras variables, año, trimestre, sexo, edad, escolaridad, ingreso laboral, factor de expansión `fac` e ingreso laboral real. La cobertura de la ENOE es de **2005 a 2026**, con **85 trimestres** en la corrida documentada.

La capa Oro reutiliza el panel y las series macroeconómicas para generar los siguientes conjuntos en `data/gold/`.

| Tabla | Granularidad | Uso |
| --- | --- | --- |
| `salario_real` | Año, trimestre, sexo, escolaridad y grupo de edad | Evolución del ingreso real y comparaciones entre grupos. |
| `empleo_sector` | Año, trimestre, sexo y sector | Distribución sectorial del empleo. |
| `macro_trimestral` | Año y trimestre | Inflación y crecimiento de la actividad económica. |
| `brecha_salarial` | Año, trimestre y grupo de edad | Diferencias de ingreso laboral entre hombres y mujeres. |
| `kpi_anual` | Año | Consulta conjunta de ingreso, desocupación, participación económica, inflación, IGAE y brecha salarial. |

El ETL calcula el ingreso real y los indicadores ponderados con `fac`. El notebook de consumo lee las tablas Oro y calcula las comparaciones, correlaciones y visualizaciones utilizadas en el análisis.

## Preguntas analíticas y resultados

| Pregunta | Consulta reproducible en el notebook de análisis | Hallazgo |
| --- | --- | --- |
| ¿Cómo cambió el poder adquisitivo del ingreso laboral? | Comparar el ingreso real promedio ponderado por año. | Pasó de aproximadamente **$7,276 en 2005** a **$7,790 en 2026**, un aumento de **7.1%** entre los periodos observados. |
| ¿Se redujo la brecha salarial por sexo? | Comparar los ingresos reales promedio ponderados de hombres y mujeres y expresar la diferencia como proporción del ingreso de los hombres. | La brecha pasó de **24.93% a 21.56%**, una disminución de **3.37 puntos porcentuales**. |
| ¿Cómo se relaciona la actividad económica con el ingreso laboral real? | Comparar las variaciones anuales del IGAE y del ingreso real en los periodos disponibles. | La evolución de ambas series difiere en distintos periodos. La correlación describe una asociación y por sí sola no establece un efecto causal. |

Los montos están expresados en **pesos mensuales constantes de T4-2018**. Las gráficas y el desarrollo de los resultados se encuentran en [Figuras](reports/figures/) y en el [Instructivo y hallazgos](docs/instructivo_y_hallazgos_enoe.md).

## Validaciones y limitaciones

- **Cobertura y duplicados.** La corrida corregida documenta **27,050,840 filas** en Bronce para la ENOE y **25,142,635 filas** después de la limpieza en Plata. Se verifican los conteos por trimestre y la unicidad de las llaves.
- **Integración.** La unión con el INPC trimestral conserva las **25,142,635 filas** de Plata. El conteo antes y después permite comprobar que el cruce no multiplica registros.
- **Contraste con INEGI.** Para 2026-T2, la corrida obtuvo una tasa de desocupación de **2.60%**, frente a **2.7%** en la cifra oficial de referencia.
- **Cobertura temporal.** La serie de la ENOE tiene un faltante en **2020-T2** y un cambio de levantamiento a partir de **2020-T3**. Para 2026 se utilizan los trimestres disponibles en la corrida, por lo que la comparación anual debe leerse como parcial.
- **Interpretación.** Los promedios de ingreso corresponden al universo definido en los notebooks. La brecha salarial es descriptiva y el IGAE se utiliza como indicador agregado de contexto.

## Cómo ejecutar el proyecto

1. Clona el repositorio y trabaja en la rama `dev`.

   ```bash
   git clone --branch dev https://github.com/RaulGitrdero/mexico-economic-pipeline.git
   cd mexico-economic-pipeline
   ```

2. Prepara Python, Java y Jupyter según la [guía de contribución](CONTRIBUTING.md). Instala las dependencias declaradas en [`requirements.txt`](requirements.txt).

   ```bash
   python -m pip install -r requirements.txt
   ```

3. Descarga los archivos oficiales indicados en [Fuentes de datos](docs/fuentes.md). Para colocar los archivos en las rutas locales esperadas y preparar los CSV de la ENOE, sigue el [instructivo de ejecución](docs/instructivo_y_hallazgos_enoe.md).
4. Ejecuta los notebooks en este orden.

   1. [Ingesta general](notebooks/ingesta_general.ipynb)
   2. [Limpieza de la ENOE](notebooks/05_limpieza_enoe.ipynb)
   3. [Integración](notebooks/06_integracion.ipynb)
   4. [Capa Oro](notebooks/07_capa_oro.ipynb)
   5. [Análisis de la capa Oro](notebooks/08_analisis_gold.ipynb)

5. Verifica las salidas con la [evidencia del pipeline](docs/evidencia_pipeline.md) y consulta las [figuras del proyecto](reports/figures/). Si ya tienes los Parquet de Oro, puedes ejecutar directamente el notebook de análisis.

Los archivos originales y los Parquet se generan localmente. Consulta [`.gitignore`](.gitignore) para las reglas de exclusión del repositorio.

## Organización del repositorio

| Ruta | Contenido |
| --- | --- |
| `data/` | Estructura para los datos de origen y las salidas locales por capa. |
| [`scripts/`](scripts/) | Utilidades para extraer y normalizar los archivos de la ENOE. |
| [`notebooks/`](notebooks/) | Implementación del pipeline y del consumo analítico. |
| [`src/`](src/) | Estructura de paquetes definida para organizar el código del proyecto. |
| [`docs/`](docs/) | Arquitectura, fuentes, instrucciones, evidencia y documentación del equipo. |
| [`reports/figures/`](reports/figures/) | Visualizaciones del análisis. |
| `output/` | Directorio previsto en la estandarización inicial para resultados generados. |

## Equipo y colaboración

| Integrante | Rol principal | Rol secundario |
| --- | --- | --- |
| Raúl Cordero Villalobos | Developer | Documentation Lead |
| Sergio Delgadillo Domínguez | Technical Reviewer | Developer |
| Juan Manuel Seimandi Gollaz | Documentation Lead | Technical Reviewer |

- [Roles y responsabilidades](docs/roles.md)
- [Guía de contribución](CONTRIBUTING.md)
- [Bitácora de revisiones](docs/bitacora_code_reviews.md)
- [Guía de optimización](docs/guia_optimizacion.md)

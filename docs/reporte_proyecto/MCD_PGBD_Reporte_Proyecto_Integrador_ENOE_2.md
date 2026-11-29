# Reporte Proyecto Integrador: Pipeline ENOE y Análisis Gold

**Universidad de Guadalajara — CUCEA · Maestría en Ciencia de los Datos**
**Integrantes:** Raúl Cordero Villalobos, Sergio Delgadillo Domínguez y Juan Manuel Seimandi Gollaz · **Materia:** Procesamiento de Grandes Bases de Datos · **Fecha:** 28 de noviembre de 2026
**Repositorio:** `RaulGitrdero/mexico-economic-pipeline`

## Introducción.

**Explicación del flujo completo y análisis de resultados (versión corregida y validada).**

Este reporte documenta el **Proyecto Integrador** del equipo: un pipeline ETL construido con **PySpark** que procesa los microdatos de la **Encuesta Nacional de Ocupación y Empleo (ENOE)** del INEGI de 2005 a 2026 y los cruza con el **Índice Nacional de Precios al Consumidor (INPC)**, el **Indicador Global de la Actividad Económica (IGAE)** y las finanzas públicas de la **SHCP**. Tuvo dos objetivos:
1. Construir una arquitectura de datos reproducible por capas (Bronce → Plata → Oro) que procese 85 trimestres de microdatos en una sola computadora.
2. Responder tres preguntas económicas sobre el mercado laboral mexicano:

- **P1.** ¿Cómo ha evolucionado el poder adquisitivo de los trabajadores entre 2005 y 2026?
- **P2.** ¿Ha disminuido la brecha salarial de género?
- **P3.** ¿El crecimiento económico (IGAE) se traduce en mejor bienestar laboral?

**Esta versión sustituye a la del 27 de noviembre de 2026.** Al validar contra las cifras oficiales del INEGI se encontraron diez errores en los notebooks; se corrigieron y el pipeline se volvió a ejecutar completo. El detalle de cada error está en el documento complementario *Reporte de Correcciones del Pipeline ENOE*. Ahora el pipeline reproduce las cifras oficiales:
- **tasa de desocupación de 2.60%** frente al 2.7% del INEGI (2T-2026);
- **participación económica de 58.93%** frente al 59.1%;
- **1.60 millones de desocupados** frente a 1.6 millones.

Todas las cifras monetarias son **pesos mensuales constantes, base cuarto trimestre de 2018 (T4-2018)**. Los promedios están **ponderados con el factor de expansión `fac`**, de modo que representan a la población y no solo a la muestra.

# 1.-Arquitectura general del pipeline.

El proyecto sigue la **arquitectura Medallion** vista en clase. Cada capa tiene una responsabilidad distinta y se guarda como **Parquet**, un formato columnar comprimido con Snappy. Cada notebook lee la salida del anterior sin volver a procesar los CSV originales.

![Figura 1. Flujo completo del pipeline con las cifras de la corrida corregida.](figs/00_pipeline.png)

| Capa | Notebook / script | Entrada | Salida | Responsabilidad |
|---|---|---|---|---|
| Fuentes | Descarga INEGI / SHCP | Portales oficiales | 85 ZIP ENOE + CSV INPC, IGAE, SHCP | Datos originales, sin modificar (solo locales, no se suben al repositorio) |
| Pre-Bronce | `scripts/extraer_enoe.py`, `scripts/normalizar_utf8.py` | 85 ZIP | 170 CSV en UTF-8 sin BOM | Extraer solo COE1/SDEM y homogeneizar el *encoding* |
| Bronce | `ingesta_general.ipynb` | CSV normalizados | Parquet ENOE, INPC, IGAE, SHCP | Ingesta fiel a la fuente, idempotente y validada |
| Plata | `05_limpieza_enoe.ipynb` | Bronce ENOE | `data/silver/enoe` | Tipos, criterio de población del INEGI, nulos |
| Plata | `06_integracion.ipynb` | Plata ENOE + INPC + IGAE | `data/silver/panel_enoe_inpc` | Join y deflactación (salario real) |
| Oro | `07_capa_oro.ipynb` | Panel Plata | 5 tablas en `data/gold/` | Agregados ponderados y KPIs |
| Consumo | `08_analisis_gold.ipynb` | Tablas Oro | 8 figuras + hallazgos | Visualización e interpretación |

> **Por qué Medallion y no un solo notebook:** separar las capas permite volver a correr una etapa sin repetir las anteriores. Así se corrigió la capa Oro sin volver a leer los ZIP. Cada capa es además un punto de control de calidad, con conteos que deben cuadrar entre entrada y salida.
>
> **Privacidad y volumen:** por indicación del profesor, las bases de datos no se versionan. `data/` está en el `.gitignore` y cada integrante reproduce el pipeline localmente con los mismos scripts y notebooks.

# 2.-Etapa 0: Scripts de extracción y normalización de los datos.

Los CSV de la ENOE **no tienen una codificación homogénea**: unos vienen en UTF-8, otros en UTF-8 con BOM y otros en Windows-1252 (cp1252). El equipo agregó dos scripts de preparación al repositorio (carpeta `scripts/`) para resolverlo en el origen.

| Script | Qué hace | Resultado |
|---|---|---|
| `extraer_enoe.py` | Recorre los ZIP y extrae solo las tablas principales COE1 y SDEM, sin catálogos ni bitácoras. Reconoce los 3 formatos de nombre que usó el INEGI entre 2005 y 2026 y reporta los trimestres faltantes. | 85 ZIP procesados; único faltante: **2020-T2** (el INEGI no levantó la ENOE por la pandemia) |
| `normalizar_utf8.py` | Detecta UTF-8, UTF-8 con BOM, cp1252 o latin-1 y convierte a **UTF-8 sin BOM** por bloques de 1 MB, con escritura atómica (archivo temporal + `os.replace`). Verifica la salida y avisa si detecta *mojibake*. | 170 archivos: **65 convertidos**, 105 ya en UTF-8, **0 errores** |

> **Hallazgos de encoding:** 34 archivos traían **BOM** (2016-T1 a 2019-T4 y 2022-T2) y 31 archivos SDEM venían en **cp1252**. El BOM se pega al nombre de la primera columna, que es una llave del join. En la versión original, leer en latin1 convertía el BOM en `ï»¿r_def` y el join de 2019-T3 y 2019-T4 devolvía 0 filas sin ningún error.
>
> **Integración automática al pipeline:** la ingesta incluye una celda de preparación (4.0). Esa celda verifica que existan los CSV extraídos y que ninguno traiga BOM ni esté fuera de UTF-8; si hace falta, ejecuta los scripts y se detiene si fallan. En la corrida corregida, los **85 trimestres se leyeron desde los CSV normalizados en UTF-8**.
>
> **Lo que no se corrigió (a propósito):** las descripciones `cs_p21_des` y `cs_p23_des` usan "Ë" donde debería ir "Ó". El error viene del INEGI; se documentó y no se alteró, para no modificar el dato de origen.

# 3.-Etapa 1: Capa Bronce (`ingesta_general.ipynb`).

La ingesta lee las cuatro fuentes, unifica nombres de columna en minúsculas, agrega `anio` y `trimestre` y escribe Parquet particionado por `anio`. En Bronce **no se limpia**: se conserva el dato como llegó, con el principio de *detectar antes de decidir*.

| Fuente | Registros en Bronce | Observación |
|---|---|---|
| ENOE (COE1 + SDEM) | **27,050,840 filas**, 44 columnas, 488.8 MB | **85 trimestres**, 0 duplicados por llave |
| INPC | 1,988 filas (7 subíndices mensuales) | Se usa "Precios al Consumidor (INPC)" (general) |
| IGAE | 1,612 filas (1993 a 2026) | Incluye 2023–2025, que el INEGI marca como preliminares (`2023P`) |
| SHCP | 878 filas, 1990-01 a 2026-07 | Ingresos y gasto públicos |

> **Tres garantías de la ingesta corregida:**
> 1. **Idempotencia.** La carpeta Parquet se borra al inicio, así que correr la ingesta varias veces siempre da el mismo resultado. La versión original escribía en modo `append` y acumulaba de 3 a 5 copias por trimestre (108.4 millones de filas).
> 2. **Llaves homogéneas.** Todo se lee como texto y las 13 llaves se normalizan (`'01'` → `'1'`).
> 3. **Validación por trimestre.** Un join vacío o con más filas que SDEM se reporta como advertencia, en lugar de imprimir "OK".

# 4.-Etapa 2: Capa Plata, limpieza (`05_limpieza_enoe.ipynb`).

Esta etapa convierte el Bronce en un conjunto confiable. Primero se mide (nulos, duplicados, rangos) y después se transforma.

| Paso | Operación Spark | Efecto medido |
|---|---|---|
| Validación de entrada | `count`, `isNull`, `min/max` con `cast` | 0 nulos en columnas clave; `ing7c` va de 0 a 7 (es un **rango** de salarios mínimos, no pesos) |
| Casting de tipos | `withColumn(...cast(IntegerType/DoubleType))` | 18 columnas a entero, 5 a *double* |
| Duplicados | `dropDuplicates(13 llaves + anio + trimestre)` | **0 duplicados**: la ingesta ya no genera copias |
| Criterio de población del INEGI | `filter(r_def = 00, c_res ∈ {1,3}, 15 ≤ eda ≤ 98)` | 1,908,205 registros fuera del universo → **25,142,635 filas** |
| Códigos "no aplica" | `when(col < 0, NULL)` en ingresos y horas | Evita que `-1` distorsione los promedios |
| Llave temporal | `concat(anio, 'Q', trimestre)` | Columna `periodo` (ej. `2023Q2`) |
| Escritura | `partitionBy('anio').parquet` | 25,142,635 filas, 45 columnas, 475.6 MB |

> **Por qué el criterio del INEGI:** el INEGI calcula sus indicadores solo con entrevistas completas (`r_def = 00`) de residentes habituales (`c_res` 1 o 3) de 15 a 98 años. Con el mismo universo, nuestras cifras ponderadas son comparables con los boletines oficiales.
>
> **Distribución de la población de 15 años y más (ponderada con `fac`):** 57.40% ocupada, 2.32% desocupada, 6.48% no activa pero disponible para trabajar y 33.80% no activa ni disponible.

# 5.-Etapa 2: Capa Plata, integración (`06_integracion.ipynb`).

Aquí se cruza la ENOE (trimestral, a nivel persona) con el INPC (mensual). Antes del join hay que **igualar la granularidad**: el INPC se promedia por trimestre (95 trimestres) y después se une con un `left join` por `anio + trimestre`.

| Validación | Resultado | Lectura |
|---|---|---|
| Filas antes y después del join | 25,142,635 = 25,142,635 | **Sin *fan-out***: el INPC trimestral tiene una sola fila por llave |
| Filas sin INPC | 0 | Cobertura completa del deflactor |
| Duplicados por llave de persona | 0 | Granularidad persona × trimestre respetada |
| INPC base (T4-2018) | 102.2543 | Base de deflactación |
| Salario nominal promedio ponderado (ocupados con ingreso) | $6,259.66 | Todo el periodo |
| Salario real promedio ponderado, base T4-2018 | $6,762.32 | 10.7 millones de registros |

La fórmula central del proyecto es la **deflactación**:

`salario_real = ingocup × (INPC_base / INPC_trimestre)`

Esta fórmula expresa cada ingreso en pesos con el poder de compra de finales de 2018, de modo que un salario de 2005 y uno de 2026 se pueden comparar directamente. El panel final tiene 48 columnas y ocupa 507.5 MB.

> **Por qué un *left join*:** se conserva a toda persona encuestada aunque no hubiera deflactor. Si alguna fila quedara sin INPC, aparecería como `NULL` y se detectaría, en lugar de desaparecer en silencio como ocurriría con un *inner join*.

# 6.-Etapa 3: Capa Oro (`07_capa_oro.ipynb`).

La capa Oro reduce 25 millones de filas a tablas pequeñas, ya agregadas y listas para graficar. Es la capa de **consumo analítico (OLAP)**.

| Tabla Gold | Filas × columnas | Granularidad | Uso |
|---|---|---|---|
| `salario_real` | 5,079 × 10 | año, trimestre, sexo, escolaridad (5 niveles), edad | Evolución del salario y retornos a la educación |
| `empleo_sector` | 1,190 × 8 | año, trimestre, sexo, sector (catálogo ENOE) | Estructura sectorial del empleo |
| `macro_trimestral` | 87 × 7 | año, trimestre | Inflación y crecimiento del IGAE, calculados desde sus fuentes |
| `brecha_salarial` | 425 × 6 | año, trimestre, grupo de edad | Brecha de género (*pivot* Hombre/Mujer) |
| `kpi_anual` | 22 × 17 | año | Tabla maestra: salario, desocupación, participación, inflación, IGAE, brecha |

> **Decisiones metodológicas de la capa Oro:**
> - **Ocupados y desocupados con `clase2`.** `clase1` mide población activa e inactiva y sirve para la tasa de participación.
> - **Promedios ponderados** `Σ(x·fac)/Σ(fac)`; `n_ocupados` es población estimada (Σ `fac`).
> - **Catálogos oficiales de la ENOE** para sector (`rama`, 7 categorías) y escolaridad (`cs_p13_1`, 5 niveles).
> - **INPC e IGAE calculados desde sus fuentes**, no desde el panel de personas, para no depender de los trimestres que tiene la ENOE.
>
> **Técnicas Spark:** `groupBy().agg()` con sumas ponderadas y `percentile_approx`; `pivot('sexo')` para la brecha; funciones de ventana `lag()` sobre `Window.orderBy(...)` para las variaciones anuales.

# 7.-Análisis Gold: hallazgos y fundamento económico.

Esta sección es el núcleo del reporte. Cada hallazgo presenta **el dato, la evidencia y la explicación económica**. Los datos vienen de `kpi_anual` y de las figuras del `08_analisis_gold`.

## Hallazgo 1. El poder adquisitivo tardó 18 años en recuperarse

![Figura 2. Evolución del salario real promedio 2005–2026, total y por sexo (notebook 08).](figs/01_salario_real.png)

| Periodo | Salario real (inicio → fin) | Cambio | Lectura económica |
|---|---|---|---|
| 2005–2007 | $7,276 → **$7,498** | +3.1% | Expansión previa a la crisis |
| 2007–2014 | $7,498 → **$6,156** | **−17.9%** | Crisis global y estancamiento posterior |
| 2014–2018 | $6,156 → $6,270 | +1.9% | Recuperación mínima |
| 2018–2026 | $6,270 → **$7,790** | **+24.2%** | Recuperación impulsada por la política de salario mínimo |
| **2005–2026** | $7,276 → $7,790 | **+7.1%** | Ganancia neta modesta en 21 años |

> **Lectura de los datos:** el salario real promedio de **2025 ($7,516) fue el primero en superar el de 2007**, y apenas por 0.2%. Durante 18 años el trabajador promedio no pudo comprar más que antes de la crisis financiera global.
>
> **Principio económico, rigidez nominal y ajuste vía precios:** en 2009 el IGAE cayó 6.05% y el salario real 5.96%, con una inflación de 5.31%. Los salarios nominales casi nunca bajan; cuando cae la demanda de trabajo, el ajuste llega por la inflación, que erosiona el salario real, y por un cambio en la composición del empleo hacia puestos peor pagados.
>
> **Principio económico, política salarial institucional:** el repunte desde 2019 coincide con aumentos al salario mínimo muy por encima de la inflación: 16.2% en 2019, 20% en 2020, 15% en 2021, 22% en 2022, 20% en 2023, 20% en 2024, 12% en 2025 y 13% en 2026 (CONASAMI). El salario mínimo funciona como un **piso que empuja la distribución hacia arriba** (efecto faro). El Hallazgo 7 muestra que ese impulso se concentra en los niveles educativos bajos.

## Hallazgo 2. Nueve de veintiún años con pérdida de poder adquisitivo

![Figura 3. Inflación anual frente a la variación del salario real (notebook 08).](figs/03_inflacion_salario.png)

| Año | Inflación anual | Var. salario real | Contexto |
|---|---|---|---|
| 2008 | 5.12% | −2.73% | Choque de precios de alimentos y energía |
| 2009 | 5.31% | **−5.96%** | Crisis financiera global (IGAE −6.05%) |
| 2010–2014 | 3.4–4.2% | −0.8% a −4.3% cada año | Recuperación del PIB sin recuperación salarial; 2014 fue el peor (−4.29%) |
| 2017 | **6.04%** | −1.48% | Liberalización de los precios de las gasolinas |
| 2022 | **7.89%** (máximo del periodo) | **−0.26%** | La inflación pospandemia absorbió el aumento de 22% al salario mínimo |
| 2023–2024 | 5.55% y 4.72% | **+4.93% y +5.60%** | Los mayores avances reales de la serie |

> **Lectura de los datos:** hubo pérdida de poder adquisitivo en **2008 a 2014, 2017 y 2022**. En 2022 la inflación más alta del periodo neutralizó el aumento de 22% al salario mínimo para el trabajador promedio. En 2023 y 2024, con la inflación a la baja y nuevos aumentos de 20%, el salario real creció como en ningún otro año.
>
> **Principio económico, salario real = salario nominal / nivel de precios:** el salario real cae cuando los precios suben más rápido que el salario nominal. La inflación funciona como un **impuesto implícito** sobre quienes tienen ingresos fijos, y pega más a los hogares de menores ingresos, que gastan una mayor parte de su ingreso en alimentos y energía. Entre 2005 y 2026 el INPC aumentó **145%**: sin deflactar, cualquier comparación salarial habría sido engañosa.

## Hallazgo 3. La brecha de género se redujo, pero persiste y crece con la edad

![Figura 4. Salario real de hombres y mujeres y brecha porcentual (notebook 08).](figs/02_brecha.png)

| Indicador | 2005 | 2026 | Cambio |
|---|---|---|---|
| Salario real, hombres (≈, de la figura) | ≈$8,000 | ≈$8,560 | ≈+7% |
| Salario real, mujeres (≈, de la figura) | ≈$6,005 | ≈$6,715 | ≈+12% |
| Brecha (% del salario masculino) | **24.93%** | **21.56%** | −3.4 puntos |
| Brecha mínima del periodo | 20.11% en 2020 | | Efecto composición (Hallazgo 6) |
| Brecha promedio 2005–2026 | 22.6% | | |

**Brecha por grupo de edad, T1-2005 (ponderada):**

| 15–24 | 25–34 | 35–44 | 45–54 | 55+ |
|---|---|---|---|---|
| 13.9% | 20.8% | 26.6% | 31.8% | **46.3%** |

> **Lectura de los datos:** el salario de las mujeres creció más que el de los hombres, y la brecha bajó 3.4 puntos. Aun así, en 2026 una trabajadora gana en promedio **unos $1,850 menos al mes**. La brecha se multiplica por más de tres entre los más jóvenes (13.9%) y los mayores de 55 años (46.3%).
>
> **Principio económico, capital humano y penalización por maternidad:** según la teoría del capital humano (Becker, Mincer), el salario crece con la experiencia acumulada. Las interrupciones de la carrera asociadas a la crianza reducen esa acumulación en las mujeres, y por eso la brecha se amplía con la edad. A esto se suma la **segregación ocupacional**: las mujeres se concentran en sectores y puestos peor pagados y trabajan menos horas remuneradas. En el comercio, por ejemplo, las mujeres trabajaban 40.3 horas a la semana frente a 48.1 de los hombres (T1-2005).
>
> **Precaución metodológica:** es una brecha **no ajustada** de ingreso mensual. No controla horas, ocupación ni sector, así que no mide discriminación pura. También hay **sesgo de selección**: las mujeres que participan en el mercado laboral no son una muestra aleatoria del total.

## Hallazgo 4. Desocupación real: la crisis de 2009 dejó una cicatriz de cinco años y la pandemia sacó gente de la fuerza laboral

![Figura 5. Participación económica y tasa de desocupación, ponderadas con fac.](figs/12_participacion_desocupacion.png)

| Indicador | 2005 | 2009 | 2014 | 2018 | 2020 | 2026 | INEGI 2T-2026 |
|---|---|---|---|---|---|---|---|
| Tasa de desocupación | 3.55% | **5.38%** | 4.84% | 3.29% | 4.36% | **2.60%** | 2.7% |
| Tasa de participación | 59.27% | 59.91% | 59.82% | 59.64% | **57.70%** | 58.93% | 59.1% |
| Ocupados (millones) | 41.2 | 44.7 | 48.6 | 53.2 | 53.0 | 59.8 | |
| Desocupados (millones) | 1.51 | 2.54 | 2.47 | 1.81 | 2.42 | **1.60** | 1.6 |

> **Lectura de los datos:** la desocupación saltó a 5.38% en 2009 y se mantuvo cerca de 5% hasta 2014: el mercado laboral tardó **cinco años** en recuperarse de la crisis. En 2026 está en **2.60%, el mínimo de la serie**.
>
> **Principio económico, histéresis:** después de una recesión profunda el desempleo puede quedarse alto aunque la economía ya crezca. Quienes llevan tiempo sin empleo pierden habilidades y contactos y les cuesta más reinsertarse.
>
> **Principio económico, trabajadores desalentados:** en 2020 el IGAE cayó 8.01%, pero la desocupación solo subió a 4.36%, porque la **participación se desplomó a 57.70%, el mínimo de la serie**. Muchas personas no se contaron como desempleadas porque dejaron de buscar trabajo y pasaron a la población inactiva. En México, el mercado laboral se ajusta sobre todo por **salida de la fuerza laboral y por informalidad**, no por desempleo abierto. Por eso la tasa de desocupación mexicana es baja comparada con otros países: tener empleo no garantiza un buen empleo.

![Figura 6. Tasa de desocupación 2005–2026 (notebook 08).](figs/06_desocupacion.png)

## Hallazgo 5. Curva de Phillips salarial: cuando baja el desempleo, suben los salarios reales (r = −0.76)

![Figura 7. Tasa de desocupación frente a la variación del salario real, 2006–2026.](figs/11_phillips_salarial.png)

| Relación | r de Pearson | Lectura |
|---|---|---|
| Desocupación vs. variación del salario real | **−0.76** | Fuerte: más desempleo, menor crecimiento salarial |
| Desocupación vs. inflación de precios | −0.23 | Débil: curva de Phillips de precios aplanada |

> **Lectura de los datos:**
> - **2009–2014:** desocupación cercana a 5% y salarios reales cayendo.
> - **2023–2026:** desocupación de 2.6% a 2.8% y los mayores aumentos salariales de la serie.
>
> **Principio económico, curva de Phillips:** A. W. Phillips (1958) documentó originalmente una relación inversa entre el desempleo y el crecimiento de los **salarios**: un mercado laboral apretado da poder de negociación a los trabajadores. Nuestros datos reproducen esa relación con fuerza. La versión moderna, entre desempleo e **inflación de precios**, sale débil, lo que es consistente con una curva aplanada: la literatura lo atribuye a expectativas de inflación ancladas por el régimen de metas de inflación del Banco de México.
>
> **Precaución:** son 21 observaciones anuales. La correlación muestra asociación, no causalidad, y en 2019–2026 el salario mínimo actúa al mismo tiempo que el bajo desempleo.

## Hallazgo 6. Crecer no basta: el salario siguió al ciclo hasta 2018 y luego se separó

![Figura 8. Ciclo económico frente al salario real, en tasas y en niveles (notebook 08).](figs/07_igae_salario.png)

| Medida | Periodo | r de Pearson | Interpretación |
|---|---|---|---|
| Niveles (IGAE vs. salario real) | 2005–2026 | −0.08 | Sin relación en niveles |
| Tasas de crecimiento | 2006–2026 | +0.09 | Débil en todo el periodo |
| Tasas de crecimiento | 2006–2018 | **+0.55** | El salario seguía al ciclo antes de 2019 |

> **Lectura de los datos:** entre 2005 y 2022 el IGAE creció **28.5%** mientras el salario real **cayó 9.8%**. Hasta 2018 los dos se movían juntos año con año: en 2009 ambos se desplomaron. Después la relación se rompe en dos momentos:
> - **2020, efecto composición:** el IGAE cayó 8.01% y el salario promedio *subió* 2.69%. Perdieron el empleo sobre todo los trabajadores de menor ingreso; al salir de la muestra, subió el promedio de quienes se quedaron. **Un promedio puede subir aunque nadie esté mejor.**
> - **2023–2024, política salarial:** el salario creció más que la economía, impulsado por el salario mínimo.
>
> **Principio económico, desacoplamiento productividad–salario:** la economía produjo más, pero la ganancia tardó en llegar al salario. La literatura lo atribuye a una menor participación del trabajo en el ingreso, al bajo poder de negociación y a la informalidad, que mantiene una oferta de trabajo abundante. Desde 2023 esa brecha se está cerrando: en 2026 el IGAE acumula +35.6% y el salario +7.1% frente a 2005.
>
> **Principio estadístico, correlación espuria:** correlacionar series con tendencia en niveles puede producir relaciones engañosas. Lo correcto es trabajar con **tasas de crecimiento**.

## Hallazgo 7. Compresión salarial: los menos educados ganaron y los más educados perdieron

![Figura 9. Salario real por nivel educativo (notebook 08).](figs/08_escolaridad.png)

| Nivel educativo | 2007 | Mínimo | 2026 | Cambio |
|---|---|---|---|---|
| Posgrado | ≈$25,800 | ≈$15,250 (2022) | ≈$17,050 | **≈−41%** de 2007 a 2022 |
| Licenciatura | ≈$14,350 | ≈$9,830 (2022) | ≈$11,000 | **≈−31%** de 2007 a 2022 |
| Normal / técnica | ≈$8,900 | ≈$7,050 (2017) | ≈$8,130 | ≈−21% de 2007 a 2017 |
| Sin instrucción / primaria | ≈$4,960 | ≈$4,270 (2014) | ≈$5,490 | **≈+29%** de 2014 a 2026 |
| Razón licenciatura / primaria | ≈2.9 | | ≈2.0 | La prima educativa se redujo un tercio |

*Valores aproximados, leídos de la Figura 9.*

> **Principio económico, retornos decrecientes a la educación:** la caída de los salarios con estudios superiores coincide con lo documentado por Campos-Vázquez, López-Calva y Lustig: en México han caído los retornos a la educación universitaria porque la oferta de egresados creció más rápido que la demanda de trabajo calificado.
>
> **Principio económico, compresión desde abajo:** desde 2014, y con fuerza desde 2019, la base de la distribución sube por los aumentos al salario mínimo. La desigualdad salarial baja por dos caminos distintos: los de abajo ganan y los de arriba pierden.

## Hallazgo 8. Estructura sectorial: crece el empleo en servicios y el campo sigue siendo el peor pagado

![Figura 10. Salario real por sector en 2026 (notebook 08, catálogo oficial de rama).](figs/05_salario_sector.png)

| Sector (catálogo ENOE) | Salario real 2026 | Relación con el agropecuario |
|---|---|---|
| Otros (incluye gobierno) | $12,861 | 2.6× |
| Servicios | $8,649 | 1.8× |
| Construcción | $8,478 | 1.7× |
| Manufactura | $7,970 | 1.6× |
| Comercio | $6,823 | 1.4× |
| **Agropecuario** | **$4,857** | 1.0× |

![Figura 11. Ocupados por sector, índice relativo al año máximo de cada sector (notebook 08).](figs/04_heatmap_sector.png)

> **Principio económico, dualidad productiva:** el agropecuario paga en promedio **38% de lo que paga "Otros"** y 56% de lo que pagan los servicios. Es la marca de una economía dual: un sector moderno (manufactura de exportación, servicios formales, gobierno) convive con un sector tradicional de baja productividad, alta informalidad y autoempleo.
>
> **Principio económico, cambio estructural (terciarización):** en la Figura 11 el empleo en **servicios** pasa de ~55% de su máximo en 2005 a 100% en 2026, es decir, casi se duplica. **Construcción, manufactura y comercio** también crecen, mientras el **agropecuario** se mantiene estable. Es el patrón clásico del desarrollo: el empleo migra del campo hacia la industria y los servicios.
>
> **Para revisar:** la categoría "No especificado" crece desde 2022, posiblemente por cambios en la clasificación de la encuesta. Conviene vigilarla como control de calidad.

# 8.-Calidad de datos: correcciones aplicadas y validación.

La revisión de resultados contra las cifras oficiales del INEGI detectó diez errores en los notebooks. **Ninguno estaba en los datos del INEGI.** Todos se corrigieron; el detalle de cada uno está en el *Reporte de Correcciones del Pipeline ENOE*.

| # | Error | Tipo | Corrección |
|---|---|---|---|
| 1 | `clase1` usada como ocupado/desocupado | Interpretación | `clase2` para desocupación; `clase1` para participación |
| 2 | Promedios sin factor de expansión | Método | Ponderación con `fac` |
| 3 | Catálogo de `rama` de 11 sectores | Interpretación | Catálogo ENOE de 7 categorías |
| 4 | Salarios en cero en el promedio por sector | Método | Filtro `salario_real > 0` en todas las tablas |
| 5 | "Posgrado" incluía licenciatura | Interpretación | 5 niveles según `cs_p13_1` |
| 6 | Ingesta en modo `append` (3 a 5 copias por trimestre) | Código | Ingesta idempotente |
| 7 | Llaves con formatos distintos | Código | Lectura como texto y llaves normalizadas |
| 8 | BOM en encabezados (2019-T3 y 2019-T4 con 0 filas) | Código | CSV normalizados a UTF-8 + limpieza de BOM de respaldo |
| 9 | Indicadores macro desde el panel; años `2023P` | Método / código | INPC e IGAE desde sus fuentes; año extraído con regex |
| 10 | Etiqueta "correlación positiva" fija | Código | Etiqueta según el signo |

| Validación contra el INEGI (2T-2026) | Pipeline | INEGI |
|---|---|---|
| Tasa de desocupación | 2.60% | 2.7% |
| Tasa de participación económica | 58.93% | 59.1% |
| Población desocupada | 1.60 millones | 1.6 millones |

> **Reproducibilidad:** el pipeline corregido se ejecutó dos veces de punta a punta en una copia limpia del repositorio. Las dos corridas produjeron exactamente las mismas cifras y las mismas 8 figuras, idénticas byte por byte.
>
> **Por qué el Bronce bajó de 1.85 GB a 489 MB:** el tamaño por fila es el mismo (≈18–19 bytes). Simplemente ya no hay copias duplicadas. El encoding no influye, porque Parquet siempre guarda el texto en UTF-8.

# 9.-Análisis adicionales que el proyecto no está considerando.

Al revisar las columnas que el pipeline **ya tiene**, se identificaron análisis que se pueden hacer sin descargar datos nuevos:

| # | Análisis | Pregunta que responde | Variables disponibles | Por qué importa |
|---|---|---|---|---|
| 1 | **Serie trimestral de la pandemia** | ¿Cuánto cayó el empleo por sector del 1T al 3T de 2020? | `empleo_sector` (trimestral) | El promedio anual atenúa la caída; el 2T-2020 no existe |
| 2 | **Brecha de género por hora** | ¿Qué parte de la brecha se debe a la jornada y no al pago? | `ingocup`, `hrsocup`, `sex` | Si la brecha por hora es menor que la mensual, parte de la brecha es de horas |
| 3 | **Informalidad** | ¿Los ocupados sin seguridad social explican el estancamiento salarial? | `seg_soc`, `pos_ocu` | La informalidad oficial es de 55.1% (2T-2026); es el canal de ajuste del Hallazgo 4 |
| 4 | **Ocupados que ganan hasta un salario mínimo** | ¿Cuántos están en el piso salarial y cómo cambió desde 2019? | `ing7c` (rango en salarios mínimos) | Mide directamente el efecto del salario mínimo |
| 5 | **Distribución, no solo promedio** | ¿El aumento fue generalizado o concentrado? | `salario_real`, `fac`: deciles, razón p90/p10 | La compresión del Hallazgo 7 se ve mejor por deciles |
| 6 | **Índice salarial de composición fija** | ¿Cuánto del aumento de 2020 fue efecto composición? | Reponderar a la estructura de 2018 | Separa el cambio de salarios del cambio en quién trabaja |
| 7 | **Brecha productividad–salario** | ¿Cuánto creció la producción por ocupado frente al salario? | `igae_anual`, `n_ocupados` | Formaliza el desacoplamiento del Hallazgo 6 |
| 8 | **Análisis regional** | ¿El norte industrial y el sur se comportan distinto? | `ent` (32 entidades) | Salario, desocupación e informalidad por estado |
| 9 | **Finanzas públicas (SHCP)** | ¿La política fiscal fue contracíclica en 2009 y 2020? | Ingresos y gasto (ya en Bronce) | **Los datos de la SHCP se ingieren pero no se usan en Oro** |
| 10 | **No respuesta de ingreso** | ¿Cuántos ocupados reportan ingreso 0 y cambia con el tiempo? | `ingocup = 0` con `clase2 = 1` | Una no respuesta creciente sesga los promedios |

**Ejemplo. Serie trimestral de ocupados por sector alrededor de la pandemia (celda nueva del 08):**

```python
trim = pd_empleo.groupby(['anio', 'trimestre', 'sector'])['n_ocupados'].sum().reset_index()
trim['periodo'] = trim['anio'] + (trim['trimestre'] - 1) / 4
fig, ax = plt.subplots(figsize=(13, 5))
for i, (sector, d) in enumerate(trim[trim['anio'].between(2018, 2022)].groupby('sector')):
    ax.plot(d['periodo'], d['n_ocupados'] / 1e6, marker='o', label=sector, color=COLORES[i])
ax.axvspan(2020.25, 2020.5, color='red', alpha=0.12)
ax.set_ylabel('Ocupados (millones)'); ax.legend(fontsize=8, ncol=2); plt.show()
```

> **Consideraciones de comparabilidad:** (1) de 2020-T3 a 2022-T4 la encuesta se levantó como **ENOE Nueva Edición** (ENOEN), con cambios operativos por la pandemia; (2) **2026 solo tiene dos trimestres**; (3) el deflactor es nacional, y la inflación que enfrenta cada hogar varía por región y nivel de ingreso.

# 10.-Conclusiones de los laboratorios.

El proyecto integró lo practicado en los laboratorios del curso. Estas son las lecciones que se volvieron concretas al trabajar con datos reales a escala:

- **Ingesta y *profiling* (laboratorio 5):** *detectar antes de decidir*. Los conteos sistemáticos antes y después de cada paso revelaron tanto las copias por re-ejecución como los trimestres perdidos por el BOM. Un notebook que imprime "OK" no prueba nada: la evidencia son los conteos.
- **El *encoding* es parte de la calidad de datos:** un carácter invisible (`ï»¿r_def`) eliminó dos trimestres completos sin generar ningún error. Resolverlo en el origen, con scripts reproducibles y verificados automáticamente desde la ingesta, es más confiable que parchearlo en cada notebook.
- **Modelo de ejecución de Spark (laboratorio 6):** la evaluación perezosa, los *shuffles* de `dropDuplicates` y `groupBy` y la elección entre *Sort-Merge Join* y *Broadcast Join* dejaron de ser teoría. Unir 25 millones de filas con 95 trimestres de INPC es el caso típico de *broadcast*. Además, la memoria del driver es un recurso finito: varias sesiones de Spark abiertas a la vez en una laptop de 16 GB pueden tirar el proceso.
- **Idempotencia (ACID y ACID 2.0, clase 12):** un proceso de carga debe poder repetirse sin cambiar el resultado. La ingesta original no lo era; hacerla idempotente fue la corrección con mayor impacto en los conteos (de 108 a 27 millones de filas).
- **Arquitectura Medallion y Parquet (clase 12):** las capas permitieron corregir Oro sin volver a ingerir los ZIP. El formato columnar con particiones por `anio` reduce la lectura a las columnas y años necesarios (*column pruning* y *partition pruning*).
- **OLTP frente a OLAP:** la capa Oro es una pequeña base OLAP: pocas filas, muy agregadas, pensadas para leerse muchas veces. Por eso el `08` corre en segundos.
- **Trabajo colaborativo con Git:** ramas por integrante, *pull requests* hacia `dev` y una bitácora de *code reviews*. La revisión entre pares también funciona como control de calidad de datos.

# 11.-Conclusiones del análisis.

1. **El poder adquisitivo tardó 18 años en recuperarse.** El salario real cayó 17.9% entre 2007 y 2014, y recién en 2025 superó el nivel de 2007. La ganancia neta 2005–2026 es de 7.1%.
2. **La recuperación reciente es sobre todo institucional.** El salario real creció 24.2% desde 2018, en paralelo a los aumentos al salario mínimo. En 2022 la inflación de 7.89% neutralizó ese impulso; en 2023 y 2024 se registraron los mayores avances de la serie.
3. **El mercado laboral apretado empuja los salarios.** La relación entre la desocupación y el crecimiento del salario real es fuerte (r = −0.76), como en la curva de Phillips original. La relación con la inflación de precios es débil, lo que es consistente con expectativas ancladas.
4. **México se ajusta por participación, no por desempleo.** La crisis de 2009 subió la desocupación a 5.38% durante cinco años. En la pandemia, la desocupación solo llegó a 4.36% porque la participación cayó a 57.70%. En 2026 la desocupación está en su mínimo (2.60%).
5. **Crecer no basta.** El IGAE creció 28.5% entre 2005 y 2022 mientras el salario real cayó 9.8%. El salario siguió al ciclo hasta 2018 (r = +0.55); después lo determinaron el efecto composición de 2020 y la política salarial.
6. **La brecha de género se redujo, pero lento.** Bajó de 24.93% a 21.56% y sigue siendo de unos $1,850 mensuales. Se multiplica por más de tres con la edad, lo que es consistente con la penalización por maternidad y la segregación ocupacional.
7. **La desigualdad salarial bajó por compresión.** El posgrado perdió ≈41% y la licenciatura ≈31% entre 2007 y 2022, mientras la primaria ganó ≈29% desde 2014.
8. **Persiste la dualidad productiva.** El empleo migra hacia los servicios, pero el agropecuario sigue pagando 38% de lo que paga el sector mejor remunerado.
9. **Lección metodológica:** un pipeline puede ejecutarse sin un solo error y aun así producir indicadores incorrectos. La validación contra estadísticas oficiales, la lectura del diccionario de datos y la ponderación correcta de la encuesta fueron las que llevaron al pipeline de una "desocupación de 40%" a reproducir al INEGI con una diferencia de una décima de punto. **Que el código corra es apenas el primer paso.**

# Referencias.

- INEGI. *Encuesta Nacional de Ocupación y Empleo (ENOE), segundo trimestre de 2026*. Boletín de indicador 503/26, 25 de agosto de 2026. https://www.inegi.org.mx/contenidos/saladeprensa/boletines/2026/enoe/enoe2026_08.pdf
- INEGI / IHSN. *Diccionario de datos ENOE: variable RAMA (SDEM)*. https://datacatalog.ihsn.org/catalog/7066/variable/F13/V1308?name=RAMA
- México, ¿cómo vamos? *Infografía Salario Mínimo 2026*. https://mexicocomovamos.mx/wp-content/uploads/2025/12/InfografiaMCV_SalarioMinimo_2026.pdf
- EY México. *Incremento de 13% a salarios mínimos en 2026*. https://www.ey.com/es_mx/technical/tax/boletines-fiscales/incremento-salarios-minimos-2026
- Phillips, A. W. (1958). *The Relation between Unemployment and the Rate of Change of Money Wage Rates in the United Kingdom, 1861–1957*. Economica, 25(100), 283–299.
- Campos-Vázquez, R., López-Calva, L. F. y Lustig, N. (2016). *Declining Wages for College-Educated Workers in Mexico*. Revista de Economía Mundial. https://www.redalyc.org/pdf/866/86647324005.pdf
- Notebooks del proyecto (`ingesta_general`, `05_limpieza_enoe`, `06_integracion`, `07_capa_oro`, `08_analisis_gold`), corrida corregida del 28 de noviembre de 2026, y documento complementario *Reporte de Correcciones del Pipeline ENOE*.

# Modelo de datos

[English](data-model.md) · **Español**

Este documento define **qué debe responder el pipeline** y **qué significa una fila en cada tabla**
(el grano). Todo lo demás (columnas a descargar, tablas, tests) sale de aquí.

## 1. Preguntas de negocio

El pipeline existe para responder estas cinco preguntas. Cada una es una consulta SQL en `analysis/`
con su resultado en el README.

| # | Pregunta | Columnas principales | La responde |
|---|---|---|---|
| Q1 | ¿Qué entidades públicas modifican más sus contratos después de firmados? | `estado_contrato`, `valor_del_contrato`, `dias_adicionados`, `fecha_de_fin_del_contrato` | `contract_history` + `dim_entity` |
| Q2 | ¿Cuántos días se les agregan a los contratos, por sector y tipo de contrato? | `dias_adicionados`, `sector`, `tipo_de_contrato` | `contract_history` (versión actual) |
| Q3 | ¿Qué tan rápido pagan las entidades? (pagado vs. valor del contrato durante su vida) | `valor_del_contrato`, `valor_facturado`, `valor_pagado` | `contract_history` |
| Q4 | ¿Por qué estados pasan los contratos y cuánto tiempo se quedan en cada uno? | `estado_contrato`, `ultima_actualizacion` | `fct_contract_changes` |
| Q5 | ¿Qué tan sucia está la fuente cada día? (duplicados, filas rechazadas, cambios que la fuente no fechó) | todas | `fct_daily_quality` |

### Cifra principal de cada pregunta
Cada respuesta termina en **una frase con un número real y medido** para el inicio del README.
Los valores `X` se llenan solo después de que el pipeline los mide. Ningún número es estimado ni inventado.

| # | Cifra principal (plantilla) |
|---|---|
| Q1 | "El X% de los contratos firmados en 2025 cambió después de firmado; las 10 entidades principales suman el Y% de todos los cambios." |
| Q2 | "Los contratos recibieron X días adicionales en promedio; en el sector S fueron Y días." |
| Q3 | "A los 6 meses, los contratos tenían pagado el X% de su valor (mediana)." |
| Q4 | "Los contratos pasan una mediana de X días en el estado S antes de cerrarse." |
| Q5 | "La fuente envía X filas duplicadas y Y cambios sin fecha por día; el pipeline no cuenta ninguno dos veces." |

### Cifras del pipeline (también para el README)
Medidas por el propio pipeline y guardadas en `fct_daily_quality` y en los logs de ejecución:

- Filas procesadas por ejecución y total de contratos seguidos.
- Cambios de contratos capturados desde la primera ejecución (historia que la fuente no guarda).
- Filas duplicadas bloqueadas y filas enviadas a cuarentena.
- Reconciliación: % de filas de la fuente explicadas (silver + cuarentena = raw).
- Tiempo y costo por ejecución ($0).
- Días de historia recolectados sin huecos.

> **Lo que los datos no demuestran.** Que un contrato se modifique o reciba días adicionales es
> normal en la contratación pública. Estos números describen hechos; no son evidencia de que algo se
> haya hecho mal.

## 2. Alcance (el slice)

Contratos con `fecha_de_firma >= 2025-01-01` (unos 2M de filas el 2026-11-10). Los cambios de esos
contratos se siguen para siempre, también después de 2025.

## 3. Tablas y grano

| Capa | Tabla | Grano: una fila = | Llave |
|---|---|---|---|
| raw | `raw/contracts/ingest_date=YYYY-MM-DD/*.parquet` | un registro **tal como lo devolvió la API** en un día de ingesta (puede tener duplicados) | ninguna (solo se agrega) |
| silver | `contracts_snapshot` | un contrato en un día de ingesta — **reducido**: solo las columnas que se siguen, el grupo de estado, `ultima_actualizacion`, banderas, `row_hash` y `full_hash` | `id_contrato`, `ingest_date` |
| silver | `contracts_attributes` | la **fila completa con tipos** de un contrato en un día en que fue nuevo o cambió en **cualquier** columna (`full_hash`). Día 1: todos los contratos. La fila más nueva de cada contrato = sus valores actuales. | `id_contrato`, `ingest_date` |
| silver | `contracts_quarantine` | un registro raw rechazado en un día de ingesta, con el motivo | `ingest_date`, `socrata_id` |
| silver | `contract_changes` | un contrato **nuevo, cambiado o desaparecido** frente al snapshot anterior (el primer día: todos los contratos, como `baseline`). Los contratos sin cambios no se guardan. Baseline + todos los eventos = la historia completa, así que los snapshots completos viejos se pueden borrar. | `id_contrato`, `ingest_date` |
| gold | `dim_contract` | un contrato: qué es y quién lo firmó (valores actuales, SCD Type 1). Une `contract_history` con las otras dimensiones. | `id_contrato` |
| gold | `dim_entity` | una entidad pública (valores actuales, SCD Type 1) | `entity_key` (de `codigo_entidad`) |
| gold | `dim_supplier` | un proveedor (valores actuales, SCD Type 1) | `supplier_key` (de `codigo_proveedor`) |
| gold | `dim_date` | un día del calendario | `date_key` |
| gold | `contract_history` | una **versión** de un contrato: un periodo en que sus columnas seguidas no cambiaron (SCD Type 2) | `version_key` (`id_contrato@valid_from`); `valid_from`, `valid_to`, `is_current` |
| gold | `fct_contract_changes` | un cambio detectado en un contrato (valor viejo → valor nuevo) | `id_contrato`, `changed_on`, `column_name` |
| gold | `fct_daily_quality` | un día de ingesta: filas recibidas, duplicados, rechazadas, cambiadas, nuevas | `ingest_date` |

### Columnas seguidas (abren una versión nueva en `contract_history`)
`estado_contrato`, `valor_del_contrato`, `valor_facturado`, `valor_pagado`,
`valor_pendiente_de_pago`, `dias_adicionados`, `fecha_de_fin_del_contrato`.

Un cambio en cualquier otra columna (por ejemplo, un error de digitación corregido en la descripción)
escribe una fila nueva en `contracts_attributes` (así `dim_contract` muestra el texto nuevo) pero
**no** abre una versión nueva. Razón: una versión debe significar un cambio de negocio, no ruido.

### Detección de cambios
**Versión 1: un snapshot completo del slice cada día**, y luego un hash por fila de las columnas
seguidas, comparado con el snapshot del día anterior.

¿Por qué no una descarga incremental con watermark (`ultima_actualizacion > última ejecución`)?
Medido el 2026-11-10:

| Año de firma | Contratos | Con `ultima_actualizacion` |
|---|---|---|
| 2025 | 1,017,076 | 632,595 (62%) |
| 2026 | 952,664 | 339,087 (36%) |

Cerca de **la mitad del slice no tiene fecha de cambio**, y el valor más nuevo tenía 5 días. Una
descarga incremental nunca vería los cambios de esos contratos. Solo comparar snapshots completos los
encuentra.

Costo de la descarga completa: una página de 50,000 filas (todas las columnas) tardó unos 46 s, así que
el slice (unos 2M de filas) toma más o menos 20–30 min por día. Está bien para un batch diario.

**Primera ejecución real (2026-11-10):** 1,969,740 filas escritas = 1,969,740 en la fuente
(diferencia 0), 79 páginas, 26.5 min, **526 MB** de Parquet (zstd). Dos columnas de texto libre son el
56% del tamaño: `objeto_del_contrato` (154 MB) y `descripcion_del_proceso` (138 MB). Eso es unos 16 GB
al mes, así que raw necesita una **política de retención**, decidida junto con la capa silver: guardar
el primer snapshot completo más una tabla diaria solo con las filas nuevas o cambiadas, y borrar los
snapshots completos después de unos 30 días.

**Snapshot reducido + delta de atributos (2026-11-27).** La descarga sigue siendo completa (la fuente
no puede decir qué cambió), pero silver ya no guarda cada fila completa cada día. Medido con datos
reales:

| | Antes | Después |
|---|---|---|
| Silver por día (11-26) | 466 MB (las 69 columnas, 2,013,363 filas) | ~120 MB de snapshot reducido + 18.5 MB de atributos (−70%) (84,538 filas: 5,611 nuevas + 78,927 cambiadas) |
| Filas que cambiaron en cualquier columna, por día | — | de 16,319 (11-23) a 125,779 (11-21, después de un hueco de 2 días): 1–6% |

- `full_hash` = todas las columnas **excepto `socrata_id`**: la fuente le da a cada fila un `:id` nuevo
  en cada recarga, y con él las 2,013,363 filas parecían cambiadas.
- El delta es exacto, así que no hace falta un snapshot completo semanal: el test de dbt
  `assert_attributes_match_latest_snapshot` revisa cada día que la fila de atributos más nueva de cada
  contrato tenga el mismo `full_hash` que el snapshot más nuevo.
- `int_contracts_latest` lee el delta (unos 2M de filas + ~5% por día) en vez de todos los snapshots
  (2M de filas por día).
- Los días dependen unos de otros (el delta compara con el snapshot anterior), así que silver se
  construye del más viejo al más nuevo. Un hueco se compara con el último snapshot que tengamos, igual
  que en la detección de cambios.

Versión 2 (una optimización, con una razón medida): agregar la descarga incremental y compararla con
el snapshot completo. El resultado ("el watermark solo pierde el X% de los cambios") va en el README.

## 4. Reglas de silver (del perfilado del día 1)

Perfil del snapshot raw del 2026-11-10 (1,969,740 filas), hecho con
`uv run python scripts/profile_raw.py`. Cada regla de abajo sale de un número medido.

**Principio:** la cuarentena es solo para filas que **no se pueden usar** (sin llave, o con un valor
que no convierte a su tipo). Las filas usables pero **sospechosas** se quedan en silver con una bandera
de calidad: la regla del curso "marca los valores atípicos, no los borres". Las métricas de gold
deciden si excluyen las filas marcadas, y lo dicen.

| Dimensión | Hallazgo (día 1) | Regla en silver |
|---|---|---|
| Unicidad | 111 `id_contrato` aparecen dos veces; **los 111 pares son idénticos** en todas las columnas menos `socrata_id` | Guardar una fila por `id_contrato` (el `socrata_id` más bajo, determinista). Si las copias alguna vez **difieren**, ambas van a cuarentena y falla el chequeo de calidad: no podemos saber cuál es la verdadera. |
| Validez | 0 valores fallan la conversión: todo el dinero es un decimal válido, todas las fechas son timestamps válidos | Tipos: dinero `DECIMAL(38,2)`, días `BIGINT`, fechas `TIMESTAMP`. Un valor que falla la conversión → cuarentena (se espera 0; un día con más de 0 significa que la fuente cambió). |
| Validez (rango) | Valores que convierten pero son imposibles: `valor_del_contrato` hasta 944 billones de pesos; `dias_adicionados` hasta 730,577 (2,000 años); `fecha_de_fin_del_contrato` del año 0025 al 5025; `fecha_de_inicio_del_contrato` desde 1899 | Banderas `flag_implausible_value`, `flag_implausible_date`. Los umbrales están en una tabla de configuración, no escondidos en el SQL. |
| Consistencia | `valor_pendiente_de_pago` < 0: 624 · pagado > valor del contrato: 623 · facturado > valor: 889 · fin antes del inicio: 618 · valor del contrato = 0: 10,182 | Banderas (`flag_paid_over_value`, `flag_end_before_start`, ...). Se cuentan cada día en `fct_daily_quality`. |
| Consistencia (estado) | 7 estados con mayúsculas mezcladas: `En ejecución` 950,165 · `Modificado` 490,778 · `Cerrado` 287,225 · `terminado` 187,965 · `Aprobado` 36,642 · `cedido` 13,514 · `Suspendido` 3,451 | Una tabla de mapeo (seed de dbt): texto raw → estado limpio → grupo (activo / cerrado). Un estado que no está en la tabla hace fallar un test: un estado nuevo lo clasifica una persona, no se adivina. |
| Consistencia (marcadores) | `ciudad` = "No Definido": 357,622 (18%) · `departamento`: 36,755 · `orden`: 2 · `tipodocproveedor`: 3,145 | "No Definido" → `NULL` en silver (lo desconocido es desconocido; una ciudad falsa se contaría como real). Gold lo muestra como "Sin definir". |
| Consistencia (mayúsculas) | `sector` mezcla "deportes" con "Educación Nacional" | Quitar espacios; guardar el texto original; comparar y agrupar sobre una llave normalizada. |
| Completitud | Nulos: `fecha_de_notificaci_n_de_prorrogaci_n` 93.6% · fechas de liquidación 88.7% · `ultima_actualizacion` 50.7% · `fecha_de_inicio_del_contrato` 1.9% · todas las demás columnas 0% | Obligatorias (nulo → cuarentena): `id_contrato`, `fecha_de_firma`, `valor_del_contrato`, `estado_contrato`. Todo lo demás puede ser nulo. |
| Distribución | `dias_adicionados` > 0 en 440,819 contratos (22.4%); mediana 60 días, p95 163 días | Línea base para alertas y para Q2. |
| Privacidad | `tipodocproveedor`: 86.6% "Cédula de Ciudadanía" → la mayoría de los proveedores son **personas**, no empresas | Confirma la regla: resultados por entidad, nunca por nombre de proveedor. |

**Primera construcción de silver (día 2026-11-10, 76 s):**
1,969,740 raw = 1,969,629 snapshot + 0 cuarentena + 111 copias duplicadas quitadas (0 duplicados en
conflicto). Banderas: valor cero 10,182 · facturado mayor al valor 889 · pendiente negativo 624 ·
pagado mayor al valor 623 · fin antes del inicio 618 · valor imposible 45 · fecha imposible 14.

Nota de diseño: una primera versión copiaba los 2M de filas a tablas temporales de DuckDB cinco veces
y corrió más de 10 minutos con 2.8 GB de RAM. La versión final usa vistas, una tabla de decisión pequeña
(id + guardar / duplicado / cuarentena) y escribe las salidas en streaming: 76 s.

## 5. Datos personales

Regla: los datos personales **se quitan en la ingesta** (el `$select` de la API pide solo las columnas
que necesitamos), así que nunca llegan al disco, al repo ni al README.

| Columnas | Decisión |
|---|---|
| `nombre_*`, `tipo_de_documento_*`, `n_mero_de_documento_*` del ordenador del gasto, el ordenador del pago y el supervisor | No se descargan |
| `nombre_representante_legal`, `identificaci_n_representante_legal`, `tipo_de_identificaci_n_representante_legal`, `g_nero_representante_legal`, `domicilio_representante_legal`, `nacionalidad_representante_legal` | No se descargan |
| `nombre_del_banco`, `tipo_de_cuenta`, `n_mero_de_cuenta` | No se descargan |
| `documento_proveedor` | No se descarga. `codigo_proveedor` (el código propio de SECOP) es la llave del proveedor: el 2026-11-10 estaba lleno en el 100% del slice, con 732,852 códigos distintos vs. 727,835 documentos distintos (casi 1 a 1). Así que no hace falta un hash del documento personal. (Un hash simple de una cédula de 10 dígitos se puede revertir probando todos los números; si algún día se necesita, usar un HMAC con una llave secreta del `.env`.) |
| `proveedor_adjudicado` (nombre del proveedor) | Se guarda solo localmente en silver (puede ser el nombre de una persona). El 2026-11-21, el 91% de los proveedores eran personas (cédula). **Gold (`dim_supplier`) muestra el nombre solo de empresas (NIT)**; las personas quedan con `supplier_kind = 'person'` y sin nombre. Un test de dbt (`assert_no_person_names_in_gold`) falla si el nombre de una persona llega a gold. El README muestra resultados por **entidad**, nunca por nombre de proveedor. |

## 6. Contrato de datos

Lo que esperamos de la fuente vive en un solo archivo:
[`src/secop_ledger/contracts/secop_contratos.yaml`](../src/secop_ledger/contracts/secop_contratos.yaml)
(forma inspirada en el Open Data Contract Standard v3, simplificada). Es un contrato **del lado del
consumidor**: SECOP no lo firma; deja escrito lo que este pipeline espera y se revisa todos los días.

| Qué contiene | Quién lo lee |
|---|---|
| Las 57 columnas, en el orden de raw, con `source_type` (Socrata) y `type` (silver: texto, dinero, entero, timestamp) | el `$select` del recolector, el escritor de raw, las conversiones de silver |
| `required_columns` (4) | la cuarentena de silver |
| `tracked_columns` (7), **en orden** (row_hash las une en este orden) | detección de cambios, SCD2 |
| `never_request` (las 20 columnas personales de la sección 5) | el recolector; el cargador rechaza una columna personal en la lista seleccionada |
| `placeholders` (`no definido`) | silver |
| `on_violation`, `quality` (volumen, frescura, reconciliaciones) | documentación de lo que el código hace cumplir |

**Chequeos.** Antes de cada descarga el recolector lee los metadatos del dataset (`dataTypeName` de
cada columna, 1 petición) y los compara con el contrato:

| Fuente vs. contrato | Qué pasa | Por qué |
|---|---|---|
| Falta una columna del contrato | **se detiene**, código de salida 1, nada descargado | el `$select` fallaría de todas formas |
| Una columna cambió de tipo (p. ej. `valor_pagado` número → texto) | **avisa**: el día se guarda, el cambio va al manifiesto (`contract.type_changes`) y los chequeos de datos envían un WARN (runbook `type-drift`) | raw guarda texto, así que nada se rompe en la ingesta; las conversiones y la cuarentena de silver deciden fila por fila. Un día no recolectado se pierde para siempre |
| Una columna nueva en la fuente | se ignora | solo pedimos lo que lista el contrato |

A mano, sin descargar: `uv run python -m secop_ledger.contract`.

**Dos ids son números en la fuente y texto en silver:** `codigo_entidad` y `nit_entidad`
(`source_type: number`, `type: text`). Son etiquetas; como números perderían los ceros a la izquierda.

**Versiones:** patch = redacción, minor = una columna opcional nueva o un tipo de fuente nuevo aceptado,
major = una columna quitada, renombrada o con otro tipo. La versión se escribe en cada manifiesto de raw
(`contract.version`), así cada día dice contra qué contrato se revisó.

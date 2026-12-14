# SECOP Ledger

[English](README.md) · **Español**

[![CI](https://github.com/JaimeGranados/secop-ledger/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/JaimeGranados/secop-ledger/actions/workflows/ci.yml)

Los contratos públicos de Colombia cambian después de firmados: su estado, los pagos, la fecha de fin
y el valor. La fuente pública muestra solo la versión de **hoy**, envía duplicados y no guarda historia.

**SECOP Ledger** es un pipeline batch diario que guarda la **historia completa de 2 millones de
contratos**, nunca cuenta un registro dos veces y **demuestra cada número contra la fuente** con
reconciliaciones entre capas.

- **Fuente:** [SECOP II - Contratos Electrónicos](https://www.datos.gov.co/d/jbjy-vk9h)
  (datos.gov.co, API Socrata), contratos firmados desde el 2025-01-01: **2,038,960 filas** el 2026-12-14.
- **Stack:** Python · DuckDB · dbt · Parquet · pytest · GitHub Actions · Backblaze B2 (API S3) · uv. Costo: **$0**.
- **Estado:** corre todos los días desde el 2026-11-10. Desde el 2026-12-01 corre **en la nube** (GitHub
  Actions + almacenamiento de objetos): nada corre en un PC. Incluye un DAG de Airflow como opción.

## Cifras principales

Medidas por el pipeline, historia 2026-11-10 → 2026-12-14 (26 de 35 días recolectados). Cada número sale de
[`analysis/RESULTS.md`](analysis/RESULTS.md), que se genera con SQL. Ninguno es estimado.

| Pregunta | Respuesta |
|---|---|
| ¿Cuántos contratos se modifican después de firmados? | El **25.7%** de los contratos firmados en 2025 (35.8% de los de 2026). |
| ¿Cuántos días se les agregan a los contratos? | El **23.9%** de los contratos recibió días adicionales; la prórroga mediana es de **53 días**. Interventoría (46.7%) y obra (36.1%) son los que más reciben. |
| ¿Qué tan rápido se pagan? | 6–11 meses después de firmado, el contrato mediano tenía pagado el **66.7%** de su valor; después de 12+ meses, el 86.2%. |
| ¿En qué estado están hoy? | 46.6% en ejecución, 26.2% modificados, 24.8% terminados o cerrados. |
| ¿Qué tan sucia es la fuente? | El **83.8%** de 739,014 cambios llegó **sin nueva fecha de cambio** en la fuente (`ultima_actualizacion`), así que una carga incremental sobre esa columna no los vería. |

> Que un contrato se modifique o reciba días adicionales es normal en la contratación pública. Estos
> números describen hechos; no son evidencia de que algo se haya hecho mal.

## Cómo funciona

```mermaid
flowchart LR
    API["datos.gov.co<br/>API Socrata"] -->|"paginación keyset<br/>chequeo de esquema"| RAW
    subgraph daily["Batch diario, GitHub Actions"]
        RAW["<b>raw</b><br/>snapshot completo, Parquet<br/>todo como texto, una carpeta por día"]
        SILVER["<b>silver</b><br/>tipado · sin duplicados<br/>cuarentena · banderas de calidad"]
        CHANGES["<b>changes</b><br/>baseline / new /<br/>changed / disappeared"]
        GOLD["<b>gold</b> (dbt)<br/>historia SCD Type 2<br/>modelo estrella · calidad diaria"]
        RAW --> SILVER --> CHANGES --> GOLD
    end
    GOLD --> SQL["5 preguntas de negocio<br/>analysis/RESULTS.md"]
```

| Capa | Qué hace | Chequeo que detiene la ejecución |
|---|---|---|
| **raw** | Descarga el slice completo cada día (81 páginas de 25,000 filas, unos 30 min) en `ingest_date=X.tmp` y luego lo renombra. Todo se guarda como texto. | filas escritas = `count(*)` de la fuente; si falta una columna en la fuente, se detiene antes de descargar |
| **silver** | Asigna tipos, limpia estados, quita duplicados idénticos, manda a cuarentena las filas inutilizables, marca las sospechosas y calcula un hash de las 7 columnas que se siguen. | raw = snapshot + cuarentena + duplicados quitados |
| **changes** | Compara el snapshot de hoy con el anterior: `new`, `changed`, `disappeared`. El día 1 es el `baseline`. | hoy = anterior + nuevos − desaparecidos |
| **gold** | Modelos dbt: `contract_history` (SCD Type 2), `dim_contract`, `dim_entity`, `dim_supplier`, `dim_date`, `fct_contract_changes`, `fct_daily_quality`. | 59 tests de dbt, incluido versiones actuales = último snapshot (hash por fila) |

El grano de cada tabla está en [`docs/data-model.es.md`](docs/data-model.es.md).

## Decisiones de diseño

Cada decisión sale de un número medido.

- **Un snapshot completo cada día, no una carga incremental.** La fecha de cambio de la fuente
  (`ultima_actualizacion`) estaba vacía en cerca de la mitad de los contratos, y en la práctica el
  **83.8%** de los cambios que encontró el pipeline llegó sin nueva fecha. Comparar snapshots completos
  es la única forma de ver todos los cambios. *Primero correcto, después barato.*
- **Paginación keyset sobre el id de fila (`:id > last_id`), no `$offset`.** Mientras corre una descarga
  de 30 minutos llegan filas nuevas y los offsets se corren. Además, una lectura keyset es idempotente:
  una página cortada por un error de red se puede pedir de nuevo sin riesgo.
- **Staging → reconciliar → publicar.** Un día se escribe en `ingest_date=X.tmp` y solo se renombra
  cuando su conteo coincide con la fuente. En los primeros 12 días se interrumpieron 6 ejecuciones (una
  ventana de consola cerrada, un corte de red): **ninguna publicó nada**. Un día perdido nunca es un día
  corrupto.
- **Los eventos de cambio son la historia.** `contract_history` (SCD Type 2) se construye con los
  eventos, no comparando todos los snapshots. Baseline + eventos reconstruyen cualquier día, así que los
  snapshots completos viejos se pueden borrar.
- **Versiones solo para cambios de negocio.** Solo 7 columnas abren una versión (estado, valor,
  facturado, pagado, pendiente, días adicionados, fecha de fin). Corregir un error de digitación en una
  descripción no es un cambio.
- **Los días perdidos se ven, no se esconden.** Un cambio visto después de un día perdido guarda
  `gap_days`: sabemos *que* cambió, no en qué día. `fct_daily_quality` tiene una fila por día del
  calendario, también los perdidos.
- **Cuarentena solo para lo inutilizable; lo demás se marca.** Las filas sin llave van a cuarentena.
  Las sospechosas pero usables (un contrato de 944 billones de pesos, pagado > valor) se quedan, con una
  bandera.
- **Datos personales al mínimo.** Las 20 columnas con datos personales (números de documento, cuentas
  bancarias, nombres de funcionarios) nunca se descargan. El 91% de los proveedores son personas, así
  que gold muestra el nombre del proveedor solo si es una empresa; un test de dbt falla si el nombre de
  una persona llega a gold.
- **Un contrato de datos con la fuente.** [`secop_contratos.yaml`](src/secop_ledger/contracts/secop_contratos.yaml)
  lista las 57 columnas que usamos (tipo en la fuente, tipo en silver, obligatoria, rastreada), las 20
  que nunca pedimos, y qué pasa cuando la fuente lo rompe. El código lee sus listas de columnas de ahí.
  Antes de cada descarga el recolector compara los metadatos de la fuente con el contrato: si **falta
  una columna, se detiene** (1 s, nada descargado); si **cambia un tipo, solo avisa**, porque raw es
  todo texto y un día no recolectado se pierde para siempre.
- **Guardar el estado pequeño cada día y la fila completa solo cuando cambia.** El snapshot de silver
  guarda solo lo que necesita la detección de cambios (las 7 columnas que se siguen, estado, banderas,
  hashes); la fila completa va a una tabla de atributos solo cuando un contrato es nuevo o cambió.
  **De 466 a 135 MB por día (−71%)**, y dbt pasó de 214 s a 48 s. Un test de dbt demuestra cada día que
  la fila de atributos más nueva coincide con la de hoy.
- **Nube en capas gratuitas, dimensionada con mediciones.** Backblaze B2 da 10 GB de almacenamiento
  pero solo **1 GB de descarga gratis al día**, así que una ejecución nunca baja todo el lago: la caché de
  GitHub Actions es la copia de trabajo, y el bucket se lee solo cuando la caché falla, y solo lo que la
  ejecución necesita (manifiestos, atributos, eventos de cambio y el snapshot más nuevo: unos 950 MB, no
  5 GB). La retención guarda raw 3 días y los snapshots 7; la historia vive en los eventos de cambio, que
  se guardan para siempre.
- **Una ejecución programada que nunca llega es un día perdido.** El cron de GitHub es "best effort"
  (un día no corrió, otro arrancó 8.5 horas tarde). El workflow tiene tres horas programadas; el primer
  paso le pregunta al **bucket** si ya están todos los archivos de hoy y, si es así, termina en segundos.
  Falla hacia el lado seguro: correr un día dos veces no hace daño, perderlo sí.
- **DuckDB y Parquet, sin servidor.** 2M de filas caben en una máquina. DuckDB está limitado a 2 GB de
  RAM y 2 hilos para que el pipeline corra en un PC de escritorio compartido de 12 GB.

## Tests y CI

- **117 tests de pytest:** paginación, reintentos, cargas idempotentes (el mismo día dos veces reemplaza,
  nunca agrega), cada regla de silver, detección de cambios, el contrato de datos, el monitoreo, el
  almacenamiento en la nube y la retención (sobre un S3 falso), el reporte.
- **59 tests de dbt:** llaves, relaciones, un unit test de la lógica SCD Type 2, sin versiones
  superpuestas, una sola versión actual por contrato, manifiestos = datos, cada día recolectado
  reconcilia, sin nombres de personas.
- **CI (GitHub Actions):** en cada PR, ruff + pytest + **el pipeline completo de punta a punta con datos
  sintéticos** ([`scripts/make_ci_fixture.py`](scripts/make_ci_fixture.py)). Los datos reales nunca
  están en git, así que el fixture crea 6 contratos falsos en 3 días con cada caso que maneja el
  pipeline: un duplicado, una fila inutilizable, un cambio sin fecha, un contrato nuevo y uno que
  desaparece, un día perdido, una persona como proveedor.

## Cómo correrlo

Necesita [uv](https://docs.astral.sh/uv/). Comandos de Windows; el Python es el mismo en cualquier
sistema operativo.

```powershell
uv sync
uv run python -m secop_ledger.ingest.collect       # raw: snapshot de hoy (unos 30 min, 530 MB)
uv run python -m secop_ledger.silver.build         # silver: cada día raw que no tenga silver
uv run python -m secop_ledger.silver.changes       # changes: cada día silver que no tenga cambios
uv run dbt build --project-dir dbt --profiles-dir dbt   # gold + 59 tests
uv run python -m secop_ledger.report               # analysis/RESULTS.md
```

`scripts/run_pipeline.sh` (nube) y `scripts/run_collector.ps1` (Windows) corren los pasos en orden,
cada uno solo si el anterior funcionó, y después los chequeos de datos.

### En la nube (producción)

[`.github/workflows/daily.yml`](.github/workflows/daily.yml) corre todos los días en GitHub Actions:

```
storage done? -> restaurar caché -> storage pull (solo lo que falta) -> collect -> silver -> changes
  -> dbt build -> checks -> storage push -> retention -> guardar caché
```

- **Medido (2026-12-05 → 12-14):** todos los días recolectados y subidos; una ejecución completa tarda
  30–60 min (casi todo es la descarga de 2M de filas) y una ejecución de respaldo en un día ya hecho
  termina en unos 15 s.
- El bucket es privado (silver todavía tiene nombres de proveedores) y ocupa unos 3.4 GB de los 10 GB
  gratis.
- El código de almacenamiento (`src/secop_ledger/storage.py`, boto3) usa la API de S3, así que funciona
  en AWS S3 o Cloudflare R2 cambiando solo el endpoint.

### Monitoreo

Tres capas, cada una para una forma distinta de fallar ([`docs/runbooks.es.md`](docs/runbooks.es.md) dice
qué hacer con cada alerta):

| Capa | Detecta | Cómo |
|---|---|---|
| Alerta de paso | un paso termina con error | notificación al celular + correo ([ntfy](https://ntfy.sh)) con las últimas líneas del log |
| Chequeos de datos | una ejecución verde con datos malos: día perdido, fuente sin actualizar, caída de filas > 1 %, ejecución lenta | `secop_ledger.monitor.checks` después de dbt; silencioso si todo está bien |
| Heartbeat | la ejecución nunca ocurrió o se colgó | [healthchecks.io](https://healthchecks.io) avisa cuando la señal **no** llega |

Las alertas nunca hacen fallar el pipeline, y la notificación al celular sale aunque el correo sea
rechazado.

### Correrlo con Airflow (opcional)

El mismo pipeline como un DAG de Airflow 3.4 (`airflow/dags/secop_daily.py`), con Docker Compose:

```powershell
docker compose -f airflow/docker-compose.yaml up -d --build   # UI: http://localhost:8080
```

```
heartbeat_start -> collect -> silver -> changes -> dbt_build -> checks -> heartbeat_ok
```

- **DAG delgado:** cada tarea llama el mismo comando que el script. La lógica y sus tests se quedan en
  el paquete. El pipeline tiene su propio entorno virtual en la imagen (desde `uv.lock`), aparte del de
  Airflow, para que sus dependencias nunca choquen.
- **Configuración liviana para un PC pequeño:** LocalExecutor + Postgres, sin Celery ni Redis. Unos
  800 MB de RAM.
- **Los reintentos son seguros porque cada paso es idempotente.** `execution_timeout` convierte un
  cuelgue en un fallo. La alerta se envía solo después del último reintento.
- **`catchup=False`, y el recolector ignora la fecha lógica:** la fuente no guarda historia, así que
  una ejecución para una fecha vieja descargaría los datos de hoy. Los días perdidos son alertas, no
  backfills.

**Por qué producción no usa Airflow:** para un solo trabajo diario, Airflow agrega 4 contenedores y
necesita una máquina siempre encendida con Docker (en mi PC de casa, Docker Desktop solo arranca cuando
alguien inicia sesión). Medido con los mismos datos: `dbt build` tarda **93 s en Docker contra 59–70 s en Windows**
(+40 %, por leer `E:` a través de WSL). GitHub Actions corre los mismos pasos por $0. Airflow es la
herramienta correcta cuando hay más pipelines.

## Estructura del proyecto

```
src/secop_ledger/
  contracts/  el contrato de datos con la fuente (YAML)
  ingest/     cliente Socrata, recolector, escritor de raw (staging -> publicar)
  silver/     reglas de tipos y limpieza, detección de cambios
  monitor/    chequeos de datos, notificaciones (ntfy), heartbeat (healthchecks.io)
  storage.py  push / pull / retention / done sobre el bucket compatible con S3
  report.py   corre analysis/*.sql y escribe RESULTS.md
dbt/          capa gold: staging, intermediate, marts, tests
airflow/      DAG de Airflow, Dockerfile y Docker Compose (opcional)
analysis/     las 5 preguntas de negocio (SQL) y RESULTS.md
docs/         modelo de datos (preguntas, grano, decisiones con números), runbooks
scripts/      ejecución diaria (bash para la nube, PowerShell para Windows), perfil de datos, fixture de CI
.github/      CI y el workflow diario en la nube
tests/        pytest
```

## Límites, dichos con honestidad

- **La historia es corta y tiene huecos.** Empezó el 2026-11-10 en un PC compartido en casa, que perdió
  9 de los primeros 35 días. Desde el paso a la nube, el único día perdido es el 2026-12-02 (GitHub no
  lanzó la ejecución programada, antes de que existieran las horas de respaldo). La pregunta 3 compara contratos de distintas edades en un mismo día en vez
  de seguir los mismos contratos en el tiempo, y "cuánto tiempo pasa un contrato en cada estado" (pregunta 4)
  necesita meses de historia.
- **La nube corre en capas gratuitas.** El cron de GitHub es "best effort", y GitHub apaga los workflows
  programados después de 60 días sin commits; el heartbeat avisa si eso pasa. El pipeline está pensado
  para correr mientras busco trabajo y después detenerlo a propósito.
- **Todavía no hay un warehouse en la nube.** DuckDB local; el SQL pasa a BigQuery o Snowflake con pocos
  cambios.
- **Las fechas de la fuente no se comparan con la realidad.** Si una entidad reporta un pago tarde, el
  pipeline lo ve tarde.

## Problemas que encontré

- La API devuelve solo **1,000 filas** cuando no se le da `$limit`, sin ningún error.
- Cerrar la ventana de consola del programador de tareas mataba la ejecución: ahora la tarea corre en
  segundo plano.
- El `Retry` de urllib3 no reintenta un corte de conexión **a mitad** de una página: se agregó un
  reintento alrededor de toda la petición.
- DuckDB **copió un CTE usado dos veces** y tuvo que escribir a disco: de 480 s a 31 s con una sola
  función de ventana (`QUALIFY`).
- Un archivo de 4 bytes que quedó en una carpeta `.tmp` rompía toda consulta que usaba el glob `*/`:
  ahora las fuentes solo leen días terminados (`ingest_date=*[0-9]/`).
- El PC **entró en suspensión a mitad de una descarga**, y mientras tanto la fuente recargó el dataset.
  Cada recarga le da a cada fila un **`:id` nuevo**, así que la lectura por keyset siguió en otro espacio
  de ids y leyó unas 750,000 filas dos veces. El chequeo de conteo lo detectó (el día se perdió, no se
  dañó). Ahora el recolector compara la versión de la fuente (`rowsUpdatedAt`) antes y después y vuelve
  a leer si cambió, y mantiene el PC despierto mientras descarga.
- En Airflow, una ejecución manual con fecha lógica anterior a `start_date` sale verde pero **no corre
  ninguna tarea**.
- A veces la fuente envía un tabulador o un carácter de control sin escapar dentro de un texto JSON, y el
  parseo estricto mataba la ejecución: ahora el cliente usa `strict=False` (es un dato, no un error).
- Las primeras ejecuciones en la nube fallaron por el límite gratis de **1 GB de descarga al día** de
  Backblaze B2 (con tope de $0, pasar el límite rechaza todas las peticiones): la caché pasó a ser la
  copia de trabajo y la descarga tiene un presupuesto.
- Sin Parquet de raw en el lago de la nube, `read_parquet` de dbt fallaba con "No files found": ahora una
  macro revisa que existan archivos y la calidad diaria usa los manifiestos.

## Hoja de ruta

- [x] Snapshot raw diario con reconciliación
- [x] Silver: tipos, sin duplicados, cuarentena, banderas
- [x] Detección de cambios e historia SCD Type 2 (dbt)
- [x] Modelo estrella, calidad diaria, las 5 preguntas de negocio
- [x] CI con una ejecución de punta a punta con datos sintéticos
- [x] Alertas cuando una ejecución falla o un chequeo encuentra algo mal, más un heartbeat
- [x] Ejecución en la nube (GitHub Actions + almacenamiento de objetos), con horas de respaldo
- [x] DAG de Airflow con reintentos y timeouts, Docker Compose (opcional)
- [x] Snapshot diario reducido y política de retención
- [x] Contrato de datos con la fuente (YAML), revisado antes de cada descarga
- [ ] v2: BigQuery (sandbox) con dbt-bigquery
- [ ] v2: medir una carga incremental (watermark) contra el snapshot completo

# Runbooks

[English](runbooks.md) · **Español**

Qué hacer cuando llega una alerta. Cada alerta enlaza a su sección en [`runbooks.md`](runbooks.md)
(en inglés); esta es la misma guía en español, con los mismos títulos. Logs:
`data/logs/collect-YYYY-MM-DD.log`. Cada paso se puede correr de nuevo sin riesgo: un día se
reemplaza, nunca se agrega, y una ejecución fallida del recolector no publica nada.

La tarea diaria corre: `collect → silver → changes → dbt build → checks`. Cada paso corre solo si el
anterior funcionó.
En la nube (GitHub Actions) también corre `push → retention`: ver [cloud-run](#cloud-run).

## step-failed

**Alerta:** `SECOP Ledger: <step> FAILED` (código de salida ≠ 0).

1. Lee las últimas líneas de la alerta y después el log completo del día.
2. Los errores de red o de la API (`ConnectionError`, `Timeout`, HTTP 5xx) suelen ser temporales.
   Corre todo el día de nuevo: `powershell -File scripts/run_collector.ps1`. Los pasos que ya
   terminaron no hacen nada la segunda vez.
3. Un fallo de `silver` por un estado desconocido: agrega el valor nuevo a `status_map.csv` y corre de
   nuevo (raw guarda el día, no se pierde nada).
4. Un fallo de `dbt`: corre `uv run dbt build --project-dir dbt --profiles-dir dbt` y mira qué test
   falló. Un test de reconciliación fallido significa que las capas no coinciden: no borres nada.

## schema-drift

**Alerta:** `collect FAILED`, código de salida 1. La fuente quitó o renombró una columna que
necesitamos. No se descargó nada.

1. El log lista las columnas que faltan. Revisa la página del dataset en datos.gov.co, o compara la
   fuente con el contrato de datos sin descargar: `uv run python -m secop_ledger.contract`.
2. Columna renombrada → renómbrala en el contrato de datos (`src/secop_ledger/contracts/secop_contratos.yaml`)
   y sube su versión major; revisa el SQL de silver y los modelos de dbt que usan el nombre. Columna
   quitada → decide si silver puede vivir sin ella. Esto necesita un PR, no una nueva ejecución.

## type-drift

**Alerta:** el resumen diario es `WARN` con `data contract: source types changed: <column> <old> -> <new>`.
El día **sí se recolectó** (raw guarda todos los valores como texto), así que no se pierde nada.

1. Revisa la columna en datos.gov.co, o corre `uv run python -m secop_ledger.contract`.
2. Una columna de dinero o fecha que ahora es `text`: silver la sigue convirtiendo; los valores que no
   convierten mandan su fila a cuarentena. Mira el conteo de cuarentena de hoy (`fct_daily_quality`).
3. Si el tipo nuevo es lo normal de ahora en adelante, actualiza `source_type` en el contrato de datos
   (sube la versión minor). El WARN se repite cada día hasta que el contrato y la fuente coincidan.

## count-mismatch

**Alerta:** `collect FAILED`, código de salida 2. Filas escritas ≠ `count(*)` de la fuente (> 0.5 %).
No se publicó nada.

1. Más filas que la fuente: se leyeron filas dos veces (ver el aprendizaje del 2026-11-25: la fuente
   se recargó durante la lectura). Menos filas: se perdieron páginas.
2. Corre el recolector de nuevo. Si falla dos veces seguidas, es un bug: compara los rangos de `:id`.

## source-reloaded-during-the-download

**Alerta:** `collect FAILED`, código de salida 4. La fuente se recargó durante los dos intentos (cada
recarga le da a cada fila un id nuevo, así que la lectura mezclaría dos versiones).

1. Es raro: la fuente se recarga más o menos una vez al día. Espera 1 hora y corre el recolector de nuevo.
2. Si pasa todos los días, la fuente cambió su horario de recarga: mueve la hora de la tarea.

## missed-day

**Alerta:** `checks WARN`, "N day(s) missing". Un día no tiene snapshot (PC apagado, o la ejecución falló).

1. El día no se puede recuperar: la fuente no guarda historia. No crees datos falsos.
2. No hay nada que reparar: la detección de cambios compara con el último snapshot y registra `gap_days`.
3. Averigua por qué (¿PC apagado? ¿tarea deshabilitada? `Get-ScheduledTaskInfo "SECOP Ledger collector"`).

## source-not-refreshed

**Alerta:** `checks WARN`, "the source did not reload". `rowsUpdatedAt` es el mismo de la ejecución
anterior, así que el snapshot de hoy repite el último y tiene 0 cambios.

1. Normalmente la fuente solo se saltó un día (pasó el 2026-11-22). No hay nada que hacer.
2. Si dura 3+ días, revisa la página del dataset: puede que el publicador dejó de actualizarlo.

## row-count-drop

**Alerta:** `checks FAIL` (código de salida 5), el slice perdió más del 1 % de sus filas desde la
ejecución anterior. El slice solo crece, así que esto es sospechoso. Los datos ya están publicados.

1. Compara con la fuente: `count(*)` del slice en la API (ver el snippet en el vault).
2. Si la fuente de verdad quitó filas, aparecen en `contract_changes` como `disappeared`: revísalas
   antes de usar las cifras de gold de ese día.
3. Si la fuente no las quitó, la descarga perdió páginas: corre el día de nuevo con
   `uv run python -m secop_ledger.ingest.collect --force` y después el resto de pasos.

## slow-run

**Alerta:** `checks WARN`, la descarga tardó más de 2× la mediana de las últimas ejecuciones.

1. Mira las horas entre páginas en el log. Un hueco de horas = el PC se suspendió o se cayó la red;
   muchas páginas lentas = la API estaba lenta.
2. No hay nada que reparar si los demás chequeos están bien. Si se repite, considera un app token de Socrata.

## heartbeat-down

**Alerta:** de healthchecks.io (correo o ntfy): el check "SECOP Ledger daily" está **down**.
No llegó la señal de éxito antes del límite (07:00 Bogotá + 8 h de gracia), o la ejecución reportó un
código de salida distinto de cero. Es la única alerta que funciona cuando el PC está apagado.

1. ¿El PC está encendido? Si estuvo apagado todo el día, el día se perdió (ver [missed-day](#missed-day)).
2. El PC está encendido pero no hay señal: ¿la tarea está habilitada y arrancó?
   `Get-ScheduledTaskInfo "SECOP Ledger collector"` (`LastRunTime`, `LastTaskResult`).
3. Una señal de `start` pero ninguna de fin: la ejecución se colgó o la mataron. Lee el log del día:
   la última línea muestra el paso. Córrela de nuevo: `powershell -File scripts/run_collector.ps1`.
4. Una señal de fin con código distinto de cero: primero llegó la alerta de ntfy de ese paso; sigue su
   runbook. healthchecks.io muestra las últimas 30 líneas del log en el cuerpo de la señal.

## cloud-run

**Dónde:** GitHub → Actions → "Daily pipeline" (`.github/workflows/daily.yml`), todos los días a las
07:17 de Bogotá, con dos horas de respaldo (10:17 y 14:17) porque GitHub retrasa o pierde ejecuciones
programadas. El primer paso le pregunta al bucket si el día de hoy está completo (`storage done`); si
lo está, la ejecución termina ahí en cerca de un minuto (verde, sin señal de heartbeat). Por eso la
mayoría de días muestran 1 ejecución completa + 2 cortas. Las alertas de la nube empiezan con `[cloud]`.
Los pasos son los mismos, más `push` (archivos nuevos al bucket de B2) y `retention` (días raw y
snapshots viejos, en local y en el bucket). El log es el log del job en GitHub, un grupo plegable por
paso (la carpeta `data/logs/` del runner no se guarda).

1. **Correr de nuevo después de un arreglo:** Actions → Daily pipeline → **Run workflow** (rama
   `develop`), o `gh workflow run daily.yml --ref develop`. Mismo día = se reemplaza, nunca se agrega.
2. **`push` o `retention` FAILED:** normalmente es la llave de B2 (vencida, borrada) o los topes de $0.
   Revisa con `uv run python -m secop_ledger.storage check` en el PC. El día sigue en la caché, así que
   la próxima ejecución lo sube.
3. **`pull` FAILED con código 6 ("pull incomplete"):** no es un error. La ejecución descarga de B2 solo
   lo que le falta a la caché, y solo la parte del lago que lee una ejecución (`--thin`: sin Parquet de
   raw, solo el snapshot más nuevo, unos 0.9 GB). La descarga gratis de B2 es **1 GB al día** (los días
   de B2 son UTC), así que el pull se detiene en su presupuesto de 980 MB, la caché guarda lo que llegó
   y la próxima ejecución sigue. Es normal después de un **fallo de caché** (ninguna ejecución en 7
   días). La ejecución igual **recolecta hoy y lo sube** (paso "Collect only"), así que el día no queda
   como hueco; la próxima ejecución completa construye su silver. No hay nada que hacer.
   **`pull` FAILED con `403 Forbidden`:** ya se usó el tope diario de descarga de B2 (web de B2 →
   Caps & Alerts). Espera el reinicio a las 00:00 UTC (19:00 Bogotá) y corre de nuevo.
   **Volver a correr un día ya recolectado justo después de un fallo de caché falla en dbt** (no hay
   Parquet de raw en el runner): espera la ejecución del día siguiente.
4. **Ninguna ejecución y ninguna alerta de GitHub:** GitHub apaga los workflows programados después de
   **60 días sin actividad en el repo**. El check de healthchecks.io "SECOP Ledger cloud" se pone down;
   vuelve a activar el workflow en la pestaña Actions.
5. **Nunca hagas push desde el PC una vez que corre la nube:** la copia de un día en el PC es distinta
   a la de la nube (otra descarga), y la nube no notaría un archivo del mismo tamaño.

# Results of the business questions

Generated 2026-12-14 20:10 UTC by `python -m secop_ledger.report` from the gold tables. **Do not edit by hand.**

History: **2026-11-10 → 2026-12-14**, 26 days collected. Numbers that need a long history are marked in their note.

## Q1 · Share of contracts modified after signing, by signing year

_"Modified" = the terms changed after signing: current status "Modificado", or added days (both recorded by the source since signing), or a change of contract value, added days or end date that the pipeline observed itself. Payments moving is not a modification._ (`analysis/q1_1_modified_share.sql`)

| signing_year | contracts | modified | pct_modified |
|---|---|---|---|
| 2025 | 1,017,007 | 261,747 | 25.7 |
| 2026 | 1,021,953 | 366,135 | 35.8 |

## Q1 · Entities that modify the largest share of their contracts (entities with 1,000+ contracts)

_Same definition of "modified" as Q1 · share. A high share is a fact, not evidence of wrongdoing: extensions and value changes are normal in public contracting._ (`analysis/q1_2_top_entities.sql`)

| entity | sector | contracts | modified | pct_modified |
|---|---|---|---|---|
| SUBRED INTEGRADA DE SERVICIOS DE SALUD NORTE E.S.E. (OFICIAL) | Salud y Protección Social | 12,821 | 11,216 | 87.5 |
| SUBRED INTEGRADA DE SERVICIOS DE SALUD SUR E.S.E.\*\* | Salud y Protección Social | 13,623 | 11,777 | 86.4 |
| SUBRED INTEGRADA DE SERVICIO DE SALUD CENTRO ORIENTE E.S.E 1 | Salud y Protección Social | 11,869 | 9,975 | 84.0 |
| SUBRED INTEGRADA DE SERVICIOS DE SALUD SUR OCCIDENTE ESE. | Salud y Protección Social | 13,575 | 11,174 | 82.3 |
| ICBF REGIONAL MAGDALENA | Salud y Protección Social | 1,541 | 1,047 | 67.9 |
| ALCALDIA LOCAL DE USAQUEN | Servicio Público | 1,155 | 765 | 66.2 |
| ALCALDIA MUNICIPAL DE GIRARDOT | Servicio Público | 2,839 | 1,856 | 65.4 |
| ICBF REGIONAL SANTANDER | Salud y Protección Social | 1,899 | 1,218 | 64.1 |
| SECRETARIA DISTRITAL DE LA MUJER | Servicio Público | 2,094 | 1,317 | 62.9 |
| ALCALDIA LOCAL DE SAN CRISTOBAL | Servicio Público | 1,952 | 1,224 | 62.7 |

## Q1 · How concentrated the modified contracts are in a few entities

_Share of all modified contracts that belong to the 10 entities with the most modified contracts._ (`analysis/q1_3_concentration.sql`)

| entities_with_modified_contracts | modified_contracts | modified_in_top_10 | pct_in_top_10 |
|---|---|---|---|
| 3,408 | 627,882 | 92,432 | 14.7 |

## Q2 · Added days, all contracts

_dias_adicionados is cumulative since signing (recorded by the source), current version. Values over 3,650 days (10 years) are impossible and are left out of the median; they are counted._ (`analysis/q2_1_added_days_overall.sql`)

| contracts | with_added_days | pct_with_added_days | median_added_days | avg_added_days | excluded_over_10_years |
|---|---|---|---|---|---|
| 2,038,960 | 487,149 | 23.9 | 53.0 | 63.1 | 47 |

## Q2 · Added days by sector (the 10 sectors with the most contracts)

_Median over contracts that got added days (1 to 3,650)._ (`analysis/q2_2_added_days_by_sector.sql`)

| sector | contracts | pct_with_added_days | median_added_days |
|---|---|---|---|
| Servicio Público | 575,313 | 23.0 | 52.0 |
| No aplica/No pertenece | 356,384 | 22.0 | 51.0 |
| Salud y Protección Social | 304,327 | 31.0 | 60.0 |
| Educación Nacional | 116,193 | 20.7 | 30.0 |
| Trabajo | 84,940 | 19.3 | 18.0 |
| deportes | 82,913 | 20.3 | 42.0 |
| Ambiente y Desarrollo Sostenible | 77,231 | 23.3 | 45.0 |
| defensa | 55,030 | 23.4 | 66.0 |
| Inclusión Social y Reconciliación | 54,885 | 31.0 | 76.0 |
| Cultura | 46,926 | 27.9 | 47.0 |

## Q2 · Added days by contract type (types with 1,000+ contracts)

_Median over contracts that got added days (1 to 3,650)._ (`analysis/q2_3_added_days_by_type.sql`)

| contract_type | contracts | pct_with_added_days | median_added_days |
|---|---|---|---|
| Interventoría | 3,529 | 46.7 | 87.0 |
| Obra | 17,871 | 36.1 | 60.0 |
| Consultoría | 3,614 | 30.9 | 60.0 |
| Otro | 63,544 | 26.6 | 61.0 |
| Prestación de servicios | 1,773,986 | 24.5 | 53.0 |
| Compraventa | 28,349 | 19.3 | 28.0 |
| Seguros | 3,912 | 15.8 | 63.0 |
| Suministros | 43,837 | 15.7 | 35.0 |
| Arrendamiento de inmuebles | 13,938 | 15.3 | 92.0 |
| Decreto 092 de 2017 | 80,956 | 13.4 | 59.0 |
| Comodato | 3,181 | 9.3 | 48.0 |

## Q3 · Share of the contract value paid, by months since signing

_A cross-section on the latest collected day (each contract once, grouped by its age), not yet one contract followed over time: that needs months of history. Only contracts with value > 0; contracts with paid > value (a quality flag) are left out and counted. "Any payment" = the entity reported a payment in SECOP; many entities report payments late or never._ (`analysis/q3_1_paid_by_age.sql`)

| age_since_signing | contracts | pct_with_any_payment | median_pct_paid | excluded_paid_over_value |
|---|---|---|---|---|
| 0: less than 1 month | 8,100 | 0.1 | 0.0 | 0 |
| 1: 1-2 months | 142,691 | 9.3 | 0.0 | 0 |
| 2: 3-5 months | 289,446 | 39.4 | 0.0 | 2 |
| 3: 6-11 months | 577,688 | 60.8 | 66.7 | 44 |
| 4: 12+ months | 1,009,777 | 59.8 | 86.2 | 562 |

## Q4 · Where contracts are now (current status)

_"How long contracts stay in each status" needs a status to start AND end inside our history; with a few days of history that would only measure very short stays. Measured later._ (`analysis/q4_1_current_status.sql`)

| status | contracts | pct |
|---|---|---|
| En ejecución | 949,927 | 46.6 |
| Modificado | 533,617 | 26.2 |
| Cerrado | 307,526 | 15.1 |
| Terminado | 198,607 | 9.7 |
| Aprobado | 32,947 | 1.6 |
| Cedido | 13,347 | 0.7 |
| Suspendido | 2,989 | 0.1 |

## Q4 · Status moves observed by the pipeline (top 10)

_Only moves seen since the first run. After a missed day, two moves can look like one._ (`analysis/q4_2_status_moves.sql`)

| from_status | to_status | moves | pct_of_moves |
|---|---|---|---|
| En ejecución | Modificado | 53,024 | 36.3 |
| Aprobado | En ejecución | 52,294 | 35.8 |
| En ejecución | Cerrado | 9,755 | 6.7 |
| En ejecución | Terminado | 7,755 | 5.3 |
| Modificado | Cerrado | 7,020 | 4.8 |
| Modificado | Terminado | 5,974 | 4.1 |
| Terminado | Cerrado | 3,363 | 2.3 |
| Aprobado | Modificado | 1,059 | 0.7 |
| Suspendido | Modificado | 972 | 0.7 |
| Suspendido | En ejecución | 960 | 0.7 |

## Q5 · How dirty the source is (summary of the collected days)

_Every number comes from fct_daily_quality, where every collected day is reconciled (raw = source; raw = snapshot + quarantine + duplicates removed) by dbt tests. Duplicates are counted per day: the same 111 copies came on 11-10 and 11-11, then the source stopped sending them._ (`analysis/q5_1_quality_summary.sql`)

| calendar_days | days_collected | days_missed | duplicate_copies_removed | rows_quarantined | days_not_reconciled | changed_contracts | changed_not_dated_by_source | pct_changes_not_dated_by_source |
|---|---|---|---|---|---|---|---|---|
| 35 | 26 | 9 | 222 | 0 | 0 | 739,014 | 619,017 | 83.8 |

## Q5 · Quality by day

_Missed days have no numbers (collected = false). Flags are counted on the snapshot of that day._ (`analysis/q5_2_quality_by_day.sql`)

| day | collected | source_rows | duplicates | quarantined | new | changed | pct_not_dated | value_zero | paid_over_value | end_before_start |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-11-10 | yes | 1,969,740 | 111 | 0 | 0 | 0 | — | 10,182 | 623 | 618 |
| 2026-11-11 | yes | 1,969,760 | 111 | 0 | 20 | 8,044 | 84.0 | 10,182 | 623 | 618 |
| 2026-11-12 | yes | 1,980,863 | 0 | 0 | 11,214 | 60,635 | 90.8 | 10,257 | 622 | 618 |
| 2026-11-13 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-14 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-15 | yes | 1,997,605 | 0 | 0 | 16,742 | 103,073 | 82.3 | 10,354 | 616 | 616 |
| 2026-11-16 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-17 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-18 | yes | 2,000,707 | 0 | 0 | 3,102 | 15,194 | 49.4 | 10,374 | 616 | 616 |
| 2026-11-19 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-20 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-21 | yes | 2,010,306 | 0 | 0 | 9,599 | 106,655 | 84.8 | 10,435 | 610 | 613 |
| 2026-11-22 | yes | 2,010,306 | 0 | 0 | — | — | — | 10,435 | 610 | 613 |
| 2026-11-23 | yes | 2,013,050 | 0 | 0 | 2,744 | 15,100 | 100.0 | 10,448 | 610 | 612 |
| 2026-11-24 | yes | 2,013,363 | 0 | 0 | 313 | 5,998 | 94.7 | 10,449 | 610 | 612 |
| 2026-11-25 | no | — | — | — | — | — | — | — | — | — |
| 2026-11-26 | yes | 2,018,974 | 0 | 0 | 5,611 | 68,084 | 82.4 | 10,495 | 610 | 612 |
| 2026-11-27 | yes | 2,018,974 | 0 | 0 | — | — | — | 10,495 | 610 | 612 |
| 2026-11-28 | yes | 2,021,608 | 0 | 0 | 2,634 | 34,211 | 80.0 | 10,517 | 610 | 614 |
| 2026-11-29 | yes | 2,027,421 | 0 | 0 | 5,813 | 62,790 | 86.1 | 10,558 | 610 | 613 |
| 2026-11-30 | yes | 2,027,421 | 0 | 0 | — | — | — | 10,558 | 610 | 613 |
| 2026-12-01 | yes | 2,027,681 | 0 | 0 | 260 | 9,536 | 80.8 | 10,558 | 610 | 612 |
| 2026-12-02 | yes | 2,027,681 | 0 | 0 | — | — | — | 10,558 | 610 | 612 |
| 2026-12-03 | yes | 2,028,539 | 0 | 0 | 858 | 28,366 | 80.2 | 10,563 | 610 | 612 |
| 2026-12-04 | yes | 2,031,619 | 0 | 0 | 3,080 | 84,785 | 79.8 | 10,597 | 609 | 611 |
| 2026-12-05 | yes | 2,038,684 | 0 | 0 | 7,065 | 23,391 | 82.9 | 10,648 | 609 | 610 |
| 2026-12-06 | no | — | — | — | — | — | — | — | — | — |
| 2026-12-07 | yes | 2,038,684 | 0 | 0 | — | — | — | 10,648 | 609 | 610 |
| 2026-12-08 | yes | 2,038,684 | 0 | 0 | — | — | — | 10,648 | 609 | 610 |
| 2026-12-09 | yes | 2,038,958 | 0 | 0 | 274 | 93,111 | 85.4 | 10,650 | 609 | 610 |
| 2026-12-10 | yes | 2,038,958 | 0 | 0 | — | — | — | 10,650 | 609 | 610 |
| 2026-12-11 | no | — | — | — | — | — | — | — | — | — |
| 2026-12-12 | yes | 2,038,960 | 0 | 0 | 2 | 20,041 | 95.4 | 10,650 | 609 | 610 |
| 2026-12-13 | yes | 2,038,960 | 0 | 0 | — | — | — | 10,650 | 609 | 610 |
| 2026-12-14 | yes | 2,038,960 | 0 | 0 | — | — | — | 10,650 | 609 | 610 |

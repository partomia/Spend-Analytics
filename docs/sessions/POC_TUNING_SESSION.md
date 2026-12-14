# RFD PoC: resource parity, caching on all engines, final numbers

For Claude Code, at the repo root, branch demo/trino-federation. Read first:
federation/rfd/BENCHMARK.md, TUNING.md, SIZING.md, README.md, DEMO_RUNBOOK.md,
d3_federated.sql, d4_heavy.sql, evidence/rfd2b/before_*.json, after_*.json, tuning_*.json.

## Where we are (do not redo)

The tuning pass is done and pushed (tags rfd-before-tuning, rfd-after-tuning). Result,
equal compute, tuned against tuned:
- D3: Trino 3.5x faster than Hive; Impala about 2.2x faster than Trino.
- D4: Trino 2.3x faster than Hive; Impala about 2.3x faster than Trino.
- Before tuning: Trino led 10.4x / 2.1x (D3) and 2.3x / 2.6x (D4).
Open question: is the tuned comparison really equal? Caches, memory limits, threads and
coordinators were not checked, and Impala and Hive may have had a local cache that Trino
did not. This session settles that and produces the final numbers WITH caching enabled
on every engine.

Standing rules:
- D7 stays PARKED. No clean-up steps (they wait until after the demo).
- Never touch Spend or sub-ledger tables, jobs, DAGs or CAI projects.
- Secrets only from .env, never printed.
- Any warehouse size or configuration change: record the original value in SIZING.md
  (or TUNING.md for configuration) BEFORE changing it, with a timestamp, and revert it.
  Batch all runs on a shared warehouse (Impala, Hive) into one block: change just
  before, revert immediately after. If a change or a revert fails, stop and report.
- The STOP points below are hard stops. Do not continue past one without Ravi's go.
- Commit locally as you go. Do NOT push until Ravi says "go push" (the repo
  visibility question is open).

## Fairness rules (unchanged, plus caching)

1. Equal compute: 32 worker vCPU per engine, same node type, for the headline.
2. Any SQL change applies to all engines; checksums must match.
3. Every engine is tuned, not only Trino.
4. Caching is split into two kinds, reported separately:
   - DATA cache (cached file or block reads on local disk or memory): Impala data
     cache, Hive LLAP IO cache, Trino file system cache on the Iceberg/Hive catalogs.
     Plus metadata caching on each engine. These are normal production settings, so
     the headline is "tuned + data cache ON for all three engines".
   - RESULT or intermediate caches (Hive query results cache, Impala tuple cache):
     Trino has no equivalent. These are measured as a separate, labelled "repeat
     query" result, never in the headline.
5. The materialized view and pre-aggregates stay separate and labelled.

## Step 1 - Parity audit and cache plan (read-only, then STOP)

1. For Trino, Hive and Impala as they were during the BEFORE and AFTER runs, list per
   engine:
   - worker or executor count, node type, vCPU and RAM per node;
   - coordinator count, and whether the coordinator executes query work;
   - per-query memory limit (Trino query.max-memory-per-node and heap, Impala
     mem_limit, Hive LLAP executor memory);
   - threads per node (Trino task.concurrency and related, Impala MT_DOP, LLAP
     executors per node);
   - local cache: on or off, and size per node (Impala data cache, LLAP IO cache,
     Trino file system cache);
   - metadata caching (Trino Iceberg/Hive metadata cache, JDBC metadata cache for the
     oracle and mysql catalogs);
   - whether any query spilled to disk;
   - cold-run time and warm median, separately, for each engine and query, from the
     existing evidence. Where the evidence lacks it, say so.
   Flag every asymmetry.
2. Answer from the evidence: how much of Impala's 2.2-2.3x lead could come from its data
   cache (cache hit bytes in the Impala profiles; LLAP cache hit ratio for Hive).
3. Cache plan: for each engine, exactly how to turn the data cache on in CDW (VW
   configuration, catalog properties, session properties), whether that needs a
   warehouse restart, and whether it is possible at all in this CDW release. For Trino,
   check whether CDW allows fs.cache.enabled (and its directories and size) on the
   iceberg and hive catalogs; if it is not exposed, say so plainly. Give equal cache size
   per node across engines where the setting allows it.
4. Also list the Trino-specific tunings tried in the tuning pass (property, value, measured
   effect), including ones that gave nothing.
5. Confirm from SIZING.md that Impala and Hive are back at their original sizes, with
   timestamps.
6. Confirm that checksums matched in every BEFORE, AFTER and grid cell, or list the
   mismatches.

STOP: show the audit table, the asymmetries, the cache plan with any restarts or
shared-warehouse changes it needs, and the run time estimate. Wait for "go cache".

## Step 2 - Measure with caching (after "go cache")

Use the tuned SQL and tuned settings from TUNING.md on all engines, equal compute.

0. Every run is kept: never overwrite or delete earlier evidence files. Each pass is its
   own file, and the final report is built from all of them.
1. CACHE OFF pass first: data cache disabled on all three engines (where CDW allows it;
   where it doesn't, say so), same measurement as item 2 below. Save to
   evidence/rfd2b/nocache_<timestamp>.json. Tag "rfd-cache-off".
   Then turn the data cache on for every engine as agreed in Step 1. Record each change.
2. CACHE ON pass. For each engine and query (D3, D4), after the same suspend and start
   method as before:
   - run 1 = COLD (cache empty);
   - runs 2-4 = WARM; report the warm median;
   - capture wall time, CPU, data read, data read from cache (bytes and ratio), peak
     memory, spill, checksum.
3. D3 extra variant: tuned Trino running D3 against the lake copy of the Oracle table
   (Iceberg only, otherwise the same SQL), cold and warm, checksum against Impala.
   This splits D3 into engine speed (Trino-lake vs Impala) and the cost of reading
   Oracle live (Trino-live vs Trino-lake). Report Oracle CPU during the live run (Oracle
   Free is limited to 2 CPU threads).
4. Separate labelled run: the result or intermediate caches ON (Hive results cache,
   Impala tuple cache), warm median, for Hive and Impala. Trino: "no equivalent".
5. Save everything to evidence/rfd2b/cache_<timestamp>.json, with the warehouse sizes,
   settings, cache settings, SQL hashes and checksums. Tag the commit "rfd-cache-on".
6. Revert any shared-warehouse change that is not meant to stay, and log it.

STOP: send the summary table below and wait for "go report".

Summary table, per query and engine:
| query | engine | BEFORE | AFTER (tuned, cache as before) | tuned, cache OFF: cold | tuned, cache OFF: warm median | tuned, cache ON: cold | tuned, cache ON: warm median | cache hit % | checksum equal |
Plus the ratios Trino vs Hive and Trino vs Impala for each column, the D3 Trino-lake
row, and the result-cache row (labelled).

## Step 3 - Report, CSV/XLSX, Hue, runbook (after "go report")

1. Report (the same build script, DOCX and PDF):
   - Executive summary: headline = tuned + data cache on all engines, warm median and
     cold, equal compute. Also show BEFORE and AFTER. Say plainly which engine is
     faster where, and that the case for Trino is federation without a copy pipeline,
     one governance layer, and speed against Hive.
   - "Before and after tuning" section: extend the existing tables with the cache
     columns.
   - New section "Caching and resource parity": the audit table from Step 1, what was
     changed, cache OFF vs cache ON per engine (cold and warm, with a grouped bar
     chart), cache hit ratios, the result-cache row (labelled),
     and every remaining asymmetry that could not be removed.
   - D3 decomposition: engine speed vs the cost of the live Oracle hop, with the Oracle
     Free limit stated.
   - 10x statement per baseline, as measured. The tuned-Trino vs untuned-Hive figure
     appears only as a labelled footnote, never in the headline. The materialized view
     stays separate and labelled.
   - Render every page; check tables and charts for overflow and legibility.
2. Update docs/reports/RFD_Before_After_Tuning.csv and .xlsx with the cache columns and
   a sheet for the parity audit.
3. Update BENCHMARK.md, TUNING.md (cache settings, how to apply and revert), SIZING.md and
   the README status table.
4. Hue "RFD PoC" folder: update the descriptions of the D3 and D4 saved queries (BEFORE
   and AFTER) with the cache-on expected runtimes; add "D3 - Trino lake copy". Test each.
5. DEMO_RUNBOOK.md: add a warm-up step before the demo (run D3 and D4 once on each
   engine so the caches are warm), with the expected cold and warm times, so the demo
   shows the same numbers as the report.

## Done when

- The parity audit is in the report, with every asymmetry removed or stated.
- Cache-on numbers are measured cold and warm on all three engines, with checksums
  equal.
- Report, CSV/XLSX, Hue saved queries and runbook are updated.
- Shared warehouses are back at their recorded sizes.
Commit. Then STOP and wait for "go push".

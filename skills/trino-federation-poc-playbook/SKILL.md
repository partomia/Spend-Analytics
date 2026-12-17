---
name: trino-federation-poc-playbook
description: Knowledge hub from a full Trino data-federation PoC on Cloudera (CDW Trino 481, Impala, Hive LLAP; live Oracle and MySQL on EC2; Iceberg lake; Ranger; CAI model API; Hue; Data Visualization; evidence-built report and customer decks). Use it whenever planning, running, measuring, troubleshooting or writing up a federation or query-engine benchmark or PoC on Cloudera - Trino vs Impala vs Hive comparisons, equal-compute or production-size runs, tuning before/after, cache parity, live JDBC source reads (single split, parallel range reads, source load), Ranger masking and row filters across engines, deploying a query as a CAI model REST API, using Trino's own REST API (POST /v1/statement, nextUri, impersonation, prepared statements) or exposing governed data products over an API (SECURITY INVOKER views, a GET/PUT/POST/DELETE gateway), Hue saved-query import, JDBC client fetch benchmarks (Simba driver, spooling), building an evidence-based report with neutral names, or aligning customer decks with a report - even if the user does not mention this PoC by name.
---

# Trino federation PoC playbook

Lessons from a complete federation PoC (2B-row Iceberg fact, live Oracle and MySQL, three engines, governance, BI, REST API,
report and decks). The body below holds the principles that apply to any such PoC; the reference files hold the detail.
Read only the reference that matches the task.

## Principles that held up (and why)

1. **Every number from an evidence file, with its conditions next to it.** A number without its compute, cache state,
   tuned/untuned label and date gets misquoted. Store raw run JSON per run; build tables and charts only from those files.
2. **Separate the comparisons; never mix them.** Equal compute (same vCPU per engine) is the engine comparison.
   Production size (each engine as deployed) is a labelled scaling result, with vCPU per query and CPU seconds shown
   beside the time; no "faster" claim without the compute. Tuned vs tuned is the headline; tuned vs untuned stays a
   footnote. Pre-computation (materialized views, result/tuple caches) is labelled as such, never as engine speed.
3. **A query technique is not an engine result.** Example: splitting a live Oracle read into parallel range reads is
   compared only with the same engine (single read vs parallel vs lake copy), never with another engine.
4. **Correctness before speed.** Every run checks its result checksum against a reference (row count plus sums), on
   every engine and for every governance profile. A fast wrong answer is not a result.
5. **Prove the mechanism before timing it.** Pushdown (ranges in the plan and in the source's SQL), parallelism
   (scan start/end overlap), cache hits (hit bytes): if the proof fails, stop and report instead of timing.
6. **Measured vs inferred, said plainly.** Write "inferred" where a cause is reasoned rather than measured (e.g. the
   remainder of a JDBC scan after the source's own execution time).
7. **Configuration changes are dangerous on managed warehouses.** On CDW, one connector change put a Trino warehouse
   into an unrecoverable Error state. Default to session properties only; record the original before any change and
   revert; let the owner make platform changes in the UI. See `references/cdw-trino-operations.md`.
8. **Sources are part of the system.** Small transactional sources (Oracle Free: 2 CPU threads) bound federation speed.
   Measure source CPU and the source's own execution time before blaming the engine.
9. **Neutral names in anything that leaves the team.** Map warehouse, user, schema, project and host names to neutral
   ones at output time, and run a zero-hit grep check on the PDF, DOCX, CSV/XLSX and deck text.
10. **Stop at the agreed points.** Long sessions drift; stop, show the table, wait for the go-ahead before the next phase,
    push, report or deck change.

## Reference index - read the one you need

| Task | Read |
|---|---|
| Designing or running the benchmark: equal compute, cold/warm, BEFORE/AFTER, attribution, cache parity, 10x statement, production size and scaling | `references/benchmarking-method.md` |
| CDW warehouse operations: CLI, resizes, connectors, the incident, query info and coordinator APIs, what is exposed (spooling) | `references/cdw-trino-operations.md` |
| Live Oracle/MySQL reads: single split, source-load diagnosis, parallel range reads and how to prove them, recommendations | `references/federation-sources.md` |
| Ranger masking, row filters and RBAC across Trino, Impala and Hive; definer vs invoker views; analyst/manager tests; a non-admin user in Hue (metadata grants) | `references/governance-ranger.md` |
| Serving a query as a CAI model REST API: deployment pitfalls, isolation test, CAI API v2 quirks, load test, identity | `references/cai-model-api.md` |
| Trino's own REST API (protocol, headers, impersonation, prepared statements, cancel, monitoring) and data products natively (invoker views, lifecycle) vs a REST gateway | `references/trino-rest-api.md` |
| JDBC client fetch benchmark: Simba driver, fetch size, spooling detection, N parallel connections, MB/s basis | `references/client-fetch-benchmark.md` |
| Building the evidence report (DOCX/PDF/CSV/XLSX), neutral names check, table layout, page checks, framing rules | `references/reporting-evidence.md` |
| Aligning customer decks with the report: diff, in-place edits, overflow, notes, never overwrite | `references/decks.md` |
| Hue saved-query import files and CDV dashboards | `references/hue-cdv.md` |
| Working rules for long PoC sessions: secrets, shell pitfalls, git hygiene, stop points, communication | `references/working-rules.md` |
| This PoC's repo layout, scripts, evidence files and final numbers (a worked example) | `references/poc-specifics.md` |

## Quick start for a new federation PoC

1. Agree scope and the comparisons up front: which queries, equal compute size, production size, tuned rules, what
   counts as pre-computation. Write the rules into the runbook.
2. Build the data and validate it on every engine (counts, distributions, planted stories); store checksums.
3. Measure BEFORE (defaults), tune one lever at a time on a grid, measure AFTER; attribute each gain.
4. Audit parity (cache, threads, memory, result caches) and record what cannot be equalised.
5. Diagnose live sources (source execution vs scan time, source CPU) before any federation claim.
6. Governance, BI, API: test as each user profile; check checksums per profile. Confirm the identity first
   (`SELECT current_user`): a reused SSO browser session runs Hue as the admin and hides every mask.
7. Report from evidence with neutral names; render and check every page; then align the decks.

# R1 rollout runbook: three new columns on `silver.spend_event`

Written in Phase 4a (2026-12-04). Not executed: R1 runs in a separate approved session.

R1 adds `payee_vpa`, `card_hash` and `card_type` to Spend's `silver.spend_event` (appended after
the existing columns) and gives them export rules (`payee_vpa: encrypt`, `card_hash: drop`,
`card_type: keep`). The change is branch **`r1-silver-columns`** (commit `f9d61e5`, from `main`
at `1fdf8be`): `cde/jobs/build_silver.py`, `config/export.yaml` and `tests/test_cde_jobs.py`
only, taken from `3d8b89a` on `feature/subledger`. No sub-ledger code. Spend's full test suite
passes on it (see the Phase 4a entry in `docs/PROJECT_LOG.md`).

## What R1 costs

| Item | Figure | Source |
|---|---|---|
| Resync of `silver.spend_event` | ~31.9M rows (+~77k a day), **~6.8 GB** | 31,861,818 rows on 2026-12-03; 177 B/row today (batch 22: 77,022 rows, 13.9 MB; batch 1: 5.5 GB) + ~1.1 GB of `payee_vpa` tokens (18.3M UPI rows, 265,509 distinct VPAs) |
| Resync of `customer`, `account` | ~197k and ~232k rows, < 0.1 GB | needed so all three start at the same batch (below) |
| Export (`--resync`) | ~8-9 min | batch 1 (5.5 GB): 7.3 min (CDE run 1054); nightly incremental 2.5-2.8 min |
| Push to the Volume | ~4-9 min | nightly 3.5-4.3 min; batches 1-13 incl. 5.5 GB: 7 min (run 1335) |
| Databricks full refresh | ~4.4-6 min | the only one so far: 4.4 min (2026-11-24, update `e563d848`); incremental 1.0-1.3 min |
| CI on the merge to `main` | ~15-30 min | test ~7 min, train-validate ~3 min, cai-pipeline ~4 min; plus a `spend-scorer` build and deploy (~10 min) because `config/` is model code (`ci/cai_jobs.MODEL_CODE`) |
| Hands-on total | **~75-100 min** | |

Why all three tables resync together: `spend.start_batch` is one pipeline setting that every
table's `read_files(... WHERE _batch >= ${spend.start_batch})` uses. The `rules_hash` change
alone makes only `spend_event` a resync batch; with `start_batch` = that batch, a full refresh
would rebuild `customer` and `account` from one incremental batch and lose their history. So the
export runs with `--resync`, which writes batch N as a resync for all three tables.

## When

- After a **successful** nightly Spend run (the DAG starts 21:00 UTC and ends ~21:38), in the
  daytime window **04:00-13:00 UTC** (09:30-18:30 IST), on a day that is not the 1st (CASA-ALB
  runs 06:00 UTC on the 1st).
- Start by 09:00 UTC so that a slow step still ends well before the sibling DAGs (20:30 UTC) and
  Spend's own 21:00 run. The merge must not happen unless the export and push can follow the same
  day: once `main` and the CDE repository carry R1, the nightly export resyncs `spend_event` on
  its own (and only it), and the push then fails without starting the pipeline (safe, but the
  Databricks tables stay a day behind until steps 6-10 are done).

## Before you start (go/no-go)

| Check | Command | Go if |
|---|---|---|
| Workloads idle, last night green | `.venv/bin/python scripts/platform_ctl.py status` | no active CDE runs; last `rsingh-spend-anl-orchestration` run succeeded |
| Export state | `cde run logs --id <last export run> --type driver/stdout \| rg 'committed batch'` | the three tables are at the same batch M (22 on 2026-12-03); note M |
| Branch is current | `git fetch && git log --oneline origin/main..r1-silver-columns` | exactly one commit (R1); `origin/main` has not moved past `1fdf8be`, else rebase and rerun the tests |
| Tests | `git switch r1-silver-columns && .venv/bin/python -m pytest -q` | all pass |
| Databricks Volume space (R38) | `.venv/bin/python /tmp/vol_usage.py` (lists `.../cloudera_export/silver/*/data`), or Catalog > `spend_landing.cloudera_export` | current usage + 7 GB fits the workspace's storage allowance (on 2026-12-04 the Volume held 5.82 GB in 81 files: spend_event 5.79, account 0.03, customer 0.01; after the resync ~12.7 GB). Free Edition does not show a quota in the API: if in doubt, delete the batches before the latest full/resync (`databricks fs rm -r`), which the pipeline no longer reads after the refresh |
| Databricks token | `databricks -p spend-free current-user me` | works; the CDE credential's PAT expires 2027-02-22 |

## Steps

Set once: `AS_OF` = yesterday (the nightly run's as_of), `M` = the batch from the pre-checks,
`N = M + 1`. Each step: command, expected output, time, go/no-go. Stop at the first no-go and go
to Rollback.

### 1. Merge `r1-silver-columns` to `main` (~2 min, then CI 15-30 min)

```bash
gh pr create --base main --head r1-silver-columns --title "R1: silver.spend_event gains payee_vpa, card_hash, card_type" --body-file <(git log -1 --format=%b r1-silver-columns)
# PR checks run test + train-validate (no CAI). Then:
gh pr merge --merge --delete-branch=false
gh run watch $(gh run list --branch main --limit 1 --json databaseId -q '.[0].databaseId')
```

- Expected: the push to `main` runs `test`, `train-validate` and `cai-pipeline`. `cai-pipeline`
  starts `spend-sync-code` with `EXPECTED_GIT_SHA` = the merge commit (this is the **CAI
  sync_code**), then feature engineering, training and evaluation as a dry run, then, because
  `config/` changed, a new `spend-scorer` build and deployment.
- Go: `test` and `train-validate` green, and `spend-sync-code` succeeded (the CAI project is at
  the merge commit). A `cai-pipeline` failure on a read timeout to the CAI API (as on 2026-12-01,
  run 46721566028) is not a no-go for R1: start `spend-sync-code` by hand (below) and check the
  model with `platform_ctl.py status`.
- Manual CAI sync if needed:
  ```bash
  .venv/bin/python -c "
  import sys; sys.path.insert(0, 'scripts'); import platform_ctl as p, subprocess
  c = p.Cai(); job = next(j for j in c.jobs() if j['name'] == 'spend-sync-code')
  sha = subprocess.check_output(['git', 'rev-parse', 'origin/main'], text=True)[:12]
  print(c('POST', c.p(f\"/jobs/{job['id']}/runs\"), json={'environment': {'EXPECTED_GIT_SHA': sha}})['id'])"
  ```
  Go: the run ends `ENGINE_SUCCEEDED` (about 1-2 min).

### 2. CDE repository sync (~1 min)

```bash
cde repository sync --name rsingh-spend-anl-pipeline
cde repository download --name rsingh-spend-anl-pipeline --repository-path cde/jobs/build_silver.py --local-path /tmp/bs.py && rg -c '"card_type"' /tmp/bs.py
```

- Expected: sync succeeds; the downloaded `build_silver.py` lists `card_type` in `EVENT_COLUMNS`.
- Go: the count is >= 1. (Do not touch `rsingh-spend-anl-subl-pipeline`: it follows
  `feature/subledger`.)

### 3. Silver full refresh (~3-5 min with queueing)

`build_silver` rebuilds the three silver tables from bronze (`createOrReplace`), so a run is the
full refresh. Bronze already has `payee_vpa` (upi_txn) and `card_type` (card_master).

```bash
cde job run --name rsingh-spend-anl-build-silver --wait
cde job run --name rsingh-spend-anl-dq-check --arg=--db-prefix --arg=rsingh_spend_anl \
  --arg=--layer --arg=silver --arg=--as-of --arg=$AS_OF --arg=--pipeline-run --arg=r1-rollout --wait
```

- Expected: both succeed; build-silver ~2 min (nightly 2.0-2.7 min), dq-check ~3 min.
- Go: both `succeeded`, and dq-check's critical expectations pass (the job exits 1 otherwise).

### 4. The new columns are populated (~1 min)

```sql
-- CDW Impala (scripts/run_impala_sql.py, or Hue)
REFRESH rsingh_spend_anl_silver.spend_event;
SELECT source, count(*) n, count(payee_vpa) vpa, count(card_hash) chash, count(card_type) ctype
FROM rsingh_spend_anl_silver.spend_event GROUP BY source ORDER BY source;
```

- Expected: UPI `vpa = n`; CARD `hash = n` and `ctype = n` (locally all 581,532 CARD events had
  both); ATM and NB all three 0. Total rows equal the previous snapshot's (31,861,818 on
  2026-12-03; silver was rebuilt from the same bronze).
- Go: the pattern above holds exactly (a CARD `ctype` below `n` means card hashes missing from
  card_master: stop and look). No-go: revert per Rollback, before any export.

### 5. Export: dry run, then the resync batch (~1 min + ~8-9 min)

```bash
cde job run --name rsingh-spend-anl-export-parquet --arg=--db-prefix --arg=rsingh_spend_anl --arg=--resync --arg=--dry-run --wait
cde run logs --id <run> --type driver/stdout | rg 'batch'
cde job run --name rsingh-spend-anl-export-parquet --arg=--db-prefix --arg=rsingh_spend_anl --arg=--resync --wait
cde run logs --id <run> --type driver/stdout | rg 'committed batch|exported'
```

- Expected (dry run): `batch N resync (--resync)` for customer, account and spend_event; counts
  `I` = the source rows, `U = D = 0`.
- Expected (run): `committed batch N` for each; spend_event ~31.9M rows, ~6.8 GB (16-20 files).
- Go: the same N for all three; each `I` equals its `source_row_count`; spend_event 6-8 GB.

### 6. Push to the Volume without starting the pipeline (~5-9 min)

```bash
cde job run --name rsingh-spend-anl-push-databricks --arg=--dry-run --wait     # lists batch N per table
cde job run --name rsingh-spend-anl-push-databricks --arg=--no-trigger --wait
cde run logs --id <run> --type driver/stdout | rg 'pushed|uploaded|resync'
```

- Expected: `pushed silver.<t> batch N (resync, ...)` for all three, then the run **fails on
  purpose** with `pushed resync [...]: set spend.start_batch to it and run a full refresh` (the
  resync hold; `--no-trigger` does not skip it).
- Go: the failure message names exactly `silver.customer batch N`, `silver.account batch N`,
  `silver.spend_event batch N`, and every file upload was size-checked (no `ValueError`).

### 7. Set `spend.start_batch = N` (~1 min)

```bash
P=e4e063c8-717b-4ef9-937a-bbfcb00e2548
databricks -p spend-free pipelines get $P -o json | python3 -c "
import json,sys; s=json.load(sys.stdin)['spec']; s['configuration']['spend.start_batch']='$N'; json.dump(s, open('/tmp/r1_spec.json','w'))"
databricks -p spend-free pipelines update $P --json @/tmp/r1_spec.json
databricks -p spend-free pipelines get $P -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['spec']['configuration'])"
```

- Expected: the configuration shows `spend.start_batch: N` and `spend.root` unchanged.
- Go: exactly that.

### 8. Databricks full refresh (~4.4-6 min)

```bash
databricks -p spend-free pipelines start-update $P --full-refresh
databricks -p spend-free pipelines list-updates $P --max-results 1     # poll until COMPLETED
```

- Expected: `COMPLETED` in about 5 min (4.4 min on 2026-11-24 with 5.5 GB).
- Go: COMPLETED. FAILED: read the event log (`databricks pipelines list-pipeline-events $P`);
  the Volume still holds every batch, so a retry after a fix costs only the refresh.

### 9. Row counts against the manifests (~2 min)

On the SQL warehouse:

```sql
SELECT 'customer' t, count(*) FILTER (WHERE __END_AT IS NULL) FROM workspace.spend_silver.customer
UNION ALL SELECT 'account', count(*) FILTER (WHERE __END_AT IS NULL) FROM workspace.spend_silver.account
UNION ALL SELECT 'spend_event', count(*) FILTER (WHERE __END_AT IS NULL) FROM workspace.spend_silver.spend_event;
SELECT regexp_extract(_metadata.file_path, 'silver/([a-z_]+)/', 1) t, max(batch) b, max_by(source_row_count, batch) rows
FROM read_files('/Volumes/workspace/spend_landing/cloudera_export/silver/*/_manifests/', format => 'json', multiLine => true)
GROUP BY 1;
SELECT count(*), count(payee_vpa), count(card_type) FROM workspace.spend_silver.spend_event WHERE __END_AT IS NULL;
```

- Expected: current rows per table = batch N's `source_row_count`; `payee_vpa` and `card_type`
  counts match step 4's UPI and CARD totals. Do not count `card_hash` here: its export rule is
  `drop`, so the Databricks table has no such column.
- Go: all equal. Then R1 is done; the next nightly push (batch N+1, incremental) starts a normal
  update on its own, and `spend.start_batch` stays N.

### 10. After

- Next morning: `platform_ctl.py status` shows the nightly run green, and the push log shows
  batch N+1 incremental with a COMPLETED pipeline update.
- Merge the new `main` into `feature/subledger` (no rebase: the branch is pushed, so no force
  push). Its copy of the three files is identical, so there is no conflict; the sub-ledger
  contract test then reads the cluster's columns.

## Rollback

Say it plainly: **reverting R1 after step 5 costs a second resync.** The export rules change
back, so `rules_hash` changes again and the next export rewrites the whole of `spend_event`
(~5.7 GB without `payee_vpa`), with the same steps 5-9 (`--resync` for all three tables, push,
`spend.start_batch`, full refresh): about 25 minutes of work and another CI run, which again
rebuilds and redeploys `spend-scorer` (`config/` is model code). The Databricks tables lose the
three columns, and the sub-ledger cannot run on the cluster until R1 is re-applied (a third
resync). Prefer fixing forward.

| Stopped at | What to do | Cost |
|---|---|---|
| Steps 1-4 (no export yet) | `git revert -m 1 <merge>` on `main` via a PR; CI syncs CAI; `cde repository sync`; rerun build-silver (columns gone) | CI (~15-30 min, incl. a `spend-scorer` redeploy). **No resync**, provided the revert lands before the 21:00 UTC nightly export; if not, pause the schedule first (`platform_ctl.py stop --only cde --dry-run`, then without) and unpause after |
| Steps 5-6 (batch N on S3 or in the Volume, pipeline untouched) | Prefer finishing steps 7-9. To back out: revert as above, then export `--resync` again (batch N+1 without the columns), push `--no-trigger`, `spend.start_batch = N+1`, full refresh | a second resync (~25 min) + CI |
| Steps 7-9 (refresh failed or counts differ) | Fix forward: the batches are in the Volume; rerun the full refresh. Only if the data is wrong, revert as in the row above | refresh ~5 min; or a second resync |

`spend.start_batch` back to an earlier batch is never a rollback on its own: the earlier batches
carry the old column set and the resync batch would still be read.

# D7 / UC4: the federated query as a REST API

**Status: demonstrated (2026-12-14 19:05 UTC).** `fed-spend-api` is deployed (1 replica, 1 vCPU / 2 GB,
default resource group) and answers with the Application key. The start-up failure of attempts 1-9 was found
in the replica log and fixed (below). Evidence: `evidence/rfd2b/d7_deployed_*.json`. One replica is left
running for the demo.

## What it is

- **Model:** CAI model `fed-spend-api` in a new project, `rsingh-fed-api` (not a Spend or sub-ledger
  project). Code: `federation/rfd/api/predict.py`, deployed by `federation/rfd/api/deploy_api.py`.
- **Query:** D3 (`d3_federated.sql`): `txn_fact` on Iceberg joined with Oracle
  `FED_DEMO.CUSTOMER_PROFILE` through Trino. Every call does the Oracle hop.
- **Parameters:** sent to Trino as bind parameters (a prepared statement, `EXECUTE ... USING`), never
  pasted into the SQL text:

  | Parameter | Meaning | Default | Allowed |
  |---|---|---|---|
  | `zone` | the zone to read | `South` | North, South, East, West, Central, North-East |
  | `category` | one category or a list | D3's five | 1-20 upper-case names |
  | `min_spend` | minimum spend per customer over the window, INR | 0 | 0 or more |
  | `days` | length of the window ending at `max(txn_date)` | 90 | 1-365 |

- **Response:**
  - the rows and their columns;
  - the Trino query id and the Trino user;
  - Trino's own timings: elapsed, queued and CPU ms, processed rows and bytes;
  - the model's wall time.

## Parameters change the payload (measured locally against Trino, 2026-12-14 05:19 UTC)

| Request | Rows | Trino elapsed ms | Trino CPU ms | Trino query id |
|---|---:|---:|---:|---|
| `zone=South, min_spend=500` | 316 | 5,837 | 91,844 | 20261214_051928_00076_ghubv |
| `zone=West, min_spend=5000` | 297 | 5,109 | 65,537 | 20261214_051935_00078_ghubv |

The same function runs as the model; these two calls ran it locally (`python predict.py '<json>'`).

## Deployment log

| Time (UTC) | Attempt | Result |
|---|---|---|
| 05:20 | project created from branch `demo/trino-federation`; build | built |
| 05:21-05:41 | 1 vCPU / 4 GB x **2 replicas**, Second Resource Group | stuck "deploying" for 20 min; stopped |
| 05:42-05:52 | 1 vCPU / 4 GB x **1 replica**, Second Resource Group | stuck "deploying" for 10 min; stopped |
| 05:52-06:03 | 1 vCPU / 4 GB x **1 replica**, default resource group | stuck "deploying" for 10 min; stopped at 06:03 |
| 06:27-06:38 | 1 replica, Second Resource Group (with the new Application key in `.env`) | stuck "deploying" for 10 min; stopped |
| 06:38-06:49 | 1 replica, default resource group | stuck "deploying" for 10 min; stopped at 06:49 |
| 07:03-07:19 | 1 replica, Second Resource Group, **sub-ledger CAI workloads stopped** (about 5 of ~13 vCPU in use) | stuck "deploying" for 15 min; stopped at 07:19 |
| 07:21-07:32 | 1 replica, resource group 0 (the models' default, as `spend-scorer` and `subledger-scorer` use) | stuck "deploying" for 10.5 min; stopped at 07:32 |
| 14:38 (end not recorded) | attempt 8: 1 replica, resource group 0 (not logged at the time; found later in the deployment list, 2026-12-14 evening) | stopped |
| 18:41-18:50 | isolation test: model `poc-echo` (2-line echo, no imports), same runtime, 1 vCPU / 2 GB, default resource group | **deployed in 132 s**; one call returned HTTP 500 "context deadline exceeded" about 10 s after "deployed"; stopped; model deleted by Ravi in the UI (API v2 delete returns 501) |
| 18:51-19:03 | attempt 9: new build, current `TRINO_*` (the earlier deployments still pointed at the deleted federal-trino-1), 1 vCPU / 2 GB, default resource group | stuck "deploying"; replica log (Ravi, CAI UI): `Finish start model: failed, model code execution failed ... JSONDecodeError: Expecting value: line 1 column 1 (char 0)`, repeated every 5 s; stopped |
| 19:04-19:05 | attempt 10: `predict.py` fixed (below), rebuilt (77 s), 1 vCPU / 2 GB x 1, default resource group | **deployed in 25 s**; left running |

**Cause of attempts 1-9 (found 2026-12-14 19:03 UTC).** `predict.py` ended with a local-test block,
`if __name__ == "__main__": predict(json.loads(sys.argv[1]) ...)`. The CAI model runtime (PBJ, Jupyter kernel)
executes the model file with `__name__ == "__main__"` and `sys.argv` holding the kernel's own arguments, so every
replica start ran that block, failed with `JSONDecodeError`, and the replica never became ready. The diagnosis
job (`d7_diag.py`, a CAI job in the same project and runtime with only the `TRINO_*` variables) imported the
file as a module and the call worked (316 rows, Trino 4.4 s): files, packages (`trino` is in the runtime;
`cdsw-build.sh` exits 0), the environment and the network to the Trino warehouse were all fine.
**Fix:** the block now also requires `"ipykernel" not in sys.modules`. Also corrected: the deployment's
`TRINO_HOST` (the old deployments carried federal-trino-1's host).

**Calls (2026-12-14 19:06 UTC, Application key):**

| Request | HTTP | Rows | Customers | Trino elapsed ms | Trino CPU ms | Client s | Trino query id |
|---|---|---:|---:|---:|---:|---:|---|
| `zone=South, min_spend=500` | 200 | 316 | 1,516,098 | 4,117 | 65,478 | 6.89 | 20261214_190625_00165_5xccg |
| `zone=West, min_spend=5000` | 200 | 297 | 774,336 | 3,911 | 57,891 | 5.39 | 20261214_190633_00166_5xccg |

Same rows and customers as the local run of the same function (2026-12-14 05:19).

**Load test (20 calls each, closed loop, zones rotating, 1 replica of 1 vCPU):**

| Concurrency | OK | Errors | p50 s | p95 s | Max s | Wall s |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 20 | 0 | 7.76 | 9.21 | 9.79 | 89.9 |
| 4 | 19 | 1 (HTTP 500) | 13.92 | 21.01 | 24.72 | 84.1 |

At concurrency 4 the single replica queues requests (p50 roughly doubles); the one HTTP 500 is most likely the
gateway's 30 s deadline (inferred: the echo call failed the same way at 30 s). More concurrency needs more replicas.

**Per-user CAI quota at the time:** about 13 vCPU (inferred; the quota API is closed to this key).
In use: 9 vCPU of long-running workloads:
- spend-scorer: 2;
- spend-persona-registry: 1;
- Spend app: 2;
- subledger-scorer: 2;
- Cockpit: 2.

No jobs or sessions were running, so 2 x 1 vCPU should fit.

**Diagnosis (2026-12-14 07:32 UTC).** Seven attempts, three resource groups (3, 1 and 0), with and
without the sub-ledger's 4 vCPU freed: none left "deploying". In the same workspace, a new
`subledger-scorer` deployment went to "deployed" in under a minute (07:20). So neither the quota nor
the resource group is the cause; the `fed-spend-api` replica most likely fails at start-up. CAI API v2
exposes no replica state or logs and API v1 rejects the key, so the cause could not be read. Next step:
the model's replica logs on the CAI model page (Ravi), or a rebuild after reading them. The replica state is not exposed by
API v2, and API v1 rejects this key, so the reason it does not schedule could not be read.

## Authentication

**Resolved 2026-12-14 19:06:** with a running replica the Application key in `FED_API_KEY` is accepted
(HTTP 200). The 403s below were the gateway's answer while no replica was running.

A call needs the model's access key plus a CAI **Model API key**. The workbench API keys
(`SPEND_CAI_API_KEY`, `SUBL_CAI_API_KEY`) are refused with HTTP 403 "User API key not authorized to
access model". Also refused (06:08 UTC): `SUBL_ENDPOINT_API_KEY`, copied into `FED_API_KEY` on Ravi's instruction; and (06:26,
06:32 UTC) the new Application key Ravi put in `FED_API_KEY`. The Spend DAG calls its own model with a workbench
key in the same request format, so the 403 is most likely what the gateway returns while no replica of
`fed-spend-api` is running: the deployment, not the key, is the blocker. `d7_call.py` reads `FED_API_KEY` from `.env`.

## Identity: the caller does not reach Ranger

The API authenticates the caller in CAI (access key + API key). Inside, the model logs in to Trino
as one service user (`TRINO_USER` = `rsingh`, the PoC user). So every call:
- is authorised, masked and row-filtered as `rsingh`, not as the caller;
- appears in Trino's log and the durable `trino_query_log` as `rsingh`, with source
  `rsingh-fed-api` (4 such queries captured on 2026-12-14).

Confirmed on the deployed model (2026-12-14 19:06): every response carries `trino_user` = `rsingh` (the
service user), and the results equal that user's own run (manager: no row filter, clear values). The caller's
own Ranger policies, for example the analyst's US-only filter, do not apply through this API. Per-caller governance would need Trino impersonation of the caller's identity, which this PoC
does not do.

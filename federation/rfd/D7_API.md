# D7 / UC4: the federated query as a REST API

**Status: blocked at deployment and at authentication** (details below). No deployment is running;
nothing is left holding CAI quota. No load test, CAI metrics or screenshots exist yet. The model code, its
build, and the local test are done.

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

The caller's own Ranger policies, for example the analyst's US-only filter, do not apply through this
API. Per-caller governance would need Trino impersonation of the caller's identity, which this PoC
does not do.

# Serving a query as a Cloudera AI (CAI) model REST API

## The start-up failure that cost 9 deployments
- Symptom: deployments stuck in "deploying" for 10-20 min, on every resource group; other projects' models deployed
  in under a minute; API calls returned 403 (no replica running).
- Cause (from the replica log in the CAI UI): "Finish start model: failed, model code execution failed ...
  JSONDecodeError". The PBJ (Jupyter) model runtime executes the model file in a kernel where `__name__ == "__main__"`
  and `sys.argv` holds the kernel's arguments, so a local-test block `if __name__ == "__main__": json.loads(sys.argv[1])`
  ran at every start.
- Fix: guard the local block with `and "ipykernel" not in sys.modules` (or move it to a separate script). After the
  fix the model deployed in 25 s.

## Isolation test (do this first next time)
- Deploy a 2-line echo model (`def echo(args): return args`) in the same project, runtime and resource group. If it
  deploys, the platform and project are fine and the model code is the suspect.
- Reproduce the replica in a CAI job (same project and runtime, only the model's env vars): install what the build
  installs, import the model file AS A MODULE, call the function. If that works, the difference is the runtime's
  `__main__` execution.

## CAI API v2 quirks
- File upload works: `POST /api/v2/projects/{id}/files` multipart (field name = target path). Uploading an existing
  path creates `name(1).ext`: DELETE the path first.
- File listing works (`GET .../files/{path-url-encoded}`, can lag a few seconds); file CONTENT download returned 404
  here. Get results back by writing them to a database table, or as file names (markers) for tiny results.
- Model delete returned 501: delete in the UI. Build logs and replica state are not exposed; read the UI.
- Deployment environment is stored with the deployment: a redeploy of an old deployment keeps a stale host
  (e.g. a deleted warehouse). Pass current env vars on each new deployment.
- A call within ~10-30 s of "deployed" can return HTTP 500 "context deadline exceeded" (replica not ready; gateway
  deadline ~30 s). Wait and retry before concluding anything.
- The runtime's Java may be a JRE only (from a Hadoop CLI add-on): compile Java elsewhere (`javac --release 8`) and
  upload the class.

## Calls, load and identity
- Call: POST `https://modelservice.<cai-host>/model` with `{"accessKey": <model access key>, "request": {...}}` and
  `Authorization: Bearer <application key>`; keys from .env / CAI API, never printed.
- Bind parameters (prepared statement, EXECUTE ... USING) for request values; never format them into SQL.
- Small load test: N calls at concurrency 2 and 4; p50/p95/errors. One 1-vCPU replica queued at concurrency 4
  (p50 doubled); production uses more replicas or autoscaling.
- Every call runs as the service user (check `trino_user` in the response) - document the identity caveat.

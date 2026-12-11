# TrailHandoff

TrailHandoff coordinates cleanup of synthetic retained samples. An operator can move a lane between two active consumers while other clients keep issuing commands. PostgreSQL holds intent, revocation, the current route and confirmed outcomes. RabbitMQ transports wake-up hints. Each simulator's private filesystem journal holds the authoritative physical changes, including which sample IDs were removed.

## Run the isolated topology

Use a Linux Docker Engine with Compose v2 and a fresh project name. The verification scenario builds and tests the Go binary, starts PostgreSQL and RabbitMQ separately, and starts a coordinator, two executors, two simulators and two independent issuer containers. Project services use an internal network. The example environment values are synthetic and specific to this topology.

```sh
export COMPOSE_PROJECT_NAME=trail-demo
sh verify/topology.sh verify
sh verify/topology.sh status
sh verify/topology.sh logs
sh verify/topology.sh down
```

Verification leaves services and volumes available for examination. The `down` command removes the named project and its volumes. Images and Go module proxy can be set using `TRAIL_GO_IMAGE`, `TRAIL_PG_IMAGE`, `TRAIL_RABBIT_IMAGE`, `TRAIL_CHECK_IMAGE` and `TRAIL_GOPROXY`. The coordinator does not need an exposed host port. Use the CLI in an existing container or another container on the project's network.

## Device and command contracts

Commission a device by writing its initial inventory to its simulator, then assigning the device to a lane. The included CLI's `commission` command connects both steps. A seed contains a device ID and up to 4,096 sample records with unique IDs. Each sample has a class and a positive sequence. Initial inventory is immutable for the lifetime of the device. Repeating the same seed is safe. Placement is fixed.

`POST /v1/commands` accepts an issuer, request key, device, and selector with a class and inclusive sequence ceiling. The issuer and key identify a logical request. Repeating the same request gives the same command and position. Changing a selector or device while reusing the key returns a conflict. Commands run in increasing order per device. Pending commands remain queryable across broker and simulator outages.

A queued command can be revoked by its original issuer. The simulator records the resulting cancellation when it reaches that command in order. Once a cleanup grant exists, a later revoke returns `too_late`. The granted cleanup may still be physically pending at that point. A cleanup with no matching retained samples still records a receipt.

One transaction changes the lane owner and increments its epoch. Multi-lane movements require the expected epoch of every lane. Already granted work retains its authorization and can finish while the new owner handles later work. A new owner can obtain the same grant for recovery. Duplicate physical requests produce the original receipt and record replay observations. Rollback increments the epoch again. Workers claim only under the current lane route. The simulator validates the immutable authorization with the coordinator, applies it to its local journal and synchronizes the file before replying. An executor can retrieve a previously persisted receipt when the original response arrives late.

A coordinator terminal result names the exact physical receipt. Physical receipt and inventory APIs remain independently queryable when the coordinator's data is unavailable. The offline `journal` command can show a stopped simulator's physical state or stream receipts. Opening an active volume offline is rejected while the simulator holds its lock. The application repairs only an incomplete trailing frame on controlled reopen. Complete invalid frames make the affected device unavailable; other devices can proceed.

## Frozen reconciliation batches

The live `GET /v1/devices/{device}/audit` window is recomputed from current coordinator rows and current physical receipts on every continuation, so a late report for an old instruction can change the differences at the same resume cursor. A **frozen audit batch** fixes one reconciliation at a single order boundary: opening a batch snapshots every coordinator command record up to the device's admitted head (or an explicit `through`) and captures the device's physical receipts in fixed segments. The batch, its frozen command rows, segment observations and receipts are persisted in PostgreSQL and never updated by later reports. Paging `GET .../audit-batches/{id}/pages` serves only those frozen rows with the same cursor mechanics as the live audit, so a disconnect or a different client resuming the same cursor reproduces the identical batch of differences. Opening another batch takes a fresh snapshot at the current head and therefore sees all processing that happened in between.

Evidence is captured per segment (the page size, default 25). If a segment's terminal is unreachable when the batch is opened, that segment is recorded `unavailable` with its exact inclusive order range and the page carries a `simulator_unavailable` observation anchored at the segment boundary; the batch is returned with status `partial` instead of failing. After the terminal recovers, `POST .../audit-batches/{id}/recheck` retries exactly the originally unavailable segments against the **frozen** coordinator boundary and records an immutable, separately numbered recheck round with per-segment `recheckable` flags and fresh comparison findings. New evidence is never written back into the old batch: its pages, issue counts and segment status stay as frozen, and every recheck is retained as history (`GET .../audit-batches/{id}/rechecks[/{round}]`).

The canonical resource is `audit-batches`; the same handlers are also mounted under `audit/batches`, `audit-sessions`, `audit/sessions` and `reconciliations` (nested under the device and at `/v1` top level), and `POST /v1/devices/{device}/audit` opens a batch. The `audit-batch` CLI mirrors the actions (`--action create|list|show|pages|recheck|rechecks`).

| Endpoint | Result |
| --- | --- |
| `POST /v1/devices/{device}/audit-batches` | Freeze a coordinator+evidence batch at the current or requested boundary |
| `GET /v1/devices/{device}/audit-batches` | List a device's frozen batches (keyset pages) |
| `GET /v1/audit-batches/{batch}` | Batch manifest with fixed segments and digests |
| `GET /v1/audit-batches/{batch}/pages` | Deterministic frozen difference pages over the fixed boundary |
| `POST /v1/audit-batches/{batch}/recheck` | Record a recovery pass over the batch's unavailable segments |
| `GET /v1/audit-batches/{batch}/rechecks[/{round}]` | Immutable recheck rounds and per-segment verdicts |

## Common endpoints

| Endpoint | Result |
| --- | --- |
| `GET /v1/commands/{id}` | Intent, order, grant summary and terminal receipt |
| `GET /v1/commands/{id}/history` | Admission, revoke, grant and terminal transitions |
| `POST /v1/commands/{id}/revoke` | Request a pending cleanup cancellation |
| `POST /v1/cutovers` | Conditional lane movements |
| `GET /v1/lanes/{lane}/summary` | Current route and granted backlog |
| `GET /v1/lanes/{lane}/readiness` | Device heads observed under one route epoch |
| `GET /v1/devices/{device}/commands` | Keyset pages over a fixed submission cut, with live command state |
| `GET /v1/devices/{device}/audit` | Compare a coordinator command window with the independent device journal |
| `POST /v1/devices/{device}/audit-batches` | Open a frozen reconciliation batch pinning records and evidence |
| `GET /v1/audit-batches/{batch}/pages` | Resume the same frozen difference batch from any client |
| `POST /v1/audit-batches/{batch}/recheck` | Re-check originally unavailable segments after terminal recovery |
| `GET /v1/journals/{device}/inventory` | Retained samples at a fixed physical watermark |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window by device order |

Routes under `/internal` require the cluster key. Deployment uses an isolated private network and assumes trusted issuers, trusted operators and trusted cluster participants. No service communicates with real devices. The test-only hold controls are enabled by the verification wrapper and only affect these simulator instances. During data collection the device journal directory should remain exclusive to its simulator process. Point `verify-volume` at a stopped simulator's volume for an independent read-only comparison against coordinator records.

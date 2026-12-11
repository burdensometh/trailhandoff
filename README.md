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

After a successful `verify` run, `sh verify/topology.sh handoff` runs the dispatch-group handover witness (`verify/handoff.py`) and restarts the coordinator to confirm the authority boundary survives the restart.

Verification leaves services and volumes available for examination. The `down` command removes the named project and its volumes. Images and Go module proxy can be set using `TRAIL_GO_IMAGE`, `TRAIL_PG_IMAGE`, `TRAIL_RABBIT_IMAGE`, `TRAIL_CHECK_IMAGE` and `TRAIL_GOPROXY`. The coordinator does not need an exposed host port. Use the CLI in an existing container or another container on the project's network.

## Device and command contracts

Commission a device by writing its initial inventory to its simulator, then assigning the device to a lane. The included CLI's `commission` command connects both steps. A seed contains a device ID and up to 4,096 sample records with unique IDs. Each sample has a class and a positive sequence. Initial inventory is immutable for the lifetime of the device. Repeating the same seed is safe. Placement is fixed.

`POST /v1/commands` accepts an issuer, request key, device, and selector with a class and inclusive sequence ceiling. The issuer and key identify a logical request. Repeating the same request gives the same command and position. Changing a selector or device while reusing the key returns a conflict. Commands run in increasing order per device. Pending commands remain queryable across broker and simulator outages.

A queued command can be revoked by its original issuer. The simulator records the resulting cancellation when it reaches that command in order. Once a cleanup grant exists, a later revoke returns `too_late`. The granted cleanup may still be physically pending at that point. A cleanup with no matching retained samples still records a receipt.

One transaction changes the lane owner and increments its epoch. Multi-lane movements require the expected epoch of every lane. Already granted work retains its authorization and can finish while the new owner handles later work. A new owner can obtain the same grant for recovery. Duplicate physical requests produce the original receipt and record replay observations. Rollback increments the epoch again. Workers claim only under the current lane route. The simulator validates the immutable authorization with the coordinator, applies it to its local journal and synchronizes the file before replying. An executor can retrieve a previously persisted receipt when the original response arrives late.

A coordinator terminal result names the exact physical receipt. Physical receipt and inventory APIs remain independently queryable when the coordinator's data is unavailable. The offline `journal` command can show a stopped simulator's physical state or stream receipts. Opening an active volume offline is rejected while the simulator holds its lock. The application repairs only an incomplete trailing frame on controlled reopen. Complete invalid frames make the affected device unavailable; other devices can proceed.

## Duty-group handover

An `issuer` string is a duty seat (one operator or execution identity). When a duty crew changes personnel, the same dispatch group keeps one stable request namespace while an explicit handover moves authority from the outgoing seat to the incoming seat.

`POST /v1/groups/{group}/handovers` with `{"operator","from","to","reason","idempotency_key"}` records an immutable ledger row and advances the group revision. The transition is conditional on `from` being the current active issuer (a stale or racing handover returns `stale_authority`); repeating the same transfer or replaying its idempotency key returns the original row with `"replayed": true` instead of advancing again. The same resource is also served under `/v1/dispatch-groups` and `/v1/crews`, and `POST /v1/handovers` accepts the group in the body with `from_issuer`/`to_issuer` aliases. `POST /v1/groups` registers a group with its founding issuer; `GET /v1/groups`, `GET /v1/groups/{group}` and `GET /v1/groups/{group}/handovers` expose state and history.

After a handover, a retry of an old request from the new seat uses the same request key and canonical selector fingerprint: `POST /v1/commands` returns the original command (same id, device order, original `issuer`, grant and terminal receipt) with `"replayed": true`, plus `group`, `authority` (`active`/`superseded`/`independent`) and `resolved_issuer`. The successor may revoke the group's still-revocable commands through `POST /v1/commands/{id}/revoke`; revocation state and the `too_late` rule are unchanged once a cleanup grant exists. A superseded seat may still replay its own old keys, but a new key submitted under that group is rejected with HTTP 409 `authority_transferred`. An issuer bound to one group cannot anchor another (`issuer_bound`). Issuers with no handover record remain independent channels whose namespace is their issuer name, so other duty groups (for example the `crew-a` and `crew-b` containers) behave exactly as before. All group and handover state lives in PostgreSQL, so repeated handovers, duplicate requests and coordinator restarts preserve the boundary. The opt-in witness `sh verify/topology.sh handoff` runs this scenario against the live topology and then restarts the coordinator to verify persistence.

## Common endpoints

| Endpoint | Result |
| --- | --- |
| `GET /v1/commands/{id}` | Intent, order, grant summary and terminal receipt |
| `GET /v1/commands/{id}/history` | Admission, revoke, grant and terminal transitions |
| `POST /v1/commands/{id}/revoke` | Request a pending cleanup cancellation |
| `POST /v1/cutovers` | Conditional lane movements |
| `POST /v1/groups` | Register a dispatch group with its founding issuer |
| `GET /v1/groups/{group}` | Current active seat and handover revision |
| `GET /v1/groups/{group}/handovers` | Immutable group authority-transfer history |
| `POST /v1/groups/{group}/handovers` | Transfer group dispatch authority to a new issuer |
| `POST /v1/handovers` | Body-addressed handover with field-name aliases |
| `GET /v1/lanes/{lane}/summary` | Current route and granted backlog |
| `GET /v1/lanes/{lane}/readiness` | Device heads observed under one route epoch |
| `GET /v1/devices/{device}/commands` | Keyset pages over a fixed submission cut, with live command state |
| `GET /v1/devices/{device}/audit` | Compare a coordinator command window with the independent device journal |
| `GET /v1/journals/{device}/inventory` | Retained samples at a fixed physical watermark |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window by device order |

Routes under `/internal` require the cluster key. Deployment uses an isolated private network and assumes trusted issuers, trusted operators and trusted cluster participants. No service communicates with real devices. The test-only hold controls are enabled by the verification wrapper and only affect these simulator instances. During data collection the device journal directory should remain exclusive to its simulator process. Point `verify-volume` at a stopped simulator's volume for an independent read-only comparison against coordinator records.

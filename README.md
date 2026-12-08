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

## Reviewed cutover approvals

A duty operator reviews a batch of lanes across paginated device listings, and a device can join a lane while the review is still in progress. An approval binds the complete route ownership and device membership of every requested lane into an immutable, traceable manifest before the review concludes. The manifest is persisted per approval with a digest per lane and one batch-wide `manifest_digest`; paging over the bound rows uses that fixed snapshot, so a device admitted afterwards never shifts an already reviewed page or silently joins the cutover.

Submitting the approval re-reads every lane and its full device membership inside one serializable transaction and compares it with the bound manifest. If any lane's owner or epoch changed, or any member joined, left, changed lane or changed simulator placement, the whole batch is rejected with `manifest_drift` (HTTP 409) and every lane stays on its original owner and epoch. The response names the first diverging lane and the drift kind. Command state is deliberately outside the comparison: in-flight cleanup grants, revocations and continued issuing do not invalidate the approval, and grants issued before the cutover keep their original epoch authorization.

| Endpoint | Result |
| --- | --- |
| `POST /v1/approvals` | Bind an immutable device manifest to a batch of lane moves |
| `GET /v1/approvals/{approval}` | The bound manifest with per-lane digests |
| `GET /v1/approvals/{approval}/devices` | Keyset pages over the fixed bound device snapshot |
| `GET /v1/approvals/{approval}/check` | Revalidate the manifest without moving any lane |
| `POST /v1/approvals/{approval}/submit` | Atomically apply the batch when the manifest still matches |
| `POST /v1/approvals/{approval}/abandon` | Retire an approval while retaining its manifest for traceability |

The `approve` CLI mirrors these actions (`bind`, `show`, `devices`, `check`, `submit`, `abandon`). The direct `POST /v1/cutovers` conditional move remains available for movements that do not need a pre-bound manifest.

A coordinator terminal result names the exact physical receipt. Physical receipt and inventory APIs remain independently queryable when the coordinator's data is unavailable. The offline `journal` command can show a stopped simulator's physical state or stream receipts. Opening an active volume offline is rejected while the simulator holds its lock. The application repairs only an incomplete trailing frame on controlled reopen. Complete invalid frames make the affected device unavailable; other devices can proceed.

## Common endpoints

| Endpoint | Result |
| --- | --- |
| `GET /v1/commands/{id}` | Intent, order, grant summary and terminal receipt |
| `GET /v1/commands/{id}/history` | Admission, revoke, grant and terminal transitions |
| `POST /v1/commands/{id}/revoke` | Request a pending cleanup cancellation |
| `POST /v1/cutovers` | Conditional lane movements |
| `POST /v1/approvals` | Bind a traceable device manifest to a reviewed batch |
| `POST /v1/approvals/{approval}/submit` | Apply the batch only while its manifest still matches |
| `GET /v1/lanes/{lane}/summary` | Current route and granted backlog |
| `GET /v1/lanes/{lane}/readiness` | Device heads observed under one route epoch |
| `GET /v1/devices/{device}/commands` | Keyset pages over a fixed submission cut, with live command state |
| `GET /v1/devices/{device}/audit` | Compare a coordinator command window with the independent device journal |
| `GET /v1/journals/{device}/inventory` | Retained samples at a fixed physical watermark |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window by device order |

Routes under `/internal` require the cluster key. Deployment uses an isolated private network and assumes trusted issuers, trusted operators and trusted cluster participants. No service communicates with real devices. The test-only hold controls are enabled by the verification wrapper and only affect these simulator instances. During data collection the device journal directory should remain exclusive to its simulator process. Point `verify-volume` at a stopped simulator's volume for an independent read-only comparison against coordinator records.

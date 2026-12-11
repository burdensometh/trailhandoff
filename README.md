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

### Large deletion details and bounded reports

A single cleanup can remove up to 4,096 sample IDs, so a terminal receipt with its full `removed` list can be hundreds of KiB. Every regular report that embeds a deletion detail is therefore bounded to a single response of at most 64 KiB (the JSON body):

- When the complete receipt and command envelope fit inside the budget, the response is emitted in the legacy shape with the full inline `receipt.removed` array and no `details` field. Short reports are byte-for-byte compatible with existing clients.
- When the list is long, the terminal report keeps every receipt proof field (`outcome`, `grant_digest`, `effect_digest`, `recorded_at`) but externalizes the ordered list: `receipt.removed` is an empty marker and `receipt.details` (also mirrored at `command.details`) carries a verifiable manifest plus the first budgeted page.
- The manifest is content-addressed by `id`/`digest`, the SHA-256 of the compact canonical JSON array of the complete sorted removed IDs, and it is bound to the sealed receipt through `effect_digest`. The same physical receipt — a late executor report, a retry, a duplicate confirmation, an executor replay, or a coordinator/simulator restart — always resolves to the same manifest identifier and pagination resource.

Page the complete original detail with the shared `cursor`/`limit` convention (or plain `after`/`offset`); each page repeats the manifest header and stays within the budget:

| Resource | Purpose |
| --- | --- |
| `GET /v1/commands/{id}/details` | Pages of the coordinator's persisted terminal deletion detail with manifest and `next` cursor |
| `GET /v1/journals/{device}/receipts/{id}/details` | The same pages straight from the authoritative physical journal receipt |
| `GET /v1/journals/{device}/receipts/{id}` | Bounded physical receipt report; add `?full=1` for the complete sealed receipt (used by executor recovery and reconciliation) |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window; `?full=1` restores the legacy full-receipt page used by audit |

Assemble all `rows` across `next` pages and check `sha256(canonical(ids)) == details.digest` and `details.effect_digest == receipt.effect_digest`. The operator CLI mirrors this flow: `trailhandoff details --command <id> [--simulator-url <origin>] [--page 200] [--cursor <cursor>]` pages the list and prints a `verified:true` summary after digest verification. The executor-to-coordinator report and the simulator apply response still carry the complete sealed receipt (the handoff is unchanged); only duty-facing read reports are bounded. Per-device keyset pages (`/v1/devices/{device}/commands`) apply the same budget: long lists are externalized and, for metadata-heavy pages, trailing rows are trimmed with a recomputed cursor so a full scan still visits every command in order.


## Common endpoints

| Endpoint | Result |
| --- | --- |
| `GET /v1/commands/{id}` | Intent, order, grant summary and bounded terminal receipt (inline `removed` for short reports, `details` manifest/pages for long ones) |
| `GET /v1/commands/{id}/details` | Budget-bounded pages of the complete removal detail with count and digest |
| `GET /v1/commands/{id}/history` | Admission, revoke, grant and terminal transitions |
| `POST /v1/commands/{id}/revoke` | Request a pending cleanup cancellation |
| `POST /v1/cutovers` | Conditional lane movements |
| `GET /v1/lanes/{lane}/summary` | Current route and granted backlog |
| `GET /v1/lanes/{lane}/readiness` | Device heads observed under one route epoch |
| `GET /v1/lanes/{lane}/movements` | Conditional lane movement history |
| `GET /v1/devices/{device}/commands` | Keyset pages over a fixed submission cut, with live command state and 64 KiB report bounding |
| `GET /v1/devices/{device}/audit` | Compare a coordinator command window with the independent device journal |
| `GET /v1/journals/{device}/inventory` | Retained samples at a fixed physical watermark |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window by device order (`?full=1` for complete receipts) |
| `GET /v1/journals/{device}/receipts/{id}` | One physical receipt, bounded for long lists (`?full=1` for the sealed receipt) |
| `GET /v1/journals/{device}/receipts/{id}/details` | Budget-bounded pages of one receipt's complete removed-sample detail |

Routes under `/internal` require the cluster key. Deployment uses an isolated private network and assumes trusted issuers, trusted operators and trusted cluster participants. No service communicates with real devices. The test-only hold controls are enabled by the verification wrapper and only affect these simulator instances. During data collection the device journal directory should remain exclusive to its simulator process. Point `verify-volume` at a stopped simulator's volume for an independent read-only comparison against coordinator records.

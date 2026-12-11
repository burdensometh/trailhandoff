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

## Hot-journal sealing

A device journal grows one checksummed frame per physical outcome. To keep the hot journal bounded, a simulator can hand a confirmed command prefix off to a sealed segment with `POST /internal/seal` (or the `seal` CLI). The prefix moves out of the hot journal into a read-only `{device}.trail.seg-N` file; the hot journal keeps its seed, a seal marker naming the segment and its chained prefix digest, and only frames after the sealed boundary.

Sealing preserves every existing contract. Receipts for sealed cleanup and cancellation commands are still served by the same command lookup and return the identical receipt entity; the receipts window spans segments and the hot tail transparently. A duplicate grant for a sealed command still claims the original receipt through the replay path, including when the old executor re-sends it after sealing. Replay frames can arrive late and are kept queryable; a prefix whose replays interleave with later commands is refused until it settles, so no observation is stranded behind a marker.

The operation runs in two phases so appends continue while the segment is materialized: a prefix snapshot under the per-device lock, segment writing outside the lock, then an atomic hot-journal swap back under the lock. A conflict while another seal advances the boundary is retried. On reopen, sealed segments are replayed before the hot journal, so the confirmed prefix and the command head are never lost and continuation never restarts numbering at one. If a crash lands after the segment is durable but before the hot swap, reopen finishes the pending swap, including repairing an incomplete trailing frame. Each segment carries a header with seed, inventory and chained prefix digests plus frame and byte counts; a checksum or digest mismatch makes the device unavailable rather than serving forged state. The offline `journal` and `verify-volume` commands follow segments and the hot journal together and report the same head, receipts and digests as the live simulator.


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
| `GET /v1/journals/{device}/inventory` | Retained samples at a fixed physical watermark |
| `GET /v1/journals/{device}/receipts` | Bounded physical receipt window by device order |

Routes under `/internal` require the cluster key. Deployment uses an isolated private network and assumes trusted issuers, trusted operators and trusted cluster participants. No service communicates with real devices. The test-only hold controls are enabled by the verification wrapper and only affect these simulator instances. During data collection the device journal directory should remain exclusive to its simulator process. Point `verify-volume` at a stopped simulator's volume for an independent read-only comparison against coordinator records.

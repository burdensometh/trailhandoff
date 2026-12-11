"""Integration witness for duty-group dispatch authority handover.

Runs inside the verification network against the coordinator and the alpha
simulator brought up by verify/topology.sh. Unlike public.py this scenario
exercises the first-class dispatch-group handover boundary:

  * the old shift admits pending work under its own issuer seat;
  * an explicit handover transfers the SAME group's dispatch authority;
  * the new seat retries old keys and receives the original command id,
    device order, original issuer and terminal receipt;
  * the new seat can cancel still-revocable backlog;
  * the superseded old seat is fenced from new work;
  * independent issuer channels (other duty groups) are unaffected;
  * repeated handovers and a coordinator restart keep the boundary.

Usage (after `sh verify/topology.sh verify`):
  sh verify/topology.sh handoff
or directly:
  python -B verify/handoff.py handoff
  python -B verify/handoff.py restart
"""

import json
import os
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

API = os.environ.get("TRAIL_API", "http://api:8080")
SIM = os.environ.get("TRAIL_SIMULATOR", "http://sim-alpha:8081")
KEY = os.environ.get("TRAIL_CLUSTER_KEY", "trail-local-synthetic-cluster")

LANE = "ho-lane"
DEVICE = "ho-group"
GROUP = "ho-duty"
OLD = "duty-day"
NEW = "duty-night"
LATE = "duty-late"
MARKER_KEY = "ho-delayed"

failures = []


def request(origin, path, body=None, *, method=None, code=200):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"X-Trail-Cluster": KEY}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(origin + path, data=data, headers=headers, method=method)
    try:
        response = urlopen(req, timeout=6)
    except HTTPError as err:
        response = err
    with response:
        decoded = json.load(response)
        assert response.code == code, (path, response.code, code, decoded)
        return decoded


def api(path, body=None, code=200, method=None):
    return request(API, path, body, method=method, code=code)


def sim(path, body=None, code=200, method=None):
    return request(SIM, path, body, method=method, code=code)


def wait(description, operation, seconds=45):
    end = time.monotonic() + seconds
    latest = None
    while time.monotonic() < end:
        try:
            value = operation()
            if value:
                print(description, flush=True)
                return value
        except (TimeoutError, URLError, ConnectionError, AssertionError) as exc:
            latest = exc
        time.sleep(0.1)
    raise AssertionError(f"timed out: {description}: {latest}")


def check(label, condition, detail=""):
    print(("PASS " if condition else "FAIL ") + label +
          ("" if condition else f" :: {detail}"), flush=True)
    if not condition:
        failures.append(label)


def issue(issuer, key, cls="cache", through=100, code=200):
    return api("/v1/commands", {
        "device": DEVICE, "issuer": issuer, "key": key,
        "selector": {"class": cls, "through": through},
    }, code=code)


def handover(frm, to, *, group=GROUP, key=None, code=200, operator="shift-lead"):
    body = {"operator": operator, "from": frm, "to": to, "reason": "duty handover"}
    if key:
        body["idempotency_key"] = key
    return api(f"/v1/groups/{group}/handovers", body, code=code)


def seed_and_hold():
    seeded = sim("/internal/seed", {"device": DEVICE, "samples": [
        {"id": "ho-old", "class": "cache", "sequence": 1},
        {"id": "ho-future", "class": "cache", "sequence": 150},
        {"id": "ho-archive", "class": "archive", "sequence": 1},
    ]})
    assert seeded["retained"] == 3 and seeded["order"] == 0, seeded
    api("/v1/lanes", {"id": LANE, "owner": "legacy"})
    api("/v1/devices", {"id": DEVICE, "lane": LANE, "simulator": "alpha"})
    # Pin order 1 after its physical commit so the head report is held and the
    # later orders stay queued behind it while the handover is exercised.
    sim("/internal/holds", {"device": DEVICE, "order": 1, "point": "after_commit"})


def run_handoff():
    seed_and_hold()

    first = issue(OLD, MARKER_KEY)["command"]
    second = issue(OLD, "ho-cancel", cls="archive", through=1)["command"]
    third = issue(OLD, "ho-backlog", cls="cache", through=50)["command"]
    assert first["order"] == 1 and second["order"] == 2 and third["order"] == 3, (first, second, third)
    revoked = api(f"/v1/commands/{second['id']}/revoke", {"issuer": OLD})
    assert revoked["status"] == "revoke_pending", revoked

    wait("the legacy executor reached the held order-1 commit",
         lambda: any(h.get("pending", 0) > 0 for h in sim("/internal/holds")))

    moved = handover(OLD, NEW)
    check("handover day->night at revision 1",
          moved["version"] == 1 and moved["from"] == OLD and moved["to"] == NEW
          and moved["group"]["active_issuer"] == NEW and moved["group"]["version"] == 1
          and moved["replayed"] is False, moved)
    duplicate = handover(OLD, NEW)
    check("retried identical handover is idempotent",
          duplicate["replayed"] is True and duplicate["group"]["version"] == 1, duplicate)
    group = api(f"/v1/groups/{GROUP}")
    check("group read shows the new active seat", group["active_issuer"] == NEW, group)
    history = api(f"/v1/groups/{GROUP}/handovers")["rows"]
    check("handover ledger has one row", [r["version"] for r in history] == [1], history)

    retry_first = issue(NEW, MARKER_KEY)
    check("new seat retry returns the original command and position",
          retry_first["replayed"] is True and retry_first["command"]["id"] == first["id"]
          and retry_first["command"]["order"] == 1
          and retry_first["command"]["issuer"] == OLD
          and retry_first.get("group") == GROUP and retry_first.get("authority") == "active",
          retry_first)
    retry_second = issue(NEW, "ho-cancel", cls="archive", through=1)
    check("new seat retry of the cancellation todo returns original",
          retry_second["command"]["id"] == second["id"]
          and retry_second["command"]["status"] == "revoke_pending", retry_second)
    retry_third = issue(NEW, "ho-backlog", cls="cache", through=50)
    check("new seat retry of the backlog todo returns original",
          retry_third["command"]["id"] == third["id"], retry_third)

    cancel_second = api(f"/v1/commands/{second['id']}/revoke", {"issuer": NEW})
    check("successor re-cancels the pending cancellation idempotently",
          cancel_second["status"] == "revoke_pending", cancel_second)
    cancel_third = api(f"/v1/commands/{third['id']}/revoke", {"issuer": NEW})
    check("successor can revoke a still-queued old todo",
          cancel_third["status"] == "revoke_pending", cancel_third)
    transitions = api(f"/v1/commands/{first['id']}/history")["rows"]
    check("command history keeps the original submission actor",
          ("submitted", OLD) in [(e["kind"], e["actor"]) for e in transitions], transitions)

    blocked = issue(OLD, "old-shift-new-work", code=409)
    check("superseded old seat is fenced from new group work",
          blocked["code"] == "authority_transferred", blocked)
    old_replay = issue(OLD, MARKER_KEY)
    check("old seat replay of its own old key still resolves",
          old_replay["replayed"] is True and old_replay["command"]["id"] == first["id"], old_replay)

    crew_a = issue("ho-crew-a", "channel-work-a")
    crew_b = issue("ho-crew-b", "channel-work-b")
    check("independent duty channels keep their own namespaces and orders",
          crew_a["command"]["order"] == 4 and crew_a["command"].get("group") == "ho-crew-a"
          and crew_b["command"]["order"] == 5 and crew_b["command"].get("group") == "ho-crew-b",
          (crew_a, crew_b))
    api(f"/v1/commands/{crew_a['command']['id']}/revoke", {"issuer": "ho-crew-a"})
    cross = api(f"/v1/commands/{crew_a['command']['id']}/revoke", {"issuer": NEW}, code=403)
    check("group authority cannot touch an independent channel", cross["code"] == "forbidden", cross)

    second_ho = handover(NEW, LATE, key="ho-transition-2")
    check("second handover advances to revision 2",
          second_ho["version"] == 2 and second_ho["group"]["version"] == 2 and second_ho["to"] == LATE,
          second_ho)
    second_dup = handover(NEW, LATE, key="ho-transition-2")
    check("idempotency key replays the second handover",
          second_dup["replayed"] is True and second_dup["version"] == 2, second_dup)
    fenced_new = issue(NEW, "night-new-work", code=409)
    check("previous successor becomes fenced after the next handover",
          fenced_new["code"] == "authority_transferred", fenced_new)
    late_retry = issue(LATE, MARKER_KEY)
    check("latest seat still resolves the original request",
          late_retry["command"]["id"] == first["id"] and late_retry["replayed"] is True, late_retry)
    late_new = issue(LATE, "ho-late-new")
    check("latest seat admits new work into the group namespace at order 6",
          late_new["command"]["order"] == 6 and late_new["command"].get("group") == GROUP, late_new)

    stale = handover(OLD, "somebody-else", code=409)
    check("stale conditional handover is rejected", stale["code"] == "stale_authority", stale)
    bound = handover(LATE, "other-new", group="ho-other", code=409)
    check("an issuer bound to one group cannot anchor another",
          bound["code"] == "issuer_bound", bound)

    top = api("/v1/handovers", {"group": "ho-alias", "from": "ho-alias-old",
                                "to": "ho-alias-new", "operator": "lead"})
    check("top-level handover alias works", top["group"]["id"] == "ho-alias" and top["to"] == "ho-alias-new", top)
    alias_group = api("/v1/dispatch-groups/ho-alias")
    alias_history = api("/v1/crews/ho-alias/handovers")["rows"]
    check("dispatch-groups/crews read aliases expose the same ledger",
          alias_group["active_issuer"] == "ho-alias-new" and len(alias_history) == 1,
          (alias_group, alias_history))
    registered = api("/v1/groups", {"id": "ho-registered", "issuer": "ho-reg-seat", "operator": "lead"})
    check("group registration endpoint works and is idempotent",
          registered["version"] == 1 and api("/v1/groups", {
              "id": "ho-registered", "issuer": "ho-reg-seat", "operator": "lead"})["id"] == "ho-registered")

    stats = api(f"/v1/devices/{DEVICE}")
    check("exactly six commands were admitted (retries never duplicated)",
          stats["admitted"] == 6, stats)

    # Release the pinned head and let the real executors finish the backlog.
    sim("/internal/holds", {"device": DEVICE, "order": 1, "point": "after_commit"}, method="DELETE")

    def terminal(cid):
        row = api(f"/v1/commands/{cid}")
        return row if row["status"] in ("applied", "cancelled") else None

    done_first = wait("original delayed request reached its terminal receipt",
                      lambda: terminal(first["id"]), seconds=70)
    check("original request applied with the physical c-old removal",
          done_first["status"] == "applied" and done_first["receipt"]["removed"] == ["ho-old"],
          done_first)
    for cid, expected in [(second["id"], "cancelled"), (third["id"], "cancelled"),
                          (crew_a["command"]["id"], "cancelled"),
                          (crew_b["command"]["id"], "applied"),
                          (late_new["command"]["id"], "applied")]:
        row = wait(f"command {cid[:8]} reached terminal {expected}", lambda cid=cid: terminal(cid), seconds=70)
        check(f"backlog command {cid[:8]} terminal {expected}", row["status"] == expected, row)

    # A retry after completion queries back the original identity AND report.
    final_retry = issue(LATE, MARKER_KEY)
    check("post-completion retry returns original command with its receipt",
          final_retry["replayed"] is True and final_retry["command"]["id"] == first["id"]
          and final_retry["command"]["receipt"] is not None
          and final_retry["command"]["receipt"]["removed"] == ["ho-old"], final_retry)

    audit = api(f"/v1/devices/{DEVICE}/audit?limit=50")
    check("coordinator/device audit has no reconciliation issues", audit["issues"] == [], audit["issues"])
    journal = sim(f"/v1/journals/{DEVICE}/receipts?from=1&through=6&limit=50")["rows"]
    check("physical journal holds six ordered receipts",
          [r["order"] for r in journal] == [1, 2, 3, 4, 5, 6], journal)

    marker = {"handoff": "pass", "group": GROUP, "first": first["id"], "second": second["id"],
              "third": third["id"], "admitted": stats["admitted"]}
    print(json.dumps(marker), flush=True)
    return marker


def run_restart():
    wait("coordinator is healthy after restart", lambda: request(API, "/healthz", code=200), seconds=30)
    group = api(f"/v1/groups/{GROUP}")
    check("restart preserved active seat and revision",
          group["active_issuer"] == LATE and group["version"] == 2, group)
    rows = api(f"/v1/groups/{GROUP}/handovers")["rows"]
    check("restart preserved the handover ledger", [r["version"] for r in rows] == [1, 2], rows)
    blocked = issue(NEW, "after-restart-new-work", code=409)
    check("restart preserved the old-seat fencing boundary",
          blocked["code"] == "authority_transferred", blocked)
    retry = issue(LATE, MARKER_KEY)
    check("restart preserved cross-handover replay identity",
          retry["replayed"] is True and retry["command"]["order"] == 1
          and retry["command"]["issuer"] == OLD and retry["command"]["status"] == "applied"
          and retry["command"]["receipt"]["removed"] == ["ho-old"], retry)
    stats = api(f"/v1/devices/{DEVICE}")
    check("restart preserved admission count", stats["admitted"] == 6, stats)
    replay_ho = handover(NEW, LATE)
    check("duplicate last handover after restart stays idempotent",
          replay_ho["replayed"] is True and replay_ho["group"]["version"] == 2, replay_ho)
    print(json.dumps({"handoff_restart": "pass", "group": GROUP}), flush=True)


if __name__ == "__main__":
    role = sys.argv[1] if len(sys.argv) > 1 else "handoff"
    if role == "handoff":
        run_handoff()
    elif role == "restart":
        run_restart()
    else:
        raise SystemExit(f"unknown role {role}")
    if failures:
        print(f"{len(failures)} HANDOFF CHECK(S) FAILED: {failures}", file=sys.stderr)
        sys.exit(1)
    print("HANDOFF_WITNESS_PASS", flush=True)

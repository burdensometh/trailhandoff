"""Public integration witness. All origins are private Compose services."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = "http://api:8080"
ALPHA = "http://sim-alpha:8081"
BETA = "http://sim-beta:8081"
KEY = os.environ.get("TRAIL_CLUSTER_KEY", "trail-local-synthetic-cluster")
LANE = "north"
IDS = (("crew-a", "fast-a"), ("crew-b", "fast-b"))


def request(origin, path, body=None, *, method=None, code=200):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"X-Trail-Cluster": KEY}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(origin + path, data=data, headers=headers, method=method)
    try:
        response = urlopen(req, timeout=4)
    except HTTPError as err:
        response = err
    with response:
        decoded = json.load(response)
        assert response.code == code, (path, response.code, code, decoded)
        return decoded


def wait(description, operation, seconds=26):
    end = time.monotonic() + seconds
    latest = None
    while time.monotonic() < end:
        try:
            value = operation()
            if value:
                print(description, flush=True)
                return value
        except (TimeoutError, URLError, ConnectionError) as exc:
            latest = exc
        time.sleep(0.08)
    raise AssertionError(f"timed out: {description}: {latest}")


def post(path, body, code=200):
    return request(API, path, body, code=code)


def query(path, **params):
    return request(API, path + ("?" + urlencode(params) if params else ""))


def issue(device, issuer, key, kind="cache", through=100):
    return post("/v1/commands", {
        "device": device, "issuer": issuer, "key": key,
        "selector": {"class": kind, "through": through},
    })


def command(identifier):
    return query("/v1/commands/" + identifier)


def movement(to, epoch, extra=()):
    return post("/v1/cutovers", {"operator": "duty", "moves": [
        {"lane": LANE, "from_epoch": epoch, "to": to}, *extra,
    ]})


def terminal(identifier, expected):
    status = command(identifier)
    return status if status["status"] == expected else None


def hold(method):
    return request(ALPHA, "/internal/holds",
                   {"device": "slow-a", "order": 1, "point": "after_commit"}, method=method)


def device_stats(device):
    return query(f"/v1/devices/{device}")


def epochs(device):
    result = set()
    cursor = ""
    while True:
        page = query(f"/v1/devices/{device}/commands", cursor=cursor, limit=200)
        for row in page["rows"]:
            if row["status"] == "applied":
                result.add(row["grant"]["epoch"])
        cursor = page.get("next")
        if not cursor:
            return result


def both_clients_at(epoch):
    with ThreadPoolExecutor(max_workers=2) as app:
        return all(epoch in found for found in app.map(epochs, (device for _, device in IDS)))


def seed():
    for lane in (LANE, "aux"):
        post("/v1/lanes", {"id": lane, "owner": "legacy"})
    for machine, device, simulator in [(ALPHA, "slow-a", "alpha"),
                                        (BETA, "fast-a", "beta"), (BETA, "fast-b", "beta")]:
        fixture = {"device": device, "samples": [
            {"id": "c-old", "class": "cache", "sequence": 1},
            {"id": "c-future", "class": "cache", "sequence": 150},
            {"id": "a-retained", "class": "archive", "sequence": 1},
        ]}
        seeded = request(machine, "/internal/seed", fixture)
        assert seeded["retained"] == 3 and seeded["order"] == 0, seeded
        post("/v1/devices", {"id": device, "lane": LANE, "simulator": simulator})
    hold("POST")
    first = issue("slow-a", "duty", "delayed")
    repeat = issue("slow-a", "duty", "delayed")
    assert repeat["replayed"] and repeat["command"]["id"] == first["command"]["id"]
    second = issue("slow-a", "duty", "cancelled", "archive")
    assert second["command"]["order"] == 2
    revoked = post(f"/v1/commands/{second['command']['id']}/revoke", {"issuer": "duty"})
    assert revoked["status"] == "revoke_pending"
    wait("publisher confirmed a real RabbitMQ hint with no consumer active",
         lambda: query("/v1/status")["pump"]["published"] > 0)


def issuer(name, device):
    seen = 0
    for i in range(1, 3001):
        submitted = issue(device, name, f"work-{i}", through=min(i, 100))
        row = submitted["command"]
        assert row["order"] == i, row
        row = wait(f"{name} accepted order {i} and obtained its terminal receipt",
                   lambda: terminal(row["id"], "applied"), seconds=40)
        epoch = row["grant"]["epoch"]
        if epoch != seen:
            print(json.dumps({"issuer": name, "observed_epoch": epoch, "order": i}), flush=True)
            seen = epoch
        time.sleep(0.10)
    raise AssertionError("issuer unexpectedly exhausted its input before the controller stopped it")


def cut():
    first = issue("slow-a", "duty", "delayed")["command"]
    second = issue("slow-a", "duty", "cancelled", "archive")["command"]
    wait("legacy has committed on alpha but its HTTP reply is held",
         lambda: any(state["pending"] > 0 for state in request(ALPHA, "/internal/holds")))
    physical = request(ALPHA, f"/v1/journals/slow-a/receipts/{first['id']}")
    assert physical["removed"] == ["c-old"]
    assert command(first["id"])["status"] == "granted"
    audit = query("/v1/devices/slow-a/audit")
    assert any(row["kind"] == "awaiting_report" for row in audit["issues"]), audit
    assert post(f"/v1/commands/{first['id']}/revoke", {"issuer": "duty"}, 409)["code"] == "too_late"
    wait("both independent client containers completed work via legacy", lambda: both_clients_at(1))
    before = [device_stats(device)["admitted"] for _, device in IDS]
    bad = post("/v1/cutovers", {"operator": "duty", "moves": [
        {"lane": LANE, "from_epoch": 1, "to": "modern"},
        {"lane": "aux", "from_epoch": 19, "to": "modern"},
    ]}, 409)
    assert bad["code"] == "stale_epoch" and query("/v1/lanes/north")["epoch"] == 1
    changed = movement("modern", 1)
    assert changed[0]["epoch"] == 2, changed
    old_finish = wait("new owner reports the irreversible effect while old reply is held",
                      lambda: terminal(first["id"], "applied"))
    assert old_finish["receipt"] == physical and old_finish["grant"]["epoch"] == 1
    hold("DELETE")
    cancelled = wait("device recorded the queued cancellation in order",
                     lambda: terminal(second["id"], "cancelled"))
    assert cancelled["receipt"]["removed"] == [] and cancelled["grant"]["epoch"] == 2
    wait("both client containers continued through the switch", lambda: both_clients_at(2))
    # An epoch-2 completion can belong to a request already admitted before the switch.
    wait("both clients completed a command admitted after the pre-switch samples",
         lambda: all(device_stats(device)["completed"] > start for (_, device), start in zip(IDS, before)))
    history = query(f"/v1/commands/{first['id']}/history")["rows"]
    assert [e["kind"] for e in history] == ["submitted", "granted", "applied"], history
    retained = request(ALPHA, "/v1/journals/slow-a/inventory")["samples"]
    assert [row["id"] for row in retained] == ["a-retained", "c-future"], retained
    entries = request(ALPHA, "/v1/journals/slow-a/receipts")["rows"]
    assert [row["outcome"] for row in entries] == ["applied", "cancelled"], entries
    print(json.dumps({"marker": "cutover", "first": first["id"], "cancelled": second["id"],
                      "physical": physical["effect_digest"]}), flush=True)


def outage():
    before = [device_stats(device)["completed"] for _, device in IDS]
    slow = issue("slow-a", "duty", "outage", "archive")["command"]
    assert slow["order"] == 3
    wait("both active issuers made physical progress while alpha was stopped",
         lambda: all(device_stats(device)["completed"] >= n + 2 for (_, device), n in zip(IDS, before)))
    assert command(slow["id"])["status"] in ("queued", "granted")
    unresolved = query("/v1/devices/slow-a/audit")
    assert unresolved["issues"][0]["kind"] == "simulator_unavailable", unresolved


def check():
    wait("alpha health is back", lambda: request(ALPHA, "/healthz"))
    slow = issue("slow-a", "duty", "outage", "archive")["command"]
    row = wait("accepted work survived simulator stop and restart", lambda: terminal(slow["id"], "applied"))
    assert row["receipt"]["removed"] == ["a-retained"], row
    journal = request(ALPHA, "/v1/journals/slow-a/receipts")["rows"]
    assert [entry["order"] for entry in journal] == [1, 2, 3], journal
    assert [entry["removed"] for entry in journal] == [["c-old"], [], ["a-retained"]], journal
    assert query("/v1/devices/slow-a/audit")["issues"] == []
    movement("legacy", 2)
    wait("both live issuers finished work after rollback", lambda: both_clients_at(3))
    moves = query("/v1/lanes/north/movements")["rows"]
    assert [(row["from"], row["to"], row["epoch"]) for row in moves] == [
        ("legacy", "modern", 2), ("modern", "legacy", 3)]
    witness = request(ALPHA, "/v1/journals/slow-a/metrics")
    assert witness["order"] == 3 and witness["removed"] == 2 and witness["cancelled"] == 1, witness
    print(json.dumps({"public": "pass", "physical": witness, "two_issuers_epochs": [1, 2, 3]}), flush=True)


if __name__ == "__main__":
    role, *args = sys.argv[1:]
    {"seed": seed, "issuer": issuer, "cut": cut, "outage": outage, "check": check}[role](*args)

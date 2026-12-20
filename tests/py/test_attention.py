import json

from mdwatch.attention import items
from mdwatch.fsutil import iso

T0 = 1_800_000_000


def ev(jobid, state, t, **kw):
    return {"id": f"{jobid}:{state}:{t}", "ts": iso(T0 + t), "jobid": jobid, "state": state, **kw}


def ack(item, t, by="me", why="ok"):
    return {"item": item, "ts": iso(T0 + t), "by": by, "why": why}


def listed(events, acks=(), now=T0 + 100, timeout=30, days=14, **kw):
    return items(events, list(acks), now, timeout, days, **kw)


def test_slow_open_then_resolved_by_terminal():
    evs = [ev("1", "STARTED", 0), ev("1", "SLOW", 10)]
    [i] = listed(evs)
    assert i["id"] == "1:SLOW" and i["open"] and i["closed_by"] is None
    [i] = listed(evs + [ev("1", "FINISHED", 20)], include_closed=True)
    assert not i["open"] and i["closed_by"] == {"event": "FINISHED"}


def test_ack_closes_and_repeat_reopens():
    evs = [ev("1", "SLOW", 10)]
    [i] = listed(evs, [ack("1:SLOW", 20, "bob", "known")], include_closed=True)
    assert i["closed_by"] == {"by": "bob", "why": "known", "ts": iso(T0 + 20)}
    [i] = listed(evs + [ev("1", "SLOW", 30)], [ack("1:SLOW", 20)])
    assert i["open"] and i["count"] == 2


def test_upto_ack_ignores_clock_and_reopens_on_later_event():
    first, second = ev("1", "SLOW", 10), ev("1", "SLOW", 20)
    a = {**ack("1:SLOW", 20), "upto": first["id"]}
    assert listed([first], [a]) == []
    [i] = listed([first, second], [a])
    assert i["open"] and i["count"] == 2


def test_unparseable_ts_stays_visible():
    bad = {**ev("1", "FAILED", 0), "ts": "garbage"}
    assert [i["id"] for i in listed([bad], now=T0 + 90 * 86400)] == ["1:FAILED"]


def test_failed_needs_ack_or_success_of_same_name_and_workdir():
    failed = ev("1", "FAILED", 10, workdir="/w", name="a")
    assert listed([failed])[0]["open"]
    assert listed([failed, ev("2", "FINISHED", 20, workdir="/x", name="a")])[0]["open"]
    assert listed([failed, ev("3", "FINISHED", 20, workdir="/w", name="b")])[0]["open"]
    [i] = listed([failed, ev("2", "FINISHED", 20, workdir="/w", name="a")], include_closed=True)
    assert i["closed_by"] == {"event": "FINISHED"}


def test_preempted_open_until_requeued_or_started_or_acked():
    pre = ev("1", "PREEMPTED", 10)
    [i] = listed([pre])
    assert i["id"] == "1:PREEMPTED" and i["open"]
    for state in ("REQUEUED", "STARTED"):
        [i] = listed([pre, ev("1", state, 20)], include_closed=True)
        assert i["closed_by"] == {"event": state}
    assert listed([pre, ev("1", "CANCELLED", 20)])[0]["open"]
    assert listed([pre], [ack("1:PREEMPTED", 20)]) == []


def test_escalation_and_order():
    evs = [ev("2", "FAILED", 0), ev("3", "FAILED", 1900), ev("1", "SLOW", 1950)]
    got = listed(evs, now=T0 + 2000, timeout=30)
    assert [(i["id"], i["escalated"]) for i in got] == [
        ("2:FAILED", True), ("3:FAILED", False), ("1:SLOW", False)]


def test_days_window():
    evs = [ev("1", "FAILED", 0), ev("2", "FAILED", 14 * 86400 - 10)]
    assert [i["id"] for i in listed(evs, now=T0 + 15 * 86400)] == ["2:FAILED"]


def test_host_down_resolved_by_back():
    down = {"id": "a", "ts": iso(T0), "host_name": "h", "state": "HOST_DOWN"}
    back = {"id": "b", "ts": iso(T0 + 5), "host_name": "h", "state": "HOST_BACK"}
    [i] = listed([], host_events=[down])
    assert i["id"] == "host:h:HOST_DOWN" and i["open"]
    [i] = listed([], host_events=[down, back], include_closed=True)
    assert i["closed_by"] == {"event": "HOST_BACK"}
    again = {"id": "c", "ts": iso(T0 + 50), "host_name": "h", "state": "HOST_DOWN"}
    [i] = listed([], host_events=[down, back, again])
    assert i["open"] and i["first_ts"] == iso(T0 + 50) and i["count"] == 1


def test_ack_cli(run, home, journal):
    r = run("attention", "ack", "999:FAILED", "-m", "x")
    assert r.returncode == 2 and not (home / "journal").exists()
    journal.append("job_event", {"jobid": "7", "state": "FAILED", "name": "n"})
    def queue():
        return [i for i in json.loads(run("attention", "--json").stdout) if i["id"] != "collector"]

    assert len(queue()) == 1 and "last_id" in queue()[0]
    assert run("attention", "ack", "7:FAILED", "-m", "checked").returncode == 0
    assert queue() == []


def test_collector_silent_in_attention_cli_and_not_ackable(run, home):
    r = run("attention", "--json")
    [item] = json.loads(r.stdout)
    assert item["id"] == "collector" and item["state"] == "COLLECTOR_SILENT" and item["open"]
    assert "COLLECTOR_SILENT" in run("attention").stdout
    r = run("attention", "ack", "collector", "-m", "x")
    assert r.returncode == 2 and "cannot be acknowledged" in r.stderr


class _Idx:
    def __init__(self, events, acks):
        self.events, self.acks = events, acks

    def records(self, kind, since=None, jobid=None):
        if kind == "ack":
            return self.acks
        return [e for e in self.events if jobid is None or e["jobid"] == jobid]


def test_until_ack_holds_until_resolved_or_expiry():
    from mdwatch.attention import held

    pend = ev("1", "PENDING_TOO_LONG", 10, pend_check="none")
    resolved = {**ack("1:PENDING_TOO_LONG", 20), "upto": pend["id"], "until": "resolved"}
    assert held(_Idx([pend], [resolved]), T0 + 10**6) == {"1:PENDING_TOO_LONG": pend}
    assert held(_Idx([pend, ev("1", "STARTED", 30)], [resolved]), T0 + 40) == {}
    snooze = {**resolved, "until": T0 + 100}
    assert list(held(_Idx([pend], [snooze]), T0 + 99)) == ["1:PENDING_TOO_LONG"]
    assert held(_Idx([pend], [snooze]), T0 + 100) == {}

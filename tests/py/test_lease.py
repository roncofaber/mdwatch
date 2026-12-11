import time

from mdwatch import fsutil
from mdwatch.lease import Lease, acquire, read_lease


def test_first_acquire(home):
    assert acquire(home, "a", 100, 180, 0).epoch == 1


def test_other_host_refused(home):
    acquire(home, "a", 100, 180, 0)
    assert acquire(home, "b", 200, 180, 0) is None


def test_takeover_after_expiry(home):
    acquire(home, "a", 100, 180, 0)
    assert acquire(home, "b", 280, 180, 0).epoch == 2


def test_renew_keeps_epoch(home):
    acquire(home, "a", 100, 180, 0)
    lease = acquire(home, "a", 150, 180, 0)
    assert (lease.epoch, lease.expires) == (1, 330)


def test_lost_race_returns_none(home, monkeypatch):
    def rival(_seconds):
        fsutil.atomic_write(home / "lease", '{"host": "b", "pid": 1, "epoch": 1, "expires": 999}')

    monkeypatch.setattr(time, "sleep", rival)
    assert acquire(home, "a", 100, 180, 1.0) is None
    assert read_lease(home) == Lease("b", 1, 1, 999)


def test_unreadable_lease_is_none(home, capsys):
    home.mkdir()
    (home / "lease").write_text("{broken")
    assert read_lease(home) is None
    assert acquire(home, "a", 100, 180, 0).epoch == 1

from mdwatch.collector import CollectorState
from mdwatch.rate import _healthy_reference, healthy, learn_rate
from mdwatch.slurm import QueueRow


def row(workdir):
    return QueueRow("1", "RUNNING", "j", "n1", "1:00:00", "3-00:00:00", workdir, "None", "", "", "lr6")


def test_learn_rate_keeps_slow_windows_out_of_the_healthy_rate(cfg):
    st = CollectorState()
    for rate in (100, 101, 99, 80, 60, 102):
        learn_rate(cfg, st, "/r2", "lr6", "x", rate, 0)
    assert healthy(cfg, st, "/r2", "lr6") == 100.5


def test_replica_held_to_its_own_healthy_rate_and_a_slow_start_to_the_slowest_replica(cfg):
    st = CollectorState()
    for wd, rate in (("/r2", 112.5), ("/r3", 100.0)):
        for _ in range(3):
            learn_rate(cfg, st, wd, "lr6", "x", rate, 0)
    assert _healthy_reference(cfg, st, "x", "lr6", row("/r3"))[0] == 100.0
    for _ in range(3):
        learn_rate(cfg, st, "/new", "lr6", "x", 60.0, 0)
    assert _healthy_reference(cfg, st, "x", "lr6", row("/new"))[0] == 100.0


def test_rate_tag_per_partition():
    from mdwatch.rate import rate_for

    tags = ["rate=lr6:100/etna:70"]
    assert [rate_for(tags, p) for p in ("lr6", "etna", "etna_c40")] == ["100", "70", ""]
    assert rate_for(["rate=90"], "etna") == "90"

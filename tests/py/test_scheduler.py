import subprocess

from mdwatch import scheduler


def test_bin_path_with_spaces_and_percent_round_trips(tmp_path, monkeypatch):
    bin_path = tmp_path / "my dir" / "md%watch"
    bin_path.parent.mkdir()
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    calls = []

    def fake_run(cmd, stdin=None):
        calls.append((cmd, stdin))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(scheduler, "_run", fake_run)
    monkeypatch.setattr(scheduler, "_crontab", list)
    assert scheduler._install_cron(bin_path)
    cron_line = calls[-1][1].strip()
    assert scheduler.shlex.split(cron_line.split(scheduler.MARK)[0])[5] == str(bin_path)

    monkeypatch.setattr(scheduler, "_crontab", lambda: [cron_line])
    assert scheduler.current_bin() == str(bin_path)

    monkeypatch.setattr(scheduler, "_crontab", list)
    scheduler._install_systemd(bin_path)
    unit = (tmp_path / "xdg/systemd/user/mdwatch.service").read_text()
    assert f'ExecStart="{tmp_path}/my dir/md%%watch" watch' in unit
    assert scheduler.current_bin() == str(bin_path)

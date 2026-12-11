import pytest

from mdwatch.config import ConfigError, load_config


@pytest.fixture
def home(tmp_path):
    h = tmp_path / "home"
    h.mkdir()
    return h


def env(home, tmp_path, **extra):
    return {"MDWATCH_HOME": str(home), "HOME": str(tmp_path / "u"), **extra}


def test_defaults(home, tmp_path):
    cfg = load_config(env(home, tmp_path))
    assert cfg.get("rate_drop") == 25
    assert cfg.get("slow_repeat") == 3.0
    assert cfg.sources["rate_drop"] == "default"
    assert cfg.hooks_dir == home / "hooks.d"
    assert cfg.index_path.name.startswith("index-")
    assert cfg.probe_dirs[-1].name == "probes"


def test_default_index_is_per_home(home, tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    a = load_config(env(home, tmp_path)).index_path
    assert a == load_config(env(home, tmp_path)).index_path
    assert a != load_config(env(other, tmp_path)).index_path


def test_precedence(home, tmp_path):
    (home / "config.toml").write_text("rate_drop = 30\n")
    envfile = tmp_path / "config.env"
    envfile.write_text("MDWATCH_RATE_DROP=40\nMDWATCH_AGENT_MODEL=x\n")
    toml_only = env(home, tmp_path)
    with_file = env(home, tmp_path, MDWATCH_CONFIG=str(envfile))
    with_env = {**with_file, "MDWATCH_RATE_DROP": "50"}
    cfgs = [load_config(e) for e in (toml_only, with_file, with_env)]
    assert [c.get("rate_drop") for c in cfgs] == [30, 40, 50]
    assert [c.sources["rate_drop"] for c in cfgs] == ["config.toml", "config.env", "env"]


def test_config_env_quotes_and_comments(home, tmp_path):
    envfile = tmp_path / "config.env"
    envfile.write_text(
        '# c\nexport MDWATCH_SLOW_CHECK="/x/lrc-job-nodes -s"  # trailing\n'
        "MDWATCH_NTFY_TOPIC='t'\nOTHER=1\n"
    )
    cfg = load_config(env(home, tmp_path, MDWATCH_CONFIG=str(envfile)))
    assert cfg.get("slow_check") == "/x/lrc-job-nodes -s"
    assert cfg.get("ntfy_topic") == "t"


def test_bad_toml_names_file_and_line(home, tmp_path):
    (home / "config.toml").write_text("rate_drop = \n")
    with pytest.raises(ConfigError, match=r"config.toml.*line 1"):
        load_config(env(home, tmp_path))


def test_bad_type(home, tmp_path):
    (home / "config.toml").write_text('rate_drop = "fast"\n')
    with pytest.raises(ConfigError, match="rate_drop"):
        load_config(env(home, tmp_path))


def test_broken_toml_does_not_block_version(run, tmp_path, monkeypatch, capsys):
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.toml").write_text("rate_drop = \n")
    assert run("version").returncode == 0

    from mdwatch import cli

    monkeypatch.setenv("MDWATCH_HOME", str(home))
    monkeypatch.setitem(cli.COMMANDS, "events", lambda cfg, args: 0)
    assert cli.main(["events"]) == 2
    err = capsys.readouterr().err
    assert err.startswith("mdwatch: ") and "config.toml" in err


def test_ntfy_states_default_matches_bash(home, tmp_path):
    assert load_config(env(home, tmp_path)).get("ntfy_states") == (
        "STARTED REQUEUED PENDING_TOO_LONG DEPENDENCY_NEVER_SATISFIED NEAR_TIMEOUT STALLED SLOW "
        "SHORT_OF_TARGET HOST_DOWN HOST_BACK FINISHED FAILED TIMEOUT CANCELLED OUT_OF_MEMORY "
        "OUT_OF_TIME NODE_FAIL PREEMPTED BOOT_FAIL DEADLINE"
    )


def test_unknown_toml_setting_rejected_tables_ignored(home, tmp_path):
    (home / "config.toml").write_text("[later]\nx = 1\n")
    load_config(env(home, tmp_path))
    (home / "config.toml").write_text("rate_dorp = 30\n")
    with pytest.raises(ConfigError, match=r"config.toml.*unknown setting: rate_dorp"):
        load_config(env(home, tmp_path))


def test_config_env_unquoted_equals_and_comment(home, tmp_path):
    envfile = tmp_path / "config.env"
    envfile.write_text("MDWATCH_SLOW_CHECK=cmd --opt=1 # note\n")
    cfg = load_config(env(home, tmp_path, MDWATCH_CONFIG=str(envfile)))
    assert cfg.get("slow_check") == "cmd --opt=1"

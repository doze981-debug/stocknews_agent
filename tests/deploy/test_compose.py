"""Static checks on the compose files and .env.example (no docker needed)."""

import re
from pathlib import Path

import pytest
import yaml
from newsagent.common.settings import Settings

DEPLOY = Path(__file__).resolve().parents[2] / "deploy"
SERVICES = ["scheduler", "ingestor", "enricher", "store", "api", "sink_alert", "sink_digest"]


class _Loader(yaml.SafeLoader):
    """SafeLoader that understands compose merge tags (!override / !reset)."""


def _passthrough(loader, node):
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node, deep=True)
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node, deep=True)
    return loader.construct_scalar(node)


_Loader.add_constructor("!override", _passthrough)
_Loader.add_constructor("!reset", _passthrough)


def load(name: str) -> dict:
    return yaml.load((DEPLOY / name).read_text(), Loader=_Loader)


@pytest.fixture(scope="module")
def base() -> dict:
    return load("compose.yml")


@pytest.fixture(scope="module")
def prod() -> dict:
    return load("compose.prod.yml")


def test_all_services_share_image_and_command(base):
    for svc in SERVICES:
        s = base["services"][svc]
        assert s["image"] == "newsagent:local"
        assert s["command"] == f"python -m newsagent.{svc}"
        assert s["restart"] == "unless-stopped"
        assert s["env_file"] in (".env", [".env"])


def test_image_built_once_from_api(base):
    assert "build" in base["services"]["api"]
    for svc in SERVICES:
        if svc != "api":
            assert "build" not in base["services"][svc]


def test_depends_on(base):
    for svc in SERVICES:
        dep = base["services"][svc]["depends_on"]
        assert dep["migrate"]["condition"] == "service_completed_successfully"
        assert dep["redis"]["condition"] == "service_healthy"
        assert dep["postgres"]["condition"] == "service_healthy"


def test_migrate_runs_once(base):
    m = base["services"]["migrate"]
    assert m["restart"] == "no"
    assert "alembic upgrade head" in (
        m["command"] if isinstance(m["command"], str) else " ".join(m["command"])
    )
    assert m["depends_on"]["postgres"]["condition"] == "service_healthy"


def test_only_api_publishes_ports(base):
    for name, s in base["services"].items():
        if name == "api":
            assert s["ports"] == ["127.0.0.1:8080:8080"]
        elif name in ("postgres", "redis", "rsshub") or name in SERVICES:
            assert "ports" not in s, name


def test_config_mounted_readonly_in_all_app_services(base):
    for svc in SERVICES:
        assert "../config:/app/config:ro" in base["services"][svc]["volumes"], svc
    assert "restart" in (DEPLOY / "compose.yml").read_text().split("services:")[0]


def test_app_services_have_stop_grace_period(base):
    for svc in SERVICES:
        assert base["services"][svc]["stop_grace_period"] == "60s", svc


def test_e2e_disables_digest_lag():
    e2e = load("compose.e2e.yml")
    assert str(e2e["x-e2e-env"]["DIGEST_LAG_MINUTES"]) == "0"


def test_redis_aof_and_version(base):
    r = base["services"]["redis"]
    cmd = r["command"] if isinstance(r["command"], str) else " ".join(r["command"])
    assert "--appendonly yes" in cmd and "--appendfsync everysec" in cmd
    major = int(re.match(r"redis:(\d+)", r["image"]).group(1))
    assert major >= 7  # EXPIRE NX needs Redis 7
    assert r["volumes"]


def test_postgres_healthcheck_and_volume(base):
    p = base["services"]["postgres"]
    assert p["image"].startswith("postgres:16")
    assert "pg_isready" in " ".join(p["healthcheck"]["test"])
    assert p["volumes"]


def test_digest_volume_and_rsshub(base):
    assert any(
        v.startswith("digests:/data/digests") for v in base["services"]["sink_digest"]["volumes"]
    )
    assert base["services"]["rsshub"]["image"].startswith("${RSSHUB_IMAGE:-diygod/rsshub:")
    assert {"pgdata", "redisdata", "digests"} <= set(base["volumes"])


def test_observability_profile(base):
    for name in ("prometheus", "grafana"):
        assert base["services"][name]["profiles"] == ["observability"]
    assert base["services"]["grafana"]["ports"] == ["127.0.0.1:3000:3000"]
    prom = yaml.safe_load((DEPLOY / "prometheus.yml").read_text())
    targets = {
        t for sc in prom["scrape_configs"] for sg in sc["static_configs"] for t in sg["targets"]
    }
    assert targets == {f"{svc}:8080" for svc in SERVICES}
    assert all(sc.get("metrics_path", "/metrics") == "/metrics" for sc in prom["scrape_configs"])


def test_prod_overrides(prod):
    svcs = prod["services"]
    for svc in SERVICES:
        assert svcs[svc]["environment"]["ENV"] == "prod"
        assert svcs[svc]["deploy"]["resources"]["limits"]["memory"] == "256M"
    assert svcs["rsshub"]["deploy"]["resources"]["limits"]["memory"] == "512M"
    assert svcs["postgres"]["deploy"]["resources"]["limits"]["memory"] == "512M"
    assert svcs["redis"]["deploy"]["resources"]["limits"]["memory"] == "512M"
    redis_cmd = svcs["redis"]["command"]
    assert "--maxmemory 400mb" in redis_cmd and "--maxmemory-policy noeviction" in redis_cmd
    assert "--appendonly yes" in redis_cmd and "--appendfsync everysec" in redis_cmd
    assert svcs["api"]["ports"] == ["127.0.0.1:8080:8080"]


def test_prod_backup(prod):
    b = prod["services"]["backup"]
    assert b["image"].startswith("prodrigestivill/postgres-backup-local")
    assert b["environment"]["SCHEDULE"] == "@daily"
    assert str(b["environment"]["BACKUP_KEEP_DAYS"]) == "7"
    assert str(b["environment"]["BACKUP_KEEP_WEEKS"]) == "0"
    assert str(b["environment"]["BACKUP_KEEP_MONTHS"]) == "0"
    assert any(v.startswith("pgbackups:/backups") for v in b["volumes"])
    assert "pgbackups" in prod["volumes"]


def test_env_example_lists_every_setting():
    keys = set()
    for line in (DEPLOY / ".env.example").read_text().splitlines():
        m = re.match(r"#?\s*([A-Z][A-Z0-9_]*)=", line)
        if m:
            keys.add(m.group(1))
    missing = {f.upper() for f in Settings.model_fields} - keys
    assert not missing, missing
    assert "POSTGRES_PASSWORD" in keys


def test_dockerfile_creates_digest_dir_before_user():
    text = (DEPLOY / "Dockerfile").read_text()
    runtime = text.split("AS runtime", 1)[1]
    mk = runtime.index("mkdir -p /data/digests")
    assert "chown app:app /data/digests" in runtime
    assert mk < runtime.index("USER app")


def test_migrate_healthcheck_disabled(base):
    assert base["services"]["migrate"]["healthcheck"] == {"disable": True}

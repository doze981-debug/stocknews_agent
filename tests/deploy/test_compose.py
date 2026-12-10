"""Static checks on the compose files, the Dockerfile and .env.example (no docker needed)."""

import glob
import re
import tomllib
from pathlib import Path

import pytest
import yaml
from newsagent.common.settings import Settings

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "deploy"
SERVICES = [
    "scheduler",
    "ingestor",
    "enricher",
    "store",
    "api",
    "sink_alert",
    "reporter",
    "profiler",
]
# Services that read Postgres through the topic registry / repositories.
DB_SERVICES = ["enricher", "ingestor", "sink_alert", "profiler", "reporter", "api"]
COMPOSE_FILES = ["compose.yml", "compose.prod.yml", "compose.e2e.yml"]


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


def _cmd(svc: dict) -> str:
    c = svc["command"]
    return c if isinstance(c, str) else " ".join(c)


def _env_keys(text: str) -> set[str]:
    """Variables assigned (possibly commented out) in a dotenv file."""
    keys = set()
    for line in text.splitlines():
        m = re.match(r"#?\s*([A-Z][A-Z0-9_]*)=", line)
        if m:
            keys.add(m.group(1))
    return keys


def _env_value(text: str, key: str) -> str | None:
    m = re.search(rf"^{key}=(.*)$", text, re.MULTILINE)
    return m.group(1).strip() if m else None


@pytest.fixture(scope="module")
def base() -> dict:
    return load("compose.yml")


@pytest.fixture(scope="module")
def prod() -> dict:
    return load("compose.prod.yml")


@pytest.fixture(scope="module")
def e2e() -> dict:
    return load("compose.e2e.yml")


def test_all_services_share_image_and_command(base):
    for svc in SERVICES:
        s = base["services"][svc]
        assert s["image"] == "newsagent:local"
        assert s["command"] == f"python -m newsagent.{svc}"
        assert s["restart"] == "unless-stopped"
        assert s["env_file"] in (".env", [".env"])


def test_image_built_once_from_api(base):
    assert "build" in base["services"]["api"]
    for name, s in base["services"].items():
        if name != "api":
            assert "build" not in s, name


def test_depends_on(base):
    for svc in SERVICES:
        dep = base["services"][svc]["depends_on"]
        assert dep["migrate"]["condition"] == "service_completed_successfully"
        assert dep["bootstrap"]["condition"] == "service_completed_successfully"
        assert dep["redis"]["condition"] == "service_healthy"
        assert dep["postgres"]["condition"] == "service_healthy"


def test_db_services_get_database_url(base):
    env_example = (DEPLOY / ".env.example").read_text()
    assert _env_value(env_example, "DATABASE_URL").startswith("postgresql+asyncpg://")
    for svc in DB_SERVICES:
        s = base["services"][svc]
        assert s["env_file"] in (".env", [".env"]), svc  # DATABASE_URL comes from deploy/.env
        assert s["depends_on"]["postgres"]["condition"] == "service_healthy", svc


def test_migrate_runs_once(base):
    m = base["services"]["migrate"]
    assert m["restart"] == "no"
    assert "alembic upgrade head" in _cmd(m)
    assert m["depends_on"]["postgres"]["condition"] == "service_healthy"


def test_bootstrap_runs_once_after_migrate(base):
    b = base["services"]["bootstrap"]
    assert b["image"] == "newsagent:local"
    assert b["restart"] == "no"
    assert b["env_file"] in (".env", [".env"])
    assert b["healthcheck"] == {"disable": True}
    assert b["depends_on"]["migrate"]["condition"] == "service_completed_successfully"
    assert b["depends_on"]["postgres"]["condition"] == "service_healthy"
    cmd = _cmd(b)
    assert "python -m newsagent.admin bootstrap && python -m newsagent.admin seed-sources" in cmd
    assert b["command"][:2] == ["sh", "-c"]  # `&&` needs a shell


def test_sink_digest_is_gone(base, prod, e2e):
    for doc in (base, prod, e2e):
        assert "sink_digest" not in doc["services"]
    assert "digests" not in (base.get("volumes") or {})


def test_only_api_publishes_ports(base):
    for name, s in base["services"].items():
        if name == "api":
            assert s["ports"] == ["127.0.0.1:${API_HOST_PORT:-8080}:8080"]
        elif name in ("postgres", "redis", "rsshub", "bootstrap") or name in SERVICES:
            assert "ports" not in s, name


def test_config_mounted_readonly_in_all_app_services(base):
    for svc in [*SERVICES, "bootstrap"]:
        assert "../config:/app/config:ro" in base["services"][svc]["volumes"], svc
    assert "restart" in (DEPLOY / "compose.yml").read_text().split("services:")[0]


def test_app_services_have_stop_grace_period(base):
    for svc in SERVICES:
        assert base["services"][svc]["stop_grace_period"] == "60s", svc


def test_redis_aof_and_version(base):
    r = base["services"]["redis"]
    cmd = _cmd(r)
    assert "--appendonly yes" in cmd and "--appendfsync everysec" in cmd
    major = int(re.match(r"redis:(\d+)", r["image"]).group(1))
    assert major >= 7  # EXPIRE NX needs Redis 7
    assert r["volumes"]


def test_postgres_healthcheck_and_volume(base):
    p = base["services"]["postgres"]
    assert p["image"].startswith("postgres:16")
    assert "pg_isready" in " ".join(p["healthcheck"]["test"])
    assert p["volumes"]


def test_volumes(base):
    assert {"pgdata", "redisdata"} <= set(base["volumes"])


def test_rsshub_pinned_and_safe(base):
    image = base["services"]["rsshub"]["image"]
    m = re.fullmatch(r"\$\{RSSHUB_IMAGE:-diygod/rsshub:([^}]+)\}", image)
    assert m, image
    assert m.group(1) not in ("latest", "")
    env_example = (DEPLOY / ".env.example").read_text()
    pinned = _env_value(env_example, "RSSHUB_IMAGE")
    assert pinned and not pinned.endswith(":latest") and ":" in pinned
    # RSSHub must never be allowed to fetch user-supplied (private) domains.
    for name in [*COMPOSE_FILES, ".env.example"]:
        text = (DEPLOY / name).read_text()
        assert not re.search(r"^\s*ALLOW_USER_SUPPLY_UNSAFE_DOMAIN\s*[:=]", text, re.MULTILINE), (
            name
        )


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
    assert svcs["migrate"]["environment"]["ENV"] == "prod"
    assert svcs["bootstrap"]["environment"]["ENV"] == "prod"
    assert svcs["bootstrap"]["deploy"]["resources"]["limits"]["memory"] == "128M"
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
    keys = _env_keys((DEPLOY / ".env.example").read_text())
    missing = {f.upper() for f in Settings.model_fields} - keys
    assert not missing, missing
    assert "POSTGRES_PASSWORD" in keys


def test_env_example_documents_topic_manager_and_prod_rules():
    text = (DEPLOY / ".env.example").read_text()
    for key in (
        "ADMIN_API_KEY",
        "FEEDBACK_SECRET",
        "PUBLIC_BASE_URL",
        "SEC_USER_AGENT",
        "CROSSREF_MAILTO",
        "REPORT_LAG_MINUTES",
        "LLM_EST_COST_PER_CALL_USD",
        "NETGUARD_ALLOW_HOSTS",
        "NETGUARD_INTERNAL_SERVICES",
    ):
        assert key in _env_keys(text), key
    # The api refuses to start in prod without these: the file must say so.
    assert "32" in text and "FEEDBACK_SECRET" in text
    assert re.search(r"ENV=prod.*PUBLIC_BASE_URL.*https://", text, re.DOTALL)
    assert re.search(r"ENV=prod.*(user|ADMIN_API_KEY)", text, re.IGNORECASE | re.DOTALL)
    assert '["rsshub:1200"]' in text


def test_e2e_env(e2e):
    env = e2e["x-e2e-env"]
    assert str(env["REPORT_LAG_MINUTES"]) == "0"
    assert env["ENV"] == "dev"  # NETGUARD_ALLOW_HOSTS is honoured only in dev
    assert "fixtures" in env["NETGUARD_ALLOW_HOSTS"]
    assert len(env["FEEDBACK_SECRET"]) >= 32
    assert env["ADMIN_API_KEY"].startswith("nsa_") and len(env["ADMIN_API_KEY"]) >= 24
    assert '"*"' in env["LLM_MOCK_RESPONSE"]  # relevance for generated topic ids
    assert "TOPICS_PATH" not in env  # topics come from the API, not from a YAML file
    for svc in SERVICES:
        s = e2e["services"][svc]
        assert s["environment"]["REPORT_LAG_MINUTES"] == "0", svc
        for vol in s.get("volumes", []):
            assert "topics" not in vol, (svc, vol)
    profile_mock = e2e["services"]["profiler"]["environment"]["LLM_MOCK_RESPONSE"]
    assert "e2e-fixture-feed" in profile_mock


def test_e2e_bootstrap_seeds_fixture_catalog(e2e):
    b = e2e["services"]["bootstrap"]
    cmd = _cmd(b)
    assert "python -m newsagent.admin bootstrap" in cmd
    assert "seed-sources --file /app/e2e/sources_e2e.yaml" in cmd
    assert "../tests/e2e:/app/e2e:ro" in b["volumes"]
    assert (ROOT / "tests/e2e/sources_e2e.yaml").is_file()


# --------------------------------------------------------------------------- Dockerfile


def _workspace_members() -> list[str]:
    root = tomllib.loads((ROOT / "pyproject.toml").read_text())
    members: list[str] = []
    for pattern in root["tool"]["uv"]["workspace"]["members"]:
        for path in sorted(glob.glob(str(ROOT / pattern))):
            if (Path(path) / "pyproject.toml").is_file():
                members.append(Path(path).relative_to(ROOT).as_posix())
    return members


def test_dockerfile_copies_every_workspace_member_manifest():
    text = (DEPLOY / "Dockerfile").read_text()
    members = _workspace_members()
    assert {"services/profiler", "services/reporter", "services/admin"} <= set(members)
    assert "providers/scholar" in members
    for m in members:
        assert f"COPY {m}/pyproject.toml {m}/pyproject.toml" in text, m
    # Every COPYed manifest must exist, or the build (and `uv sync --frozen`) breaks.
    for src in re.findall(r"^COPY (\S+/pyproject\.toml) ", text, re.MULTILINE):
        assert (ROOT / src).is_file(), src
    assert "sink_digest" not in text


def test_dockerfile_runtime_contents():
    text = (DEPLOY / "Dockerfile").read_text()
    runtime = text.split("AS runtime", 1)[1]
    assert "COPY --chown=app:app config config" in runtime
    assert "COPY --chown=app:app scripts/verify_sources.py scripts/verify_sources.py" in runtime
    assert "/data/digests" not in text  # the reporter keeps reports in Postgres
    for f in (
        "config/sources_seed.yaml",
        "config/prompts/profile_v1.md",
        "config/prompts/report_v1.md",
        "config/prompts/enrich_v1.md",
        "scripts/verify_sources.py",
    ):
        assert (ROOT / f).is_file(), f
    assert runtime.index("COPY --chown=app:app config config") < runtime.index("USER app")


def test_dockerignore_keeps_needed_paths():
    path = ROOT / ".dockerignore"
    if not path.exists():
        return
    ignored = {line.strip().rstrip("/") for line in path.read_text().splitlines()}
    for needed in ("config", "scripts", "libs", "providers", "services", "migrations"):
        assert needed not in ignored, needed


def test_migrate_healthcheck_disabled(base):
    assert base["services"]["migrate"]["healthcheck"] == {"disable": True}


def test_e2e_images_pinned(e2e):
    image = e2e["services"]["mailpit"]["image"]
    assert re.fullmatch(r"axllent/mailpit:v\d+\.\d+\.\d+", image), image

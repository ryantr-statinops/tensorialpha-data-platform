"""Unit tests for the Phase 8 local infrastructure topology (Docker Compose)."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_PATH = ROOT / "docker-compose.yml"


def _compose() -> dict:
    return yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))


def test_mt5_terminal_service_uses_wine_image_and_persistent_prefix() -> None:
    services = _compose()["services"]
    terminal = services["mt5-terminal"]

    assert terminal["build"]["dockerfile"] == "deployments/docker/Dockerfile.mt5-terminal"
    assert (ROOT / terminal["build"]["dockerfile"]).is_file()
    volumes = terminal["volumes"]
    assert "mt5_wine_prefix:/opt/wineprefix" in volumes
    assert "mt5_wine_prefix" in _compose()["volumes"]
    assert terminal["environment"]["RPYC_PORT"] == 18812


def test_mt5_terminal_rpc_stays_internal_and_novnc_is_loopback_only() -> None:
    terminal = _compose()["services"]["mt5-terminal"]

    assert terminal["expose"] == ["18812"]
    published = [str(p) for p in terminal["ports"]]
    assert published
    assert all(p.startswith("127.0.0.1:") for p in published)
    assert not any("18812" in p for p in published)


def test_mt5_connector_waits_for_terminal_and_restarts() -> None:
    connector = _compose()["services"]["mt5-connector"]

    assert connector["depends_on"]["mt5-terminal"]["condition"] == "service_healthy"
    assert connector["restart"] == "unless-stopped"
    assert connector["environment"]["MARKETSTREAM_MT5__TERMINAL_HOST"] == "mt5-terminal"
    assert connector["environment"]["MARKETSTREAM_MT5__TERMINAL_PORT"] == 18812


def test_base_compose_publishes_no_wildcard_host_ports() -> None:
    services = _compose()["services"]
    for name, service in services.items():
        for port in service.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), f"{name} publishes {port}"

    # Core data services must stay internal-only in the base compose file.
    for name in ("redpanda", "timescaledb", "prometheus", "grafana", "dashboard", "distribution"):
        assert "ports" not in services[name], name


def test_debug_override_binds_all_dev_ports_to_loopback() -> None:
    debug = yaml.safe_load((ROOT / "docker-compose.debug.yml").read_text(encoding="utf-8"))
    debug_services = debug["services"]

    expected_targets = {
        "redpanda": "19092",
        "timescaledb": "5432",
        "prometheus": "9090",
        "grafana": "3000",
        "dashboard": "8501",
        "distribution": "8080",
        "mt5-terminal": "5901",
    }
    for name, target_port in expected_targets.items():
        ports = [str(p) for p in debug_services[name]["ports"]]
        assert ports, name
        assert all(p.startswith("127.0.0.1:") for p in ports), name
        assert any(p.rsplit(":", 1)[-1] == target_port for p in ports), name


def test_frontend_service_is_opt_in_hook_to_separate_repo() -> None:
    frontend = _compose()["services"]["frontend"]

    assert frontend["profiles"] == ["frontend"]
    assert frontend["build"]["context"] == "${FRONTEND_BUILD_CONTEXT:-../tensorialpha-frontend}"
    assert frontend["depends_on"]["distribution"]["condition"] == "service_healthy"
    assert "ports" not in frontend  # published only through frontend-proxy
    assert frontend["environment"]["NEXT_PUBLIC_API_BASE_URL"].endswith(":-/api/v1}")


def test_frontend_proxy_is_single_loopback_entrypoint_to_bff() -> None:
    proxy = _compose()["services"]["frontend-proxy"]

    assert proxy["profiles"] == ["frontend"]
    ports = [str(p) for p in proxy["ports"]]
    assert ports and all(p.startswith("127.0.0.1:") for p in ports)
    assert "{FRONTEND_PORT:-3000}" in ports[0]
    assert proxy["depends_on"]["distribution"]["condition"] == "service_healthy"
    assert "./deployments/nginx/frontend.conf:/etc/nginx/conf.d/default.conf:ro" in proxy["volumes"]

    conf = (ROOT / "deployments/nginx/frontend.conf").read_text(encoding="utf-8")
    assert "server distribution:8080" in conf
    assert "server frontend:3000" in conf
    assert "location /api/" in conf
    assert "location /ws/" in conf
    assert "proxy_set_header Upgrade $http_upgrade" in conf
    assert 'proxy_set_header Connection "upgrade"' in conf


def test_mt5_services_expose_metrics_healthchecks() -> None:
    services = _compose()["services"]
    connector_check = " ".join(services["mt5-connector"]["healthcheck"]["test"])
    processor_check = " ".join(services["processor-mt5"]["healthcheck"]["test"])

    assert "localhost:8002/metrics" in connector_check
    assert "localhost:8001/metrics" in processor_check
    assert services["processor-mt5"]["restart"] == "unless-stopped"
    terminal_check = " ".join(services["mt5-terminal"]["healthcheck"]["test"])
    assert "18812" in terminal_check

from unittest.mock import patch

from quantnet_controller.common.config import Config, _safe_env_defaults
from quantnet_controller.common.utils import get_uri_path
from quantnet_controller.server import QuantnetServer


def test_safe_env_defaults_handles_case_duplicates_and_percents(monkeypatch):
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:8888")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9999")
    monkeypatch.setenv("QNCP_TEST_PERCENT", "abc%20def")

    defaults = _safe_env_defaults()
    lowers = [k.lower() for k in defaults]
    assert lowers.count("http_proxy") == 1
    assert defaults["QNCP_TEST_PERCENT"] == "abc%%20def"

    cfg = Config()
    assert cfg is not None


def test_server_mq_auth_and_mongo_uri_env_overrides(monkeypatch, tmp_path):
    cfg_file = tmp_path / "quantnet.cfg"
    cfg_file.write_text(
        "[mq]\n"
        "host = 127.0.0.1\n"
        "port = 1883\n"
        "[database]\n"
        "default = mongodb://localhost:27017/quantnet\n"
    )
    monkeypatch.setenv("QNCP_MQ_PORT", "8883")
    monkeypatch.setenv("QNCP_MQ_USERNAME", "qncp-controller")
    monkeypatch.setenv("QNCP_MQ_PASSWORD", "ctrl-secret")
    monkeypatch.setenv("QNCP_MQ_TLS", "true")
    monkeypatch.setenv("QNCP_MQ_CA_CERTS", "/opt/quantnet/certs/ca.crt")
    monkeypatch.setenv("QNCP_MONGO_URI", "mongodb://qncp_srv:pw@127.0.0.1:27017/quantnet?authSource=quantnet")

    cfg = Config(config_file=str(cfg_file))
    mq_kwargs = cfg.mq_connection_kwargs()
    assert mq_kwargs["port"] == 8883
    assert mq_kwargs["username"] == "qncp-controller"
    assert mq_kwargs["password"] == "ctrl-secret"
    assert mq_kwargs["tls"] is True
    assert mq_kwargs["ca_certs"] == "/opt/quantnet/certs/ca.crt"

    db_uri = cfg.get("database", "default")
    assert db_uri == "mongodb://qncp_srv:pw@127.0.0.1:27017/quantnet?authSource=quantnet"
    assert get_uri_path(db_uri) == "quantnet"


def test_quantnet_server_passes_mq_kwargs(monkeypatch, tmp_path):
    cfg_file = tmp_path / "quantnet.cfg"
    cfg_file.write_text("[mq]\nhost = 127.0.0.1\nport = 8883\n")
    monkeypatch.setenv("QNCP_MQ_USERNAME", "qncp-controller")
    monkeypatch.setenv("QNCP_MQ_PASSWORD", "secret")
    monkeypatch.setenv("QNCP_MQ_TLS", "true")

    cfg = Config(config_file=str(cfg_file))
    expected = cfg.mq_connection_kwargs()
    with patch("quantnet_controller.server.ResourceManager"), \
         patch("quantnet_controller.server.RPCClient") as mock_rpc:
        QuantnetServer(cfg)
        mock_rpc.assert_called_once_with(
            cfg.rpc_client_name,
            topic="rpc/server",
            **expected,
        )

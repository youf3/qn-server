import os
import logging
from datetime import timedelta
from quantnet_controller.common.constants import Constants

try:
    import ConfigParser
except ImportError:
    import configparser as ConfigParser

log = logging.getLogger(__name__)


def _safe_env_defaults() -> dict:
    """Return case-insensitively deduplicated env vars with % escaped for ConfigParser."""
    seen = set()
    defaults = {}
    for k, v in os.environ.items():
        lk = k.lower()
        if lk in seen:
            continue
        seen.add(lk)
        defaults[k] = v.replace("%", "%%")
    return defaults


def _parse_bool(val, default=False) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return default
    return str(val).strip().lower() in ("1", "true", "yes", "on")


def find_config_file(cli_config_file=None):
    if cli_config_file:
        if not os.path.exists(cli_config_file):
            import sys

            print(f"Error: Specified configuration file '{cli_config_file}' does not exist.", file=sys.stderr)
            sys.exit(3)
        return cli_config_file

    paths = []
    if "QUANTNET_HOME" in os.environ:
        paths.append(os.path.join(os.environ["QUANTNET_HOME"], "etc", "quantnet.cfg"))

    paths.append("/opt/quantnet/etc/quantnet.cfg")

    for path in paths:
        if os.path.exists(path):
            return path


class Config:
    def __init__(
        self,
        config_file: str = None,
        mq_broker_host: str = None,
        mq_broker_port: int = None,
        mq_mongo_host: str = None,
        mq_mongo_port: int = None,
        plugin_path: str = None,
        schema_path: str = None,
        config_path: str = None,
    ):
        self.config_file = find_config_file(config_file)

        self._parser = ConfigParser.ConfigParser(_safe_env_defaults())
        if self.config_file:
            self._parser.read(self.config_file)

        self.mq_broker_host = str(self._resolve_env(mq_broker_host, "QNCP_MQ_HOST", "mq", "host", "127.0.0.1"))
        self.mq_broker_port = int(self._resolve_env(mq_broker_port, "QNCP_MQ_PORT", "mq", "port", "1883"))
        self.mq_username = str(self._resolve_env(None, "QNCP_MQ_USERNAME", "mq", "username", ""))
        self.mq_password = str(self._resolve_env(None, "QNCP_MQ_PASSWORD", "mq", "password", ""))
        self.mq_tls = _parse_bool(self._resolve_env(None, "QNCP_MQ_TLS", "mq", "tls", False), default=False)
        self.mq_ca_certs = self._resolve_env(None, "QNCP_MQ_CA_CERTS", "mq", "ca_certs", None) or None
        self.mq_certfile = self._resolve_env(None, "QNCP_MQ_CERTFILE", "mq", "certfile", None) or None
        self.mq_keyfile = self._resolve_env(None, "QNCP_MQ_KEYFILE", "mq", "keyfile", None) or None
        self.mq_tls_insecure = _parse_bool(
            self._resolve_env(None, "QNCP_MQ_TLS_INSECURE", "mq", "tls_insecure", False),
            default=False,
        )
        self.mq_mongo_host = self._resolve(mq_mongo_host, "mq", "mongo_host", "127.0.0.1")
        self.mq_mongo_port = self._resolve(mq_mongo_port, "mq", "mongo_port", "27017")

        self.rpc_server_topic = self._resolve(None, "mq", "rpc_server_topic", "rpc/qn-server")
        self.rpc_client_topic = self._resolve(None, "mq", "rpc_client_topic", "rpc")
        self.rpc_client_name = self._resolve(None, "mq", "rpc_client_name", f"qn-server-{Constants.INSTANCE_UUID}")

        self.exp_def_path = self._resolve(None, "experiment_definition", "path", Constants.DEFAULT_EXP_DEFS)

        grace_ms = self._resolve(None, "schedule_manager", "grace_period", 50)
        self.schmanager_grace_period = timedelta(milliseconds=int(grace_ms))

        self.scheduler = self._resolve(None, "scheduling", "name", Constants.DEFAULT_SCHEDULER)
        self.router = self._resolve(None, "routing", "name", Constants.DEFAULT_ROUTER)
        self.monitor = self._resolve(None, "monitoring", "name", Constants.DEFAULT_MONITOR)

        if plugin_path:
            self.plugin_path = [Constants.PLUGIN_PATH, plugin_path]
        else:
            cfg_plugin = self._resolve(None, "plugins", "path", None)
            self.plugin_path = [Constants.PLUGIN_PATH, cfg_plugin] if cfg_plugin else [Constants.PLUGIN_PATH]

        self.schema_path = schema_path if schema_path else self._resolve(None, "schemas", "path", None)

    def _resolve(self, cli_val, section, option, default):
        if cli_val is not None:
            return cli_val
        try:
            return self._parser.get(section, option)
        except (ConfigParser.NoOptionError, ConfigParser.NoSectionError):
            return default

    def _resolve_env(self, cli_val, env_key, section, option, default):
        if cli_val is not None:
            return cli_val
        env_val = os.environ.get(env_key)
        if env_val is not None and env_val != "":
            return env_val
        return self._resolve(None, section, option, default)

    def mq_connection_kwargs(self) -> dict:
        return {
            "host": self.mq_broker_host,
            "port": int(self.mq_broker_port),
            "username": self.mq_username,
            "password": self.mq_password,
            "tls": self.mq_tls,
            "ca_certs": self.mq_ca_certs,
            "certfile": self.mq_certfile,
            "keyfile": self.mq_keyfile,
            "tls_insecure": self.mq_tls_insecure,
        }

    def get(self, section, option, default=None, **kwargs):
        if section == "database" and option == "default":
            env_uri = os.environ.get("QNCP_MONGO_URI")
            if env_uri:
                return env_uri
        return self._resolve(None, section, option, default)

    def set(self, section, option, value):
        if not self._parser.has_section(section):
            self._parser.add_section(section)
        self._parser.set(section, option, str(value))


global_config = Config()

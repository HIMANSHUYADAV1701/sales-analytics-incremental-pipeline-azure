"""
config.py
---------
Loads config.yaml and resolves secrets through the Databricks secret scope
that is backed by Azure Key Vault (configured once via the Databricks CLI /
`https://<workspace-url>#secrets/createScope`, pointing at kv-sales-analytics-dev).

Keeping secret *resolution* behind one function means notebooks/jobs never
call dbutils.secrets.get directly, which makes the code testable outside
Databricks (dbutils is mocked in tests/).
"""

import os
import yaml
from dataclasses import dataclass
from typing import Any, Dict

DEFAULT_CONFIG_PATH = os.path.join(
    os.path.dirname(__file__), "..", "..", "config", "config.yaml"
)

# Name of the Databricks secret scope backed by Azure Key Vault.
# Created with:
#   databricks secrets create-scope --scope kv-sales-analytics-dev \
#       --scope-backend-type AZURE_KEYVAULT \
#       --resource-id <keyvault-resource-id> --dns-name <keyvault-dns-name>
KEY_VAULT_SCOPE = "kv-sales-analytics-dev"


@dataclass
class PipelineConfig:
    raw: Dict[str, Any]

    def __getitem__(self, key: str) -> Any:
        return self.raw[key]

    def get(self, *keys: str, default: Any = None) -> Any:
        """Safe nested getter: config.get('storage', 'bronze_path')"""
        node = self.raw
        for k in keys:
            if not isinstance(node, dict) or k not in node:
                return default
            node = node[k]
        return node


def load_config(path: str = DEFAULT_CONFIG_PATH) -> PipelineConfig:
    with open(path, "r") as f:
        raw = yaml.safe_load(f)
    return PipelineConfig(raw=raw)


def get_secret(secret_name: str, dbutils=None) -> str:
    """
    Resolve a secret by name from the Key-Vault-backed Databricks scope.

    Parameters
    ----------
    secret_name : logical secret name as defined in config.yaml -> key_vault.secrets
    dbutils     : the Databricks dbutils object, injected by the calling notebook/job.
                  Passed explicitly (rather than imported) so this module can be
                  unit tested with a simple stub.
    """
    if dbutils is None:
        # Fallback for local/CI runs: read from environment variable instead
        # of failing, so `pytest` can run outside a Databricks cluster.
        env_value = os.environ.get(secret_name.upper().replace("-", "_"))
        if env_value:
            return env_value
        raise RuntimeError(
            f"dbutils not provided and no env var fallback found for secret '{secret_name}'. "
            "This function must be called from a Databricks notebook/job context in real runs."
        )
    return dbutils.secrets.get(scope=KEY_VAULT_SCOPE, key=secret_name)

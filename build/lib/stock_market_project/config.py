import os
import yaml


def load_config(env: str) -> dict:
    config_path = os.path.join(os.path.dirname(__file__), "..", "..", "conf", f"{env}.yml")
    config_path = os.path.abspath(config_path)

    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)
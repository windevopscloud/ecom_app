"""Read a JSON secret from AWS Secrets Manager with the pod's IAM role (IRSA). Values are cached for a few minutes."""
import json
import os
import threading
import time

import boto3

_TTL_SECONDS = int(os.getenv("SECRET_CACHE_SECONDS", "300"))
_lock = threading.Lock()
_client = None
_cache: dict[str, tuple[float, dict]] = {}


def get_json_secret(name: str) -> dict:
    global _client
    now = time.monotonic()
    with _lock:
        hit = _cache.get(name)
        if hit and now - hit[0] < _TTL_SECONDS:
            return hit[1]
        if _client is None:
            _client = boto3.client("secretsmanager", region_name=os.getenv("AWS_REGION", "us-east-1"))
        value = json.loads(_client.get_secret_value(SecretId=name)["SecretString"])
        _cache[name] = (now, value)
        return value

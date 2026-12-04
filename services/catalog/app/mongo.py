"""MongoDB connection for the catalog: credentials and CA come from Secrets Manager (name in MONGO_SECRET_NAME)."""
import os
import tempfile

from ecom_common.secrets import get_json_secret

_client = None


def get_client():
    global _client
    if _client is None:
        from pymongo import MongoClient

        s = get_json_secret(os.environ["MONGO_SECRET_NAME"])
        ca = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
        ca.write(s["ca_pem"])
        ca.close()
        _client = MongoClient(s["uri"], tlsCAFile=ca.name, serverSelectionTimeoutMS=5000)
    return _client


def get_db():
    return get_client()[os.getenv("MONGO_DB", "ecom_catalog")]

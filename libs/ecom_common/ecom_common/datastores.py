"""Datastore connections. Logins and CA certificates come from Secrets Manager; the secret name is given in an environment variable
(MONGO_SECRET_NAME, REDIS_SECRET_NAME, RABBITMQ_SECRET_NAME, POSTGRES_SECRET_NAME, CASSANDRA_SECRET_NAME).
Drivers are imported inside the functions: a service installs only the drivers it uses (its requirements.txt)."""
import os
import ssl
import tempfile

from ecom_common.secrets import get_json_secret


def _ca_file(pem: str) -> str:
    f = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
    f.write(pem)
    f.close()
    return f.name


def mongo_client():
    from pymongo import MongoClient

    s = get_json_secret(os.environ["MONGO_SECRET_NAME"])
    return MongoClient(s["uri"], tlsCAFile=_ca_file(s["ca_pem"]), serverSelectionTimeoutMS=5000)


def redis_client():
    import redis

    s = get_json_secret(os.environ["REDIS_SECRET_NAME"])
    return redis.Redis(host=s["host"], port=int(s["port"]), password=s["auth_token"], ssl=bool(s.get("tls", True)), socket_timeout=5)


def rabbitmq_connection():
    import pika

    s = get_json_secret(os.environ["RABBITMQ_SECRET_NAME"])
    ctx = ssl.create_default_context(cadata=s["ca_pem"])
    params = pika.ConnectionParameters(
        host=s["host"],
        port=int(s["amqp_port"]),
        virtual_host=s["vhosts"][0] if s.get("vhosts") else "/",
        credentials=pika.PlainCredentials(s["username"], s["password"]),
        ssl_options=pika.SSLOptions(ctx, s["host"]),
        socket_timeout=5,
    )
    return pika.BlockingConnection(params)


def postgres_connection():
    import psycopg

    s = get_json_secret(os.environ["POSTGRES_SECRET_NAME"])
    return psycopg.connect(
        host=s["host"], port=int(s["port"]), dbname=s["dbname"], user=s["username"], password=s["password"],
        sslmode=s["sslmode"], sslrootcert=s["sslrootcert"], connect_timeout=5,
    )


def cassandra_session(keyspace: str | None = None):
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    try:
        # libev handles TLS reliably; the asyncio reactor hangs on TLS handshake
        from cassandra.io.libevreactor import LibevConnection as AsyncioConnection
    except Exception:
        from cassandra.io.asyncioreactor import AsyncioConnection

    s = get_json_secret(os.environ["CASSANDRA_SECRET_NAME"])
    # the driver also connects to the pod IP it learns from the cluster, which is not in the certificate: verify the CA, not the name
    ctx = ssl.create_default_context(cadata=s["ca_pem"])
    ctx.check_hostname = False
    cluster = Cluster(
        [s["host"]], port=int(s["port"]), ssl_context=ctx,
        auth_provider=PlainTextAuthProvider(s["username"], s["password"]),
        connection_class=AsyncioConnection, connect_timeout=10,
    )
    return cluster.connect(keyspace) if keyspace else cluster.connect()


# ---- connection tests used by /dbcheck ----

def check_mongo() -> dict:
    c = mongo_client()
    db = c[os.getenv("MONGO_DB", "test")]
    c.admin.command("ping")
    res = db["healthcheck"].insert_one({"check": "dbcheck"})
    found = db["healthcheck"].find_one({"_id": res.inserted_id}) is not None
    db["healthcheck"].delete_one({"_id": res.inserted_id})
    c.close()
    return {"ok": found}


def check_redis() -> dict:
    r = redis_client()
    return {"ok": bool(r.ping())}


def check_rabbitmq() -> dict:
    c = rabbitmq_connection()
    ok = c.is_open
    c.close()
    return {"ok": ok}


def check_postgres() -> dict:
    with postgres_connection() as c:
        row = c.execute("select current_user, current_database()").fetchone()
    return {"ok": True, "user": row[0], "database": row[1]}


def check_cassandra() -> dict:
    sess = cassandra_session()
    row = sess.execute("select release_version from system.local").one()
    sess.cluster.shutdown()
    return {"ok": True, "version": row[0]}


CHECKS = {
    "MONGO_SECRET_NAME": ("mongo", check_mongo),
    "REDIS_SECRET_NAME": ("redis", check_redis),
    "RABBITMQ_SECRET_NAME": ("rabbitmq", check_rabbitmq),
    "POSTGRES_SECRET_NAME": ("postgres", check_postgres),
    "CASSANDRA_SECRET_NAME": ("cassandra", check_cassandra),
}


def run_checks() -> tuple[dict, bool]:
    """Test every datastore this service is configured for."""
    results, all_ok = {}, True
    for env, (name, fn) in CHECKS.items():
        if not os.getenv(env):
            continue
        try:
            results[name] = fn()
        except Exception as exc:  # report, do not raise: one broken datastore must not hide the others
            results[name] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
            all_ok = False
    return results, all_ok

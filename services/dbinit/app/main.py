"""One-time job that creates the databases, keyspaces and grants for the services.
It is the only workload that uses the admin logins. Everything is safe to run again.

  python -m app.main postgres     role + database per service, then the SQL files as that service's own login
  python -m app.main cassandra    keyspaces and tables as the Cassandra admin, then grants to the service logins
"""
import os
import re
import sys
from pathlib import Path

from ecom_common.secrets import get_json_secret

DB_DIR = Path(__file__).parent / "db"
PG_PREFIX = os.getenv("POSTGRES_SECRET_PREFIX", "ecom/dev/postgres")


def ident(name: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"bad identifier {name!r}")
    return '"' + name + '"'


def log(msg: str) -> None:
    print(msg, flush=True)


def postgres() -> None:
    import psycopg
    from psycopg import sql

    init = get_json_secret(f"{PG_PREFIX}/_init")
    master = get_json_secret(init["master_secret_arn"])
    base = dict(host=init["host"], port=int(init["port"]), sslmode=init["sslmode"], sslrootcert=init["sslrootcert"], connect_timeout=10)

    for svc_dir in sorted(p for p in (DB_DIR / "postgres").iterdir() if p.is_dir()):
        svc = svc_dir.name
        u = get_json_secret(f"{PG_PREFIX}/{svc}")
        role, db, pw = u["username"], u["dbname"], u["password"]
        log(f"== postgres {svc}: role {role}, database {db}")

        with psycopg.connect(dbname=init["dbname"], user=master["username"], password=master["password"], autocommit=True, **base) as c:
            if c.execute("select 1 from pg_roles where rolname = %s", (role,)).fetchone():
                c.execute(sql.SQL("alter role {} with login password {}").format(sql.Identifier(role), sql.Literal(pw)))
            else:
                c.execute(sql.SQL("create role {} with login password {}").format(sql.Identifier(role), sql.Literal(pw)))
            # the master user must be allowed to hand the database to the new role (RDS master is not a superuser)
            c.execute(sql.SQL("grant {} to {} with set true").format(sql.Identifier(role), sql.Identifier(master["username"])))
            if not c.execute("select 1 from pg_database where datname = %s", (db,)).fetchone():
                c.execute(sql.SQL("create database {} owner {}").format(sql.Identifier(db), sql.Identifier(role)))
            c.execute(sql.SQL("revoke all on database {} from public").format(sql.Identifier(db)))

        # the tables are created and owned by the service's own login
        with psycopg.connect(dbname=db, user=role, password=pw, **base) as c:
            c.execute("create table if not exists schema_migrations (name text primary key, applied_at timestamptz not null default now())")
            done = {r[0] for r in c.execute("select name from schema_migrations")}
            for f in sorted(svc_dir.glob("*.sql")):
                if f.name in done:
                    log(f"   skip {f.name}")
                    continue
                c.execute(f.read_text())
                c.execute("insert into schema_migrations (name) values (%s)", (f.name,))
                log(f"   applied {f.name}")
            c.commit()


def split_cql(text: str) -> list[str]:
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip()]


def cassandra() -> None:
    import ssl

    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    try:
        # libev handles TLS reliably; the asyncio reactor hangs on TLS handshake
        from cassandra.io.libevreactor import LibevConnection as AsyncioConnection
    except Exception:
        from cassandra.io.asyncioreactor import AsyncioConnection

    s = get_json_secret(os.environ["CASSANDRA_ADMIN_SECRET_NAME"])
    # the driver also connects to the pod IP it learns from the cluster, which is not in the certificate: verify the CA, not the name
    ctx = ssl.create_default_context(cadata=s["ca_pem"])
    ctx.check_hostname = False
    cluster = Cluster(
        [s["host"]], port=int(s["port"]), ssl_context=ctx,
        auth_provider=PlainTextAuthProvider(s["username"], s["password"]),
        connection_class=AsyncioConnection, connect_timeout=15,
    )
    sess = cluster.connect()
    for f in sorted((DB_DIR / "cassandra").glob("*.cql")):
        log(f"== cassandra {f.name}")
        for stmt in split_cql(f.read_text().replace("{dc}", s["datacenter"])):
            sess.execute(stmt)
        log("   done")
    cluster.shutdown()


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else ""
    if target == "postgres":
        postgres()
    elif target == "cassandra":
        cassandra()
    else:
        sys.exit("usage: python -m app.main postgres|cassandra")

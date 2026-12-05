"""Delivery drivers and their locations (staff). Cassandra: driver_locations."""
from datetime import datetime, timezone

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app
from ecom_common.auth import staff
from ecom_common.datastores import shared_cassandra, utc_iso

app = create_app("driver")

KEYSPACE = "ecom_driver"
who = staff("int-api/driver.write")


class Location(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


@app.get("/api/driver")
def root() -> dict:
    return {"service": "driver", "status": "ok"}


@app.post("/api/driver/{driver_id}/location", status_code=201)
def record(driver_id: str, loc: Location, _: dict = Depends(who)) -> dict:
    shared_cassandra(KEYSPACE).execute(
        "insert into driver_locations (driver_id, recorded_at, lat, lon) values (%s, %s, %s, %s)",
        (driver_id, datetime.now(timezone.utc), loc.lat, loc.lon),
    )
    return {"driver_id": driver_id, "lat": loc.lat, "lon": loc.lon}


@app.get("/api/driver/{driver_id}/location")
def latest(driver_id: str, _: dict = Depends(who)) -> dict:
    row = shared_cassandra(KEYSPACE).execute(
        "select recorded_at, lat, lon from driver_locations where driver_id = %s limit 1", (driver_id,)
    ).one()
    if not row:
        raise HTTPException(status_code=404, detail="no location yet")
    return {"driver_id": driver_id, "recorded_at": utc_iso(row[0]), "lat": row[1], "lon": row[2]}


@app.get("/api/driver/{driver_id}/track")
def track(driver_id: str, limit: int = 20, _: dict = Depends(who)) -> list[dict]:
    limit = max(1, min(limit, 200))
    rows = shared_cassandra(KEYSPACE).execute(
        "select recorded_at, lat, lon from driver_locations where driver_id = %s limit %s", (driver_id, limit)
    )
    return [{"recorded_at": utc_iso(r[0]), "lat": r[1], "lon": r[2]} for r in rows]

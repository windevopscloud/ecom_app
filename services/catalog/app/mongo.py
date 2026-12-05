"""MongoDB access for the catalog (one client for the life of the process; credentials and CA from Secrets Manager)."""
import os

from ecom_common.datastores import shared_mongo

# Sample products, stored on first use. The ids are the same in the inventory service (it starts with 100 of each in stock).
SAMPLE_PRODUCTS = [
    {"_id": "sku-1001", "name": "Trail running shoes", "category": "shoes", "price_cents": 8900, "description": "Light shoes with a grippy sole"},
    {"_id": "sku-1002", "name": "Canvas sneakers", "category": "shoes", "price_cents": 5400, "description": "Everyday sneakers"},
    {"_id": "sku-1003", "name": "Insulated bottle 750 ml", "category": "outdoor", "price_cents": 2600, "description": "Keeps drinks cold for a day"},
    {"_id": "sku-1004", "name": "Daypack 20 L", "category": "outdoor", "price_cents": 6200, "description": "Water resistant daypack"},
    {"_id": "sku-1005", "name": "Wool socks (2 pack)", "category": "clothing", "price_cents": 1800, "description": "Merino blend"},
    {"_id": "sku-1006", "name": "Rain jacket", "category": "clothing", "price_cents": 11900, "description": "Packable shell jacket"},
    {"_id": "sku-1007", "name": "Trekking poles (pair)", "category": "outdoor", "price_cents": 7400, "description": "Foldable aluminium poles with cork grips"},
    {"_id": "sku-1008", "name": "Headlamp 400 lumen", "category": "outdoor", "price_cents": 3500, "description": "Rechargeable, three light modes"},
    {"_id": "sku-1009", "name": "Running shorts", "category": "clothing", "price_cents": 3200, "description": "Quick-dry with a zip pocket"},
    {"_id": "sku-1010", "name": "Fleece hoodie", "category": "clothing", "price_cents": 6900, "description": "Warm mid-layer for cool evenings"},
    {"_id": "sku-1011", "name": "Leather hiking boots", "category": "shoes", "price_cents": 14900, "description": "Waterproof boots with ankle support"},
    {"_id": "sku-1012", "name": "Slip-on sandals", "category": "shoes", "price_cents": 2900, "description": "Light sandals for the beach or the trail camp"},
]

_seeded = False


def get_db():
    return shared_mongo()[os.getenv("MONGO_DB", "ecom_catalog")]


def products():
    global _seeded
    col = get_db()["products"]
    if not _seeded:
        for p in SAMPLE_PRODUCTS:
            col.update_one({"_id": p["_id"]}, {"$setOnInsert": p}, upsert=True)
        _seeded = True
    return col


def to_api(doc: dict) -> dict:
    return {
        "id": doc["_id"],
        "name": doc["name"],
        "category": doc.get("category"),
        "price_cents": doc["price_cents"],
        "currency": doc.get("currency", "usd"),
        "description": doc.get("description", ""),
    }

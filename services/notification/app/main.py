"""Email and SMS notifications (staff)."""
from ecom_common import create_app

app = create_app("notification")


@app.get("/api/notification")
def root() -> dict:
    # placeholder until the notification logic is built
    return {"service": "notification", "status": "ok"}

from datetime import datetime, timezone
from typing import Literal, Optional
from pydantic import BaseModel, Field, field_validator

STORE_REGION_MAP = {
    "BLR-IND-04": "APAC-South",
    "BOM-IND-02": "APAC-South",
    "SGP-SG-03": "APAC-SE",
    "NYC-US-01": "NA-East",
    "SFO-US-07": "NA-West",
    "TOR-CA-05": "NA-North",
    "LON-UK-02": "EU-West",
    "FRA-DE-06": "EU-Central",
}


class RetailEvent(BaseModel):
    event_id: str = Field(min_length=1, max_length=128)
    event_type: Literal["ORDER_CREATED", "INVENTORY_RESTOCK", "CART_ABANDONED"] = "ORDER_CREATED"
    event_timestamp: datetime
    channel: Literal["POS_STORE", "WEB", "MOBILE_APP"]
    store_id: str = Field(min_length=2, max_length=64)
    region: Optional[str] = None
    sku_id: str = Field(min_length=2, max_length=64)
    sku_name: Optional[str] = None
    category: Literal["Electronics", "Apparel", "Home"]
    quantity: int = Field(gt=0, le=10000)
    unit_price: float = Field(gt=0, le=1000000)
    currency: str = Field(default="USD", min_length=3, max_length=8)
    payment_status: Literal["SUCCESS", "FAILED", "PENDING"]
    customer_session_id: Optional[str] = None

    @field_validator("event_timestamp", mode="before")
    @classmethod
    def ensure_utc_datetime(cls, v: object) -> datetime:
        if isinstance(v, datetime):
            return v.astimezone(timezone.utc) if v.tzinfo else v.replace(tzinfo=timezone.utc)
        if isinstance(v, str):
            normalized = v.replace("Z", "+00:00")
            dt = datetime.fromisoformat(normalized)
            return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        raise ValueError("Invalid event_timestamp format")

    def resolved_region(self) -> str:
        if self.region:
            return self.region
        return STORE_REGION_MAP.get(self.store_id, "GLOBAL")

    def resolved_sku_name(self) -> str:
        return self.sku_name or self.sku_id


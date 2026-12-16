from dataclasses import dataclass
from typing import List


@dataclass(frozen=True)
class SkuSpec:
    sku_id: str
    sku_name: str
    category: str
    unit_price: float
    weight: float


@dataclass(frozen=True)
class StoreSpec:
    store_id: str
    region: str
    currency: str


SKUS: List[SkuSpec] = [
    SkuSpec("SKU-90412", "PulseBuds Pro ANC Wireless Earbuds", "Electronics", 149.99, 10.0),
    SkuSpec("SKU-90415", "AeroWatch Series 5 AMOLED", "Electronics", 299.00, 8.0),
    SkuSpec("SKU-90421", "UltraCharge 65W GaN Adapter", "Electronics", 44.50, 9.0),
    SkuSpec("SKU-90433", "KeyCraft Mechanical 75% Keyboard", "Electronics", 129.00, 5.0),
    SkuSpec("SKU-90444", "VisionDock USB-C 4K Hub", "Electronics", 79.99, 6.0),
    SkuSpec("SKU-90450", "SoundBar Mini Atmos", "Electronics", 199.00, 4.0),
    SkuSpec("SKU-90462", "Lumina Smart LED Desk Lamp", "Electronics", 59.00, 5.0),
    SkuSpec("SKU-90478", "PixelCam 4K Webcam", "Electronics", 115.00, 4.5),
    SkuSpec("SKU-20101", "MerinoFlex Crewneck Sweater", "Apparel", 89.00, 7.5),
    SkuSpec("SKU-20114", "CloudStride Running Sneakers", "Apparel", 134.99, 9.0),
    SkuSpec("SKU-20127", "UrbanShell Waterproof Parka", "Apparel", 179.00, 4.0),
    SkuSpec("SKU-20139", "TerraWeave Slim Chino Pants", "Apparel", 68.50, 6.5),
    SkuSpec("SKU-20152", "AeroDry Performance Polo", "Apparel", 42.00, 7.0),
    SkuSpec("SKU-20168", "NordicKnit Beanie & Scarf Set", "Apparel", 36.00, 5.5),
    SkuSpec("SKU-20180", "Solstice Polarized Sunglasses", "Apparel", 95.00, 4.5),
    SkuSpec("SKU-30501", "BaristaCraft Espresso Grinder", "Home", 165.00, 5.0),
    SkuSpec("SKU-30512", "PureAir HEPA-13 Purifier", "Home", 219.00, 4.5),
    SkuSpec("SKU-30525", "BambooLoom 400TC Sheet Set", "Home", 112.00, 6.0),
    SkuSpec("SKU-30538", "CastIron Chef Dutch Oven 5QT", "Home", 138.00, 4.0),
    SkuSpec("SKU-30549", "ThermoPour Smart Kettle", "Home", 84.00, 6.5),
    SkuSpec("SKU-30561", "ErgoLift Bamboo Monitor Stand", "Home", 54.00, 5.5),
    SkuSpec("SKU-30574", "VelvetTouch Throw Blanket", "Home", 46.00, 6.0),
]

STORES: List[StoreSpec] = [
    StoreSpec("BLR-IND-04", "APAC-South", "USD"),
    StoreSpec("BOM-IND-02", "APAC-South", "USD"),
    StoreSpec("SGP-SG-03", "APAC-SE", "USD"),
    StoreSpec("NYC-US-01", "NA-East", "USD"),
    StoreSpec("SFO-US-07", "NA-West", "USD"),
    StoreSpec("TOR-CA-05", "NA-North", "USD"),
    StoreSpec("LON-UK-02", "EU-West", "USD"),
    StoreSpec("FRA-DE-06", "EU-Central", "USD"),
]

CHANNELS = ("POS_STORE", "WEB", "MOBILE_APP")
CHANNEL_WEIGHTS = (0.32, 0.43, 0.25)


"""Reference/master data used for standardisation (single source of truth)."""

# city -> (state, region)
CITIES: dict[str, tuple[str, str]] = {
    "Hyderabad": ("Telangana", "South"),
    "Bengaluru": ("Karnataka", "South"),
    "Chennai": ("Tamil Nadu", "South"),
    "Mumbai": ("Maharashtra", "West"),
    "Pune": ("Maharashtra", "West"),
    "Delhi": ("Delhi", "North"),
    "Kolkata": ("West Bengal", "East"),
    "Visakhapatnam": ("Andhra Pradesh", "South"),
    "Vijayawada": ("Andhra Pradesh", "South"),
    "Kochi": ("Kerala", "South"),
}
# Common alternative spellings -> canonical city
CITY_ALIASES = {"bangalore": "Bengaluru", "bombay": "Mumbai", "new delhi": "Delhi",
                "madras": "Chennai", "calcutta": "Kolkata", "vizag": "Visakhapatnam"}

STATES = sorted({s for s, _ in CITIES.values()})

CATEGORIES = ["Electronics", "Home", "Fashion", "Books", "Beauty", "Sports", "Grocery", "Toys"]
CARRIERS = ["BlueDart", "Delhivery", "DTDC", "India Post", "Ecom Express"]

ORDER_STATUSES = ["PLACED", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]
PAYMENT_METHODS = ["CARD", "UPI", "NETBANKING", "WALLET", "COD"]
PAYMENT_STATUSES = ["CAPTURED", "FAILED", "PENDING", "REFUNDED"]
SHIPMENT_STATUSES = ["LABEL_CREATED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "DELAYED"]
RETURN_REASONS = ["DAMAGED", "WRONG_ITEM", "SIZE_ISSUE", "NOT_AS_EXPECTED", "OTHER"]
RETURN_STATUSES = ["REQUESTED", "APPROVED", "REJECTED", "REFUNDED"]
CUSTOMER_SEGMENTS = ["NEW", "REGULAR", "PREMIUM"]

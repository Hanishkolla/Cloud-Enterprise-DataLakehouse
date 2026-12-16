"""Declarative Silver contracts: how each entity is cleaned, validated, rejected.

Every entity is described by data (not ad-hoc code):

* ``columns``       SQL expressions that clean and type raw string fields
* ``reject_rules``  condition => record goes to quarantine (never to Silver)
* ``warn_rules``    condition => record accepted, flagged in ``_dq_warnings``

Raw source fields are exposed to expressions as ``r_<field>`` (trimmed,
empty string -> NULL). Typed output columns can be referenced by later
expressions and by rule conditions. All parsing is *total*: bad values become
NULL (never exceptions) and are then judged by explicit rules.

Conventions documented for reviewers:
* Timestamps are normalised to UTC (``TIMESTAMPTZ``). Offset-less values are
  assumed UTC. Slash/dash dates are read day-first (Indian convention).
* Currency symbols/thousand separators in amounts (``Rs. 1,234.50``) are
  repaired; any other non-numeric amount becomes NULL and is rejected.
"""
from __future__ import annotations

from dataclasses import dataclass

from . import reference_data as ref

EMAIL_RE = r"'^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$'"
DAY_FIRST_FORMATS = "['%d/%m/%Y %H:%M', '%d/%m/%Y', '%d-%m-%Y', '%Y/%m/%d']"


# ------------------------------------------------------------------ SQL macros
def r(field: str) -> str:
    return f"r_{field}"


def ts(field: str) -> str:
    raw = r(field)
    return (f"COALESCE(TRY_CAST({raw} AS TIMESTAMPTZ), "
            f"try_strptime({raw}, {DAY_FIRST_FORMATS}) AT TIME ZONE 'UTC')")


def date(field: str) -> str:
    return f"CAST({ts(field)} AS DATE)"


def _num_text(field: str) -> str:
    raw = r(field)
    return (f"regexp_replace(regexp_replace({raw}, '(?i)rs\\.?|inr|₹', '', 'g'), "
            f"'[^0-9.\\-]', '', 'g')")


def money(field: str, precision: str = "DECIMAL(18,2)") -> str:
    return f"TRY_CAST({_num_text(field)} AS {precision})"


def integer(field: str) -> str:
    # TRY_CAST('2.5' AS BIGINT) silently rounds in DuckDB, so fractions are rejected explicitly.
    num = f"TRY_CAST({_num_text(field)} AS DOUBLE)"
    return f"CASE WHEN {num} = floor({num}) THEN CAST({num} AS BIGINT) END"


def boolean(field: str) -> str:
    raw = f"lower({r(field)})"
    return (f"CASE WHEN {raw} IN ('true','t','1','yes','y') THEN TRUE "
            f"WHEN {raw} IN ('false','f','0','no','n') THEN FALSE END")


def enum(field: str) -> str:
    return f"upper(regexp_replace({r(field)}, '[\\s\\-]+', '_', 'g'))"


def canonical(field: str, values: list[str], extra_aliases: dict[str, str] | None = None) -> str:
    """Case/space-insensitive match to a canonical spelling, else the trimmed original."""
    raw = f"lower(regexp_replace({r(field)}, '\\s+', ' ', 'g'))"
    mapping = {v.lower(): v for v in values}
    mapping.update({k.lower(): v for k, v in (extra_aliases or {}).items()})
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in mapping.items())
    return f"COALESCE(CASE {raw} {whens} END, {r(field)})"


def phone(field: str) -> str:
    digits = f"regexp_replace({r(field)}, '[^0-9]', '', 'g')"
    return (f"CASE WHEN length({digits}) = 12 AND {digits} LIKE '91%' AND substr({digits}, 3, 1) IN ('6','7','8','9') "
            f"THEN '+' || {digits} "
            f"WHEN length({digits}) = 11 AND {digits} LIKE '0%' AND substr({digits}, 2, 1) IN ('6','7','8','9') "
            f"THEN '+91' || substr({digits}, 2) "
            f"WHEN length({digits}) = 10 AND substr({digits}, 1, 1) IN ('6','7','8','9') THEN '+91' || {digits} END")


def email(field: str) -> str:
    return f"CASE WHEN regexp_full_match(lower({r(field)}), {EMAIL_RE}) THEN lower({r(field)}) END"


def in_list(expr: str, values: list[str]) -> str:
    return f"{expr} IN ({', '.join(repr(v) for v in values)})"


# --------------------------------------------------------------------- model
@dataclass(frozen=True)
class Col:
    name: str
    expr: str


@dataclass(frozen=True)
class Rule:
    code: str
    condition: str


@dataclass(frozen=True)
class EntitySpec:
    name: str
    key: str
    raw_fields: tuple[str, ...]
    columns: tuple[Col, ...]
    reject_rules: tuple[Rule, ...]
    warn_rules: tuple[Rule, ...] = ()


def missing(field: str, label: str | None = None) -> Rule:
    return Rule(f"MISSING_{label or field.upper()}", f"{r(field)} IS NULL")


def invalid(field: str, typed: str | None = None, label: str | None = None) -> Rule:
    return Rule(f"INVALID_{label or field.upper()}", f"{r(field)} IS NOT NULL AND {typed or field} IS NULL")


def required(field: str, typed: str | None = None, label: str | None = None) -> tuple[Rule, Rule]:
    return missing(field, label), invalid(field, typed, label)


FUTURE = "now() + INTERVAL 1 DAY"
CITY_NAMES = list(ref.CITIES)
CITY_STATE_CASE = " ".join(f"WHEN '{c}' THEN '{s}'" for c, (s, _) in ref.CITIES.items())
CITY_REGION_CASE = " ".join(f"WHEN '{c}' THEN '{rg}'" for c, (_, rg) in ref.CITIES.items())


def city_state_cols(city_field: str, state_field: str, city_out: str, state_out: str) -> tuple[Col, Col]:
    """City is canonicalised; state is *derived* from a known city (fixing inconsistent values)."""
    state_canon = canonical(state_field, ref.STATES)
    return (
        Col(city_out, canonical(city_field, CITY_NAMES, ref.CITY_ALIASES)),
        Col(state_out, f"COALESCE(CASE {city_out} {CITY_STATE_CASE} END, {state_canon})"),
    )


# ------------------------------------------------------------------- entities
CUSTOMERS = EntitySpec(
    name="customers", key="customer_id",
    raw_fields=("customer_id", "full_name", "email", "phone", "city", "state",
                "signup_date", "customer_segment", "is_active"),
    columns=(
        Col("customer_id", r("customer_id")),
        Col("full_name", r("full_name")),
        Col("email", email("email")),
        Col("phone", phone("phone")),
        *city_state_cols("city", "state", "city", "state"),
        Col("region", f"CASE city {CITY_REGION_CASE} END"),
        Col("signup_date", date("signup_date")),
        Col("customer_segment", enum("customer_segment")),
        Col("is_active", boolean("is_active")),
    ),
    reject_rules=(missing("customer_id"), invalid("signup_date")),
    warn_rules=(
        Rule("MISSING_EMAIL", f"{r('email')} IS NULL"),
        Rule("INVALID_EMAIL", f"{r('email')} IS NOT NULL AND email IS NULL"),
        Rule("INVALID_PHONE", f"{r('phone')} IS NOT NULL AND phone IS NULL"),
        Rule("UNKNOWN_CITY", f"city IS NOT NULL AND NOT {in_list('city', CITY_NAMES)}"),
        Rule("STATE_CORRECTED", f"region IS NOT NULL AND {r('state')} IS NOT NULL AND lower({r('state')}) <> lower(state)"),
        Rule("UNKNOWN_SEGMENT", f"customer_segment IS NOT NULL AND NOT {in_list('customer_segment', ref.CUSTOMER_SEGMENTS)}"),
        Rule("FUTURE_SIGNUP_DATE", f"signup_date > CAST(now() AS DATE)"),
        Rule("MISSING_SIGNUP_DATE", f"{r('signup_date')} IS NULL"),
    ),
)

PRODUCTS = EntitySpec(
    name="products", key="product_id",
    raw_fields=("product_id", "product_name", "category", "unit_cost", "unit_price", "sku", "is_active"),
    columns=(
        Col("product_id", r("product_id")),
        Col("product_name", r("product_name")),
        Col("category", canonical("category", ref.CATEGORIES)),
        Col("unit_cost", money("unit_cost")),
        Col("unit_price", money("unit_price")),
        Col("sku", f"upper({r('sku')})"),
        Col("is_active", boolean("is_active")),
    ),
    reject_rules=(
        missing("product_id"), *required("unit_cost"), *required("unit_price"),
        Rule("NEGATIVE_UNIT_COST", "unit_cost < 0"),
        Rule("NON_POSITIVE_UNIT_PRICE", "unit_price <= 0"),
    ),
    warn_rules=(
        Rule("PRICE_BELOW_COST", "unit_price < unit_cost"),
        Rule("UNKNOWN_CATEGORY", f"category IS NOT NULL AND NOT {in_list('category', ref.CATEGORIES)}"),
        Rule("MISSING_SKU", f"{r('sku')} IS NULL"),
        Rule("MISSING_IS_ACTIVE", "is_active IS NULL"),
    ),
)

ORDERS = EntitySpec(
    name="orders", key="order_id",
    raw_fields=("order_id", "customer_id", "product_id", "order_timestamp", "quantity", "unit_price",
                "discount_pct", "order_amount", "currency", "order_status", "shipping_city", "shipping_state"),
    columns=(
        Col("order_id", r("order_id")),
        Col("customer_id", r("customer_id")),
        Col("product_id", r("product_id")),
        Col("order_timestamp", ts("order_timestamp")),
        Col("quantity", integer("quantity")),
        Col("unit_price", money("unit_price")),
        Col("discount_pct", money("discount_pct", "DECIMAL(6,4)")),
        Col("order_amount", money("order_amount")),
        Col("currency", f"upper({r('currency')})"),
        Col("order_status", enum("order_status")),
        *city_state_cols("shipping_city", "shipping_state", "shipping_city", "shipping_state"),
    ),
    reject_rules=(
        missing("order_id"), missing("customer_id"), missing("product_id"),
        *required("order_timestamp"), Rule("FUTURE_ORDER_TIMESTAMP", f"order_timestamp > {FUTURE}"),
        *required("quantity"), Rule("NON_POSITIVE_QUANTITY", "quantity <= 0"),
        *required("unit_price"), Rule("NEGATIVE_UNIT_PRICE", "unit_price < 0"),
        Rule("DISCOUNT_OUT_OF_RANGE", "discount_pct < 0 OR discount_pct > 1"),
        *required("order_amount"), Rule("NEGATIVE_ORDER_AMOUNT", "order_amount < 0"),
        missing("order_status"),
        Rule("INVALID_ORDER_STATUS", f"order_status IS NOT NULL AND NOT {in_list('order_status', ref.ORDER_STATUSES)}"),
    ),
    warn_rules=(
        Rule("AMOUNT_MISMATCH",
             "abs(order_amount - quantity * unit_price * (1 - COALESCE(discount_pct, 0))) > 1.00"),
        Rule("ZERO_ORDER_AMOUNT", "order_amount = 0"),
        Rule("MISSING_CURRENCY", f"{r('currency')} IS NULL"),
        Rule("NON_INR_CURRENCY", "currency IS NOT NULL AND currency <> 'INR'"),
        Rule("UNKNOWN_SHIPPING_CITY", f"shipping_city IS NOT NULL AND NOT {in_list('shipping_city', CITY_NAMES)}"),
    ),
)

PAYMENTS = EntitySpec(
    name="payments", key="payment_id",
    raw_fields=("payment_id", "order_id", "payment_timestamp", "payment_method", "payment_amount",
                "currency", "payment_status", "transaction_reference"),
    columns=(
        Col("payment_id", r("payment_id")),
        Col("order_id", r("order_id")),
        Col("payment_timestamp", ts("payment_timestamp")),
        Col("payment_method", enum("payment_method")),
        Col("payment_amount", money("payment_amount")),
        Col("currency", f"upper({r('currency')})"),
        Col("payment_status", enum("payment_status")),
        Col("transaction_reference", r("transaction_reference")),
    ),
    reject_rules=(
        missing("payment_id"), missing("order_id"),
        *required("payment_timestamp"), Rule("FUTURE_PAYMENT_TIMESTAMP", f"payment_timestamp > {FUTURE}"),
        *required("payment_amount"), Rule("NON_POSITIVE_PAYMENT_AMOUNT", "payment_amount <= 0"),
        missing("payment_method"),
        Rule("INVALID_PAYMENT_METHOD", f"payment_method IS NOT NULL AND NOT {in_list('payment_method', ref.PAYMENT_METHODS)}"),
        missing("payment_status"),
        Rule("INVALID_PAYMENT_STATUS", f"payment_status IS NOT NULL AND NOT {in_list('payment_status', ref.PAYMENT_STATUSES)}"),
    ),
    warn_rules=(
        Rule("MISSING_TRANSACTION_REFERENCE", f"{r('transaction_reference')} IS NULL"),
        Rule("NON_INR_CURRENCY", "currency IS NOT NULL AND currency <> 'INR'"),
    ),
)

INVENTORY = EntitySpec(
    name="inventory", key="inventory_id",
    raw_fields=("inventory_id", "product_id", "warehouse_code", "on_hand_quantity", "reserved_quantity",
                "reorder_level", "snapshot_date"),
    columns=(
        Col("inventory_id", r("inventory_id")),
        Col("product_id", r("product_id")),
        Col("warehouse_code", f"upper({r('warehouse_code')})"),
        Col("on_hand_quantity", integer("on_hand_quantity")),
        Col("reserved_quantity", integer("reserved_quantity")),
        Col("reorder_level", integer("reorder_level")),
        Col("snapshot_date", date("snapshot_date")),
    ),
    reject_rules=(
        missing("inventory_id"), missing("product_id"),
        *required("on_hand_quantity"), Rule("NEGATIVE_ON_HAND_QUANTITY", "on_hand_quantity < 0"),
        invalid("reserved_quantity"), Rule("NEGATIVE_RESERVED_QUANTITY", "reserved_quantity < 0"),
        *required("snapshot_date"),
    ),
    warn_rules=(
        Rule("RESERVED_EXCEEDS_ON_HAND", "reserved_quantity > on_hand_quantity"),
        Rule("MISSING_REORDER_LEVEL", "reorder_level IS NULL"),
    ),
)

SHIPMENTS = EntitySpec(
    name="shipments", key="shipment_id",
    raw_fields=("shipment_id", "order_id", "carrier", "shipped_at", "promised_delivery_date",
                "actual_delivery_date", "shipment_status"),
    columns=(
        Col("shipment_id", r("shipment_id")),
        Col("order_id", r("order_id")),
        Col("carrier", canonical("carrier", ref.CARRIERS)),
        Col("shipped_at", ts("shipped_at")),
        Col("promised_delivery_date", date("promised_delivery_date")),
        Col("actual_delivery_date", date("actual_delivery_date")),
        Col("shipment_status", enum("shipment_status")),
    ),
    reject_rules=(
        missing("shipment_id"), missing("order_id"), *required("shipped_at"),
        invalid("promised_delivery_date"), invalid("actual_delivery_date"),
        missing("shipment_status"),
        Rule("INVALID_SHIPMENT_STATUS", f"shipment_status IS NOT NULL AND NOT {in_list('shipment_status', ref.SHIPMENT_STATUSES)}"),
    ),
    warn_rules=(
        Rule("UNKNOWN_CARRIER", f"carrier IS NOT NULL AND NOT {in_list('carrier', ref.CARRIERS)}"),
        Rule("MISSING_PROMISED_DATE", f"{r('promised_delivery_date')} IS NULL"),
        Rule("PROMISED_BEFORE_SHIPMENT", "promised_delivery_date < CAST(shipped_at AS DATE)"),
        Rule("DELIVERY_BEFORE_SHIPMENT", "actual_delivery_date < CAST(shipped_at AS DATE)"),
        Rule("DELIVERED_WITHOUT_DATE", "shipment_status = 'DELIVERED' AND actual_delivery_date IS NULL"),
        Rule("DELIVERY_DATE_ON_UNDELIVERED", "shipment_status <> 'DELIVERED' AND actual_delivery_date IS NOT NULL"),
    ),
)

RETURNS = EntitySpec(
    name="returns", key="return_id",
    raw_fields=("return_id", "order_id", "return_timestamp", "return_reason", "refund_amount", "return_status"),
    columns=(
        Col("return_id", r("return_id")),
        Col("order_id", r("order_id")),
        Col("return_timestamp", ts("return_timestamp")),
        Col("return_reason", enum("return_reason")),
        Col("refund_amount", money("refund_amount")),
        Col("return_status", enum("return_status")),
    ),
    reject_rules=(
        missing("return_id"), missing("order_id"),
        *required("return_timestamp"), Rule("FUTURE_RETURN_TIMESTAMP", f"return_timestamp > {FUTURE}"),
        *required("refund_amount"), Rule("NEGATIVE_REFUND_AMOUNT", "refund_amount < 0"),
        missing("return_status"),
        Rule("INVALID_RETURN_STATUS", f"return_status IS NOT NULL AND NOT {in_list('return_status', ref.RETURN_STATUSES)}"),
    ),
    warn_rules=(
        Rule("UNKNOWN_RETURN_REASON", f"return_reason IS NOT NULL AND NOT {in_list('return_reason', ref.RETURN_REASONS)}"),
        Rule("MISSING_RETURN_REASON", f"{r('return_reason')} IS NULL"),
    ),
)

REVIEWS = EntitySpec(
    name="reviews", key="review_id",
    raw_fields=("review_id", "order_id", "customer_id", "product_id", "rating", "review_text", "review_timestamp"),
    columns=(
        Col("review_id", r("review_id")),
        Col("order_id", r("order_id")),
        Col("customer_id", r("customer_id")),
        Col("product_id", r("product_id")),
        Col("rating", integer("rating")),
        Col("review_text", r("review_text")),
        Col("review_timestamp", ts("review_timestamp")),
    ),
    reject_rules=(
        missing("review_id"), missing("order_id"), *required("rating"),
        Rule("RATING_OUT_OF_RANGE", "rating NOT BETWEEN 1 AND 5"),
        invalid("review_timestamp"),
    ),
    warn_rules=(Rule("EMPTY_REVIEW_TEXT", f"{r('review_text')} IS NULL"),),
)

SPECS: dict[str, EntitySpec] = {s.name: s for s in
                                (CUSTOMERS, PRODUCTS, ORDERS, PAYMENTS, INVENTORY, SHIPMENTS, RETURNS, REVIEWS)}
# Dependency order: dimensions' sources first.
ENTITY_ORDER = ["customers", "products", "orders", "payments", "inventory", "shipments", "returns", "reviews"]

"""
State / region names for the city-wise tables.

Orders carry the state the customer typed into the shipping address (shopify_orders.shipping_province); sessions carry
ShopifyQL's `session_region` (IP geolocation). Both are normalised the SAME way - in Python for sessions and in SQL for
orders - because the two are joined on (date, [hour,] city, state): a spelling difference would split one place into
two rows (orders in one, sessions in the other).

STATE_ALIASES maps a normalised spelling to the one to store, e.g. {"national capital territory of delhi": "delhi"}.
Add entries only for mismatches actually seen in the data (README: "State in the city-wise tables").

Kept free of pipeline imports: shopify_orders and shopifyql_sessions both use it and import each other.
"""

from typing import Optional

UNKNOWN = "Unknown"  # same convention as the city column
STATE_ALIASES = {}


def normalize_state_name(raw_state: Optional[str]) -> str:
    state = " ".join(str(raw_state or "").split()).lower()
    if not state:
        return UNKNOWN
    return STATE_ALIASES.get(state, state)


def _sql_literal(value: str) -> str:
    # `%` is doubled because these expressions are embedded in statements executed with parameters
    return "'" + value.replace("\\", "\\\\").replace("'", "''").replace("%", "%%") + "'"


def normalized_state_sql_expr(column_name: str) -> str:
    """SQL equivalent of normalize_state_name (trim, collapse double spaces, lowercase, aliases, 'Unknown')."""
    cleaned = f"LOWER(TRIM(REGEXP_REPLACE({column_name}, '[[:space:]]+', ' ')))"
    whens = "".join(
        f"WHEN {cleaned} = {_sql_literal(source)} THEN {_sql_literal(target)} "
        for source, target in sorted(STATE_ALIASES.items())
    )
    return (
        "CASE "
        f"WHEN {column_name} IS NULL OR {cleaned} = '' THEN {_sql_literal(UNKNOWN)} "
        f"{whens}"
        f"ELSE {cleaned} "
        "END"
    )

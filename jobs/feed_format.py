"""The feed's documented line format. The one definition used by the streaming job, tools/oracle.py and,
through the oracle's outcomes, jobs/reconcile.py. Standard library only."""

FIELDS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]

# Accepted spellings, compared in lower case.
EVENT_TYPES = {
    "view": ["view", "product_view", "page_view"],
    "add_to_cart": ["add_to_cart", "cart_add", "addtocart"],
    "checkout": ["checkout"],
    "purchase": ["purchase"],
}
CATEGORIES = ["Phones and Accessories", "Appliances", "Fashion", "Groceries"]

# The most fields in a data line that are used: the 12 documented ones and one extra, kept as extra_value.
EXTRA_FIELDS = 1
MAX_FIELDS = len(FIELDS) + EXTRA_FIELDS


def header_tests(value_of):
    """A line is a header when all of these hold: the first 12 fields are the field names, in order.
    Further names may follow. value_of(name) gives the line's value in that field: text, or a Spark column."""
    return [value_of(name) == name for name in FIELDS]


def width_outcomes(n, header_width):
    """Whether a line with n fields is set aside, given the field count of its file's header.
    header_width is the number of names on the first line when it is a header, else 12 (the documented width).
    Returns (truncated_row, unexpected_columns); both False means the line is used. A line is used only when
    n equals header_width and is at most 13.
        truncated_row       fewer than 12 fields, or fewer than its header has
        unexpected_columns  more fields than its header has, or more than 13
    Written with & and | only, so n and header_width may be numbers or Spark columns."""
    unexpected = (n >= len(FIELDS)) & ((n > header_width) | (n > MAX_FIELDS))
    truncated = (n < len(FIELDS)) | (
        (n >= len(FIELDS)) & (n < header_width) & (n <= MAX_FIELDS)
    )
    return truncated, unexpected


def is_header(values):
    """The same test for one line already split into fields."""
    return len(values) >= len(FIELDS) and all(
        header_tests(dict(zip(FIELDS, values)).get)
    )

"""Check the optional logger row shape without importing the Rust mapper."""

from functools import lru_cache
import json

from accounting import natural, unique_fields


REGISTRY = "log-body-v1"
DECLARED_COLUMNS = [
    "timestamp", "observed_timestamp", "trace_id", "span_id", "flags", "severity_number",
    "severity_text", "message", "body_json", "resource_id", "scope_id", "resource_attributes_json",
    "scope_attributes_json", "attributes_json", "event_name", "dropped_attributes_count",
]
LEVELS = ("TRACE", "DEBUG", "INFO", "WARN", "ERROR")
UINTS = {"value", "status", "bytes"}
FIELDS = ("prefix", "key", "value", "tail")
SHAPES = {
    "access": (
        ("origin", "date", "method", "target", "version", "status", "bytes", "tail"),
        ("", " [", '] "', " ", " HTTP/", '" ', " ", "", ""),
    ),
    "json-uint": (FIELDS, ("", '"', '":', "", "")),
    "json-spaced-uint": (FIELDS, ("", '"', '": ', "", "")),
    "kv-uint": (FIELDS, ("", "", "=", "", "")),
    "words-uint": (("prefix", "value", "tail"), ("", " ", " ", "")),
}
TEMPLATES = {
    f"searchbench.{shape}.v1.{level.lower()}": (level, names, literals)
    for shape, (names, literals) in SHAPES.items()
    for level in LEVELS
}


@lru_cache(maxsize=len(TEMPLATES))
def check_declaration(identifier, serialized):
    # The body is the logger's typed declaration. No source text is cached.
    _, names, literals = TEMPLATES[identifier]
    expected = [{"String": literals[0]}]
    for key, literal in zip(names, literals[1:], strict=True):
        # Kind, unit, missing value, Display format, width and trailing literal.
        expected.extend((
            {"String": key}, {"Integer": 2 if key in UINTS else 4}, "Empty", "Empty",
            {"Integer": 0}, {"Integer": 0}, {"String": literal},
        ))
    # Canonical JSON distinguishes false, 0 and 0.0, unlike Python equality.
    actual = json.loads(serialized, object_pairs_hook=unique_fields)
    if json.dumps(actual) != json.dumps({"Array": expected}):
        raise ValueError("logger body differs from the registered declaration")


def attribute(entry):
    if (type(entry) is not dict or entry.keys() != {"key", "key_strindex", "value"}
            or type(entry["key"]) is not str or type(entry["key_strindex"]) is not int
            or entry["key_strindex"] != 0 or type(entry["value"]) is not dict):
        raise ValueError("invalid logger attribute")
    return entry["key"], entry["value"]


def text(cell):
    if cell.keys() != {"String"} or type(cell["String"]) is not str:
        raise ValueError("expected a literal string logger attribute")
    return cell["String"]


def render(key, entry):
    name, cell = attribute(entry)
    if key != name:
        raise ValueError("wrong logger argument name or position")
    if key not in UINTS:
        return text(cell)
    # model::cell stores declared U64 slots as the same bits in an i64.
    value = cell.get("Integer")
    if len(cell) != 1 or type(value) is not int or not -(1 << 63) <= value < 1 << 63:
        raise ValueError("invalid declared integer slot")
    if key == "status" and not 100 <= value <= 999:
        raise ValueError("invalid access status")
    return str(value % (1 << 64))


class Coverage:
    """Keep only fixed counters for each registered ID across all query windows."""

    def __init__(self):
        self.counts = dict.fromkeys(TEMPLATES, 0)
        self.raw = self.raw_bytes = self.declared_bytes = 0

    def decode(self, label, number, message, body, attrs, identifier, dropped):
        if (type(dropped) is not int or dropped or type(identifier) is not str
                or type(message) is not str or type(body) is not str or type(attrs) is not str
                or type(label) is not str or type(number) is not int or not 0 <= number <= 24):
            raise ValueError("invalid declared logger row")
        entries = json.loads(attrs, object_pairs_hook=unique_fields)
        if type(entries) is not list:
            raise ValueError("expected ordered logger attributes")
        if identifier:
            if identifier not in TEMPLATES or len(body) > 4096:
                raise ValueError("unknown or oversized logger declaration")
            severity, names, literals = TEMPLATES[identifier]
            # The declaration uses a filtering level. The exact original
            # number and spelling both remain in the verified row digest.
            level = "INFO" if number == 0 else LEVELS[min((number - 1) // 4, 4)]
            if level != severity or len(entries) < len(names):
                raise ValueError("wrong logger level or missing arguments")
            check_declaration(identifier, body)
            pieces = [literals[0]]
            for i, name in enumerate(names):
                pieces.extend((render(name, entries[i]), literals[i + 1]))
            if "".join(pieces) != message:
                raise ValueError("declared arguments do not reconstruct the exact message")
            offset = len(names)
        else:
            if json.loads(body, object_pairs_hook=unique_fields) != {"String": message}:
                raise ValueError("raw logger body differs from message")
            offset = 0
        # Position is authoritative. Preserve repeated source keys, including
        # names that match a parameter, even when their values are identical.
        original = []
        for i in range(offset, len(entries)):
            key, value = attribute(entries[i])
            original.append((key, text(value)))
        size = len(message.encode())
        if identifier:
            self.counts[identifier] += 1
            self.declared_bytes += size
        else:
            self.raw += 1
            self.raw_bytes += size
        return tuple(original)

    def merge(self, other):
        for name, count in other.counts.items():
            self.counts[name] += count
        self.raw += other.raw
        self.raw_bytes += other.raw_bytes
        self.declared_bytes += other.declared_bytes

    def result(self):
        return {
            "registry": REGISTRY, "registered_templates": len(TEMPLATES),
            "declared_rows": sum(self.counts.values()), "raw_rows": self.raw,
            "argument_values": sum(n * len(TEMPLATES[k][1]) for k, n in self.counts.items()),
            "declared_body_bytes": self.declared_bytes, "raw_body_bytes": self.raw_bytes,
            "rows_by_template": self.counts.copy(),
        }


def validate_counts(values, rows, *, writer=False):
    fields = set(Coverage().result())
    if writer:
        fields.update(("producer_pool_bytes", "registry_handle_bytes"))
    if type(values) is not dict or values.keys() != fields:
        raise ValueError("missing template counts")
    enabled = values["registry"] is not None
    known = TEMPLATES if enabled else {}
    counts = values["rows_by_template"]
    if (enabled and values["registry"] != REGISTRY
            or natural(values["registered_templates"]) != len(known)
            or type(counts) is not dict or counts.keys() != known.keys()):
        raise ValueError("unexpected template registry")
    declared = sum(natural(count) for count in counts.values())
    raw = natural(values["raw_rows"])
    if (natural(values["declared_rows"]) != declared or raw + declared != rows
            or natural(values["argument_values"]) != sum(n * len(known[k][1]) for k, n in counts.items())
            or bool(natural(values["declared_body_bytes"])) != bool(declared)
            or (natural(values["raw_body_bytes"]) and not raw)):
        raise ValueError("inconsistent logger coverage")
    return enabled


def checked_coverage(arm, receipt, cold, rows, requested):
    writer = receipt.get("template_input")
    reader = cold.get("template_input")
    if not requested and (
            reader is not None or "source_attribute_order_digest" in cold
            or "reader_attribute_order_digest" in cold or "event_name" in cold.get("arrow_columns", [])):
        raise ValueError("a raw control requires the ordinary reader")
    if arm not in ("declared", "native"):
        if writer is not None or requested:
            raise ValueError("unexpected template observation for this arm")
        return None
    if not requested and "template_input" not in receipt:
        # Historical controls predate template registration and have no coverage.
        return None
    enabled = validate_counts(writer, rows, writer=True)
    if requested != enabled:
        raise ValueError("logger registry differs from requested mode")
    if (not natural(writer["producer_pool_bytes"])
            or bool(natural(writer["registry_handle_bytes"])) != enabled):
        raise ValueError("missing or unexpected logger setup bytes")
    if enabled:
        if not validate_counts(reader, rows) or not writer["declared_rows"]:
            raise ValueError("no independently verified template rows")
        if any(reader[k] != writer[k] for k in Coverage().result()):
            raise ValueError("template coverage differs between writer and cold reader")
    return writer

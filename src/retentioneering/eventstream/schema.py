import warnings
from dataclasses import dataclass, field, fields
from difflib import get_close_matches
from string import ascii_lowercase, ascii_uppercase
from typing import List

from retentioneering.exceptions import SchemaConfigError, _short_repr

# DuckDB folds ASCII letters even in quoted identifiers. Unicode casefolding
# would also reject distinct, usable names such as "Ä" and "ä".
_SQL_IDENTIFIER_CASE = str.maketrans(ascii_uppercase, ascii_lowercase)


@dataclass
class EventstreamSchema:
    """Column roles in an eventstream's frame.

    Column collections must be lists of strings. ``path_cols`` must be non-empty;
    ``segment_cols`` may be empty. ``custom_cols=None`` infers extra columns,
    while an explicit list (including ``[]``) declares which ones to keep.
    Each role needs its own non-empty column name. Names are unique under
    DuckDB's ASCII case-insensitive identifier comparison.
    """

    path_cols: List[str] = field(default_factory=lambda: ["user_id"])
    event_col: str = "event"
    timestamp_col: str = "timestamp"
    event_type: str = "event_type"
    index: str = "index"
    subindex: str = "subindex"
    segment_cols: List[str] = field(default_factory=list)
    custom_cols: List[str] | None = None

    def __post_init__(self) -> None:
        seen: dict[str, tuple[str, str]] = {}
        for role in fields(EventstreamSchema):
            key = role.name
            value = getattr(self, key)
            is_list = key in ("path_cols", "segment_cols", "custom_cols")
            if is_list:
                _check_column_list(
                    key,
                    value,
                    allow_empty=key != "path_cols",
                    allow_none=key == "custom_cols",
                )
            names = (value or []) if is_list else [value]
            for i, name in enumerate(names):
                location = f"'{key}' item {i}" if is_list else f"'{key}'"
                _check_column_name(location, name)
                identifier = name.translate(_SQL_IDENTIFIER_CASE)
                if identifier in seen:
                    previous, owner = seen[identifier]
                    raise SchemaConfigError(
                        f"Column {_short_repr(name)} in {location} conflicts with "
                        f"{_short_repr(previous)} in {owner}. Each role needs a distinct "
                        "column name (ASCII case-insensitive)."
                    )
                seen[identifier] = (name, location)

    @property
    def path_col(self):
        return self.path_cols[0]

    @property
    def order_cols(self) -> List[str]:
        """Columns that lay the eventstream out: path, then event order
        `(index, subindex)` within it (ADR-0017). The key is unique; use it for
        every pandas sort of events."""
        return [self.path_col, self.index, self.subindex]

    @property
    def public_cols(self):
        return (
            self.path_cols
            + [self.event_col]
            + [self.timestamp_col]
            + self.segment_cols
            + (self.custom_cols or [])
        )

    @property
    def cols(self):
        return (
            self.path_cols
            + [self.event_col]
            + [self.timestamp_col]
            + self.segment_cols
            + (self.custom_cols or [])
            + [self.event_type, self.index, self.subindex]
        )

    @classmethod
    def from_dict(cls, schema_dict: dict | None) -> "EventstreamSchema":
        schema_dict = schema_dict or {}
        valid_keys = [f.name for f in fields(cls)]
        unknown_keys = [k for k in schema_dict if k not in valid_keys]
        if "event_cols" in schema_dict:
            schema_dict = cls._absorb_event_cols(schema_dict)
            unknown_keys = [k for k in unknown_keys if k != "event_cols"]
        if unknown_keys:
            key = unknown_keys[0]
            suggestions = get_close_matches(key, valid_keys, n=1)
            hint = f" Did you mean '{suggestions[0]}'?" if suggestions else ""
            raise SchemaConfigError(
                f"Unknown schema key '{key}'.{hint} Valid keys: {sorted(valid_keys)}"
            )
        return cls(**schema_dict)

    @staticmethod
    def _absorb_event_cols(schema_dict: dict) -> dict:
        """
        Accept the deprecated `event_cols` list, warning, and fold it into `event_col`.

        A longer list is an error rather than a silent narrowing to its first
        element, which would drop a column the caller declared.
        """
        value = schema_dict["event_cols"]
        if isinstance(value, str):
            value = [value]
        if not isinstance(value, (list, tuple)) or not value:
            raise SchemaConfigError(
                "Schema key 'event_cols' is deprecated in favour of 'event_col' "
                f"(a string); got {value!r}."
            )
        if len(value) > 1:
            raise SchemaConfigError(
                f"Schema key 'event_cols' got {list(value)!r}: an eventstream has "
                f"one event column. Declare it as event_col='{value[0]}' and the "
                f"rest as custom_cols={list(value[1:])!r}."
            )
        _check_column_name("'event_cols' item 0", value[0])
        if "event_col" in schema_dict:
            # Both spellings name one role. Validate before comparing, since
            # e.g. a pandas Index does not have a scalar truth value.
            _check_column_name("'event_col'", schema_dict["event_col"])
            if schema_dict["event_col"] != value[0]:
                raise SchemaConfigError(
                    f"Schema got both event_col={schema_dict['event_col']!r} and the "
                    f"deprecated event_cols={list(value)!r}, naming different columns. "
                    f"Keep event_col."
                )
        warnings.warn(
            f"Schema key 'event_cols' is deprecated — use event_col='{value[0]}'.",
            FutureWarning,
            stacklevel=4,
        )
        schema_dict = {k: v for k, v in schema_dict.items() if k != "event_cols"}
        schema_dict["event_col"] = value[0]
        return schema_dict

    @property
    def event_cols(self) -> List[str]:
        """Deprecated alias for `[event_col]`, kept for code that reads the list."""
        warnings.warn(
            "EventstreamSchema.event_cols is deprecated — use .event_col.",
            FutureWarning,
            stacklevel=2,
        )
        return [self.event_col]

    def copy(self) -> "EventstreamSchema":
        return EventstreamSchema(
            path_cols=self.path_cols.copy(),
            event_col=self.event_col,
            timestamp_col=self.timestamp_col,
            event_type=self.event_type,
            index=self.index,
            subindex=self.subindex,
            segment_cols=self.segment_cols.copy(),
            custom_cols=self.custom_cols.copy()
            if self.custom_cols is not None
            else None,
        )


def _check_column_list(
    key: str, value: object, *, allow_empty: bool, allow_none: bool
) -> None:
    """Reject a schema column collection that is not a list of column names.

    The contract is deliberately narrow: a ``list`` of ``str``, nothing else.
    A bare string is the common slip (`path_cols="user_id"`) and used to fail
    deep inside list concatenation with an unrelated ``TypeError`` (#231);
    tuples, sets, dicts and scalars are rejected the same way rather than
    silently converted, so that what the schema reports back (``copy()``,
    ``asdict``, the MCP layer) is always a plain list of the names the caller
    declared (``str`` subclasses such as ``numpy.str_`` pass as strings).
    """
    if value is None and allow_none:
        return
    expected = "a list of strings" if allow_empty else "a non-empty list of strings"
    if allow_none:
        expected += " or None"
    if not isinstance(value, list) or (not allow_empty and not value):
        hint = ""
        if isinstance(value, str) and value.strip() == value and value:
            # One bare column name (no commas, no padding): offer the list form.
            hint = f" Did you mean {key}=[{value!r}]?" if "," not in value else ""
        raise SchemaConfigError.invalid_parameter(key, expected, value, hint=hint)


def _check_column_name(location: str, name: object) -> None:
    if not isinstance(name, str):
        expected = "a string column name"
    elif not name or "\x00" in name:
        expected = "a non-empty column name without NUL characters"
    else:
        return
    raise SchemaConfigError(
        f"Schema key {location} must be {expected}; got {type(name).__name__} {_short_repr(name)}."
    )

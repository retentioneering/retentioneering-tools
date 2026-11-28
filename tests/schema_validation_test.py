"""Public schema validation and regression tests for Eventstream construction."""

import warnings

import numpy as np
import pandas as pd
import pytest

from retentioneering.eventstream.eventstream import Eventstream
from retentioneering.eventstream.schema import EventstreamSchema
from retentioneering.exceptions import SchemaConfigError


def make_df():
    return pd.DataFrame(
        {
            "user_id": [1, 1],
            "event": ["a", "b"],
            "timestamp": pd.to_datetime(["2020-01-01", "2020-01-02"]),
            "session_id": [10, 10],
            "plan": ["free", "free"],
            "revenue": [5, 6],
        }
    )


# --- the #231 report, end to end --------------------------------------------


def test_issue_231_example_raises_schema_error_not_type_error():
    """A bare string used to surface as
    ``TypeError: can only concatenate str (not "list") to str``."""
    df = pd.DataFrame(
        {"user_id": [1], "event": ["a"], "timestamp": [pd.Timestamp("2020-01-01")]}
    )
    with pytest.raises(SchemaConfigError) as exc:
        Eventstream(df, {"path_cols": "user_id"})
    assert exc.value.error_code == "SCHEMA_CONFIG_ERROR"
    assert str(exc.value) == (
        "Schema key 'path_cols' must be a non-empty list of strings; "
        "got str 'user_id'. Did you mean path_cols=['user_id']?"
    )


# --- invalid containers: one case per container kind, every key covered -----


@pytest.mark.parametrize(
    "key, value",
    [
        ("path_cols", "user_id"),
        ("segment_cols", "plan"),
        ("custom_cols", "revenue"),
        ("path_cols", ("user_id",)),
        ("segment_cols", {"plan"}),
        ("custom_cols", {"revenue": 1}),
        ("path_cols", 1),
        ("segment_cols", False),
        ("custom_cols", b"revenue"),
        ("path_cols", np.array(["user_id"])),
        ("segment_cols", pd.Index(["plan"])),
        ("path_cols", []),
        ("path_cols", None),
        ("segment_cols", None),
    ],
    ids=lambda v: v if isinstance(v, str) else type(v).__name__,
)
def test_invalid_containers(key, value):
    with pytest.raises(SchemaConfigError) as exc:
        EventstreamSchema(**{key: value})
    message = str(exc.value)
    assert f"Schema key '{key}' must be" in message
    assert "list of strings" in message
    assert f"got {type(value).__name__} " in message
    if not isinstance(value, (np.ndarray, pd.Index)):
        assert repr(value) in message


@pytest.mark.parametrize(
    "key, expected",
    [
        ("path_cols", "a non-empty list of strings"),
        ("segment_cols", "a list of strings"),
        ("custom_cols", "a list of strings or None"),
    ],
)
def test_expected_type_is_stated_per_key(key, expected):
    with pytest.raises(SchemaConfigError, match=f"must be {expected};"):
        EventstreamSchema(**{key: ()})


@pytest.mark.parametrize(
    "value, hinted",
    [
        ("plan", True),
        ("", False),
        (" plan", False),
        ("plan,country", False),
        (("plan",), False),
    ],
    ids=repr,
)
def test_list_hint_only_for_a_plausible_single_column_name(value, hinted):
    with pytest.raises(SchemaConfigError) as exc:
        EventstreamSchema(segment_cols=value)
    assert ("Did you mean segment_cols=['plan']?" in str(exc.value)) is hinted


def test_long_invalid_value_is_abbreviated():
    with pytest.raises(SchemaConfigError) as exc:
        EventstreamSchema(custom_cols=tuple(f"c{i}" for i in range(500)))
    assert "..." in str(exc.value)
    assert len(str(exc.value)) < 300


# --- invalid elements --------------------------------------------------------


@pytest.mark.parametrize(
    "key, value, position, item",
    [
        ("path_cols", ["user_id", 1], 1, 1),
        ("segment_cols", ["plan", None], 1, None),
        ("custom_cols", ["revenue", ["nested"]], 1, ["nested"]),
        ("custom_cols", [1.5, "revenue", b"x"], 0, 1.5),  # first offender wins
    ],
    ids=["int", "None", "nested-list", "first-position"],
)
def test_invalid_elements(key, value, position, item):
    with pytest.raises(SchemaConfigError) as exc:
        EventstreamSchema(**{key: value})
    message = str(exc.value)
    assert f"Schema key '{key}' item {position} must be a string column name" in message
    assert f"got {type(item).__name__} {item!r}." in message
    assert "item 2" not in message


# --- the same error through every construction path -------------------------


def test_from_dict_validates_list_keys():
    with pytest.raises(SchemaConfigError, match="'segment_cols' item 0"):
        EventstreamSchema.from_dict({"segment_cols": [1]})


def test_from_recipe_validates_schema():
    with pytest.raises(
        SchemaConfigError, match="Did you mean segment_cols=\\['plan'\\]"
    ):
        Eventstream.from_recipe(make_df(), [], {"segment_cols": "plan"})


def test_preprocess_false_validates_schema():
    df = Eventstream(make_df()).df
    with pytest.raises(SchemaConfigError, match="'path_cols' must be"):
        Eventstream(df, {"path_cols": "user_id"}, preprocess=False)


def test_deprecated_event_cols_still_validates_list_keys():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        with pytest.raises(SchemaConfigError, match="'path_cols' must be"):
            EventstreamSchema.from_dict(
                {"event_cols": ["event"], "path_cols": "user_id"}
            )


# --- valid configurations keep their meaning --------------------------------


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"path_cols": ["user_id"], "segment_cols": [], "custom_cols": []},
        {
            "path_cols": ["user_id", "session_id"],
            "segment_cols": ["plan"],
            "custom_cols": ["revenue"],
        },
        {"path_cols": [np.str_("user_id")]},
    ],
    ids=["defaults", "explicit-empty", "full", "numpy-str"],
)
def test_valid_configurations_through_eventstream(config):
    schema = Eventstream(make_df(), config).schema
    assert schema.path_cols == config.get("path_cols", ["user_id"])
    assert schema.segment_cols == config.get("segment_cols", [])
    if config.get("custom_cols") is not None:
        assert schema.custom_cols == config["custom_cols"]
    assert schema.copy() == schema


def test_custom_cols_none_still_infers_extra_columns():
    schema = EventstreamSchema()
    assert schema.custom_cols is None
    assert schema.segment_cols == []
    stream = Eventstream(make_df())
    assert stream.schema.custom_cols == ["session_id", "plan", "revenue"]
    assert stream.df["revenue"].tolist() == [5, 6]


def test_inferred_custom_cols_survive_schema_rebuilds():
    """Processors rebuild the schema from ``asdict`` and ``copy()`` re-runs
    ``__post_init__``; inferred string labels must pass both."""
    stream = Eventstream(make_df())
    inferred = ["session_id", "plan", "revenue"]
    assert stream.schema.copy() == stream.schema
    assert stream.add_start_end_events().schema.custom_cols == inferred


def test_non_string_frame_labels_are_rejected_at_construction():
    """An int column label would be inferred into ``custom_cols`` unchecked and
    only fail (blaming ``custom_cols``) once a processor rebuilt the schema."""
    df = make_df()
    df[7] = 0
    with pytest.raises(SchemaConfigError) as exc:
        Eventstream(df)
    message = str(exc.value)
    assert "column labels must be strings" in message
    assert "[7]" in message
    assert "astype(str)" in message
    # Either remedy works: rename the label, or declare custom_cols to drop it.
    df.columns = df.columns.astype(str)
    assert Eventstream(df).schema.custom_cols == ["session_id", "plan", "revenue", "7"]
    df[7] = 0
    assert Eventstream(df, {"custom_cols": []}).schema.custom_cols == []


@pytest.mark.parametrize(
    "key, value",
    [
        ("event_col", ["event"]),
        ("timestamp_col", None),
        ("event_type", {"raw": 1}),
        ("index", 0),
        ("subindex", pd.Index(["rank"])),
        ("event_col", ""),
        ("index", "a\0b"),
        ("segment_cols", [""]),
        ("custom_cols", ["a\0b"]),
    ],
)
def test_invalid_column_name(key, value):
    with pytest.raises(SchemaConfigError) as exc:
        EventstreamSchema(**{key: value})
    assert exc.value.error_code == "SCHEMA_CONFIG_ERROR"
    assert key in str(exc.value)
    assert "column name" in str(exc.value)
    item = value[0] if key in ("segment_cols", "custom_cols") else value
    assert repr(item) in str(exc.value)


@pytest.mark.parametrize(
    "config, name, first, second",
    [
        ({"timestamp_col": "event"}, "event", "event_col", "timestamp_col"),
        ({"index": "user_id"}, "user_id", "path_cols", "index"),
        ({"subindex": "index"}, "index", "index", "subindex"),
        ({"event_type": "event"}, "event", "event_col", "event_type"),
        ({"segment_cols": ["event_type"]}, "event_type", "event_type", "segment_cols"),
        ({"custom_cols": ["timestamp"]}, "timestamp", "timestamp_col", "custom_cols"),
        ({"index": "PLAN", "custom_cols": ["plan"]}, "PLAN", "index", "custom_cols"),
        ({"path_cols": ["x", "x"]}, "x", "'path_cols' item 0", "'path_cols' item 1"),
    ],
)
def test_conflicting_column_roles(config, name, first, second):
    # Supplying distinct raw positions makes subindex="index" load successfully
    # on master, then silently moves path_end before the first event.
    with pytest.raises(SchemaConfigError) as exc:
        Eventstream(make_df().assign(index=[10, 20], event_type="raw"), config)
    message = str(exc.value)
    assert "conflicts with" in message
    assert repr(name) in message
    assert first in message and second in message


@pytest.mark.parametrize("label", ["", "EvEnT", "plan"])
def test_inference_validates_retained_names_only(label):
    df = make_df()
    df.insert(len(df.columns), label, 0, allow_duplicates=True)
    with pytest.raises(SchemaConfigError, match="custom_cols"):
        Eventstream(df)
    assert Eventstream(df, {"custom_cols": []}).schema.custom_cols == []


@pytest.mark.parametrize(
    "label, config", [("event", {}), ("plan", {"custom_cols": ["plan"]})]
)
def test_declared_column_must_be_unambiguous_in_the_frame(label, config):
    df = make_df()
    df.insert(len(df.columns), label, df[label], allow_duplicates=True)
    with pytest.raises(
        SchemaConfigError, match="Duplicate DataFrame column labels"
    ) as exc:
        Eventstream(df, config)
    assert repr(label) in str(exc.value)


def test_independent_renamed_roles_survive_markers_and_funnel():
    df = make_df().rename(columns={"event": " action ", "timestamp": "when"})
    df["pos"] = [1, 2]
    df["rank"] = [1, 2]  # Equal values in distinct columns are valid.
    config = dict(
        event_col=np.str_(" action "),
        timestamp_col="when",
        index="pos",
        subindex="rank",
        event_type="kind",
        path_cols=["user_id", "session_id"],
    )
    marked = Eventstream(df, config).add_start_end_events()
    assert marked.df[" action "].tolist() == ["path_start", "a", "b", "path_end"]
    assert marked.df["pos"].tolist() == [1, 1, 2, 2]
    steps = marked.funnel_data(steps=["a", "b", "path_end"])["steps"]
    assert [step["unique_paths"] for step in steps] == [1, 1, 1]


def test_legacy_event_cols_names_the_same_role():
    with pytest.warns(FutureWarning):
        stream = Eventstream(make_df(), {"event_col": "event", "event_cols": ["event"]})
    assert stream.schema.event_col == "event"


def test_preprocessed_frame_rejects_conflicting_roles():
    df = Eventstream(make_df()).df
    with pytest.raises(SchemaConfigError, match="subindex"):
        Eventstream(df, {"subindex": "index"}, preprocess=False)


def test_legacy_alias_cannot_mask_an_invalid_scalar():
    with pytest.raises(SchemaConfigError, match="event_col"):
        EventstreamSchema.from_dict(
            {"event_col": np.array(["event", "e"]), "event_cols": ["event"]}
        )


def test_ascii_identifier_comparison_preserves_distinct_unicode_names():
    stream = Eventstream(make_df().assign(Ä=1, ä=2))
    split = stream.split_sessions(timeout="30m", session_col="sid")
    assert split.df["Ä"].tolist() == [1, 1]
    assert split.df["ä"].tolist() == [2, 2]

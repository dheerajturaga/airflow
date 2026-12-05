#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import datetime
import json
import math
import re
from collections.abc import Callable
from typing import Any

import pytest

from airflow._shared.serialization import FORBIDDEN_XCOM_KEYS
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TIEventWaitSubscription
from airflow.events.validation import (
    EVENT_IDENTIFIER_PATTERN,
    MAX_EVENT_KEYS_SIZE,
    EventTooLargeError,
    InvalidEventError,
    encode_event_json,
    validate_event_content,
    validate_event_identifier,
    validate_event_occurred_at,
)
from airflow.models.base import ID_LEN
from airflow.sdk import EventSubscription
from airflow.sdk.definitions.event import EVENT_IDENTIFIER_PATTERN as SDK_EVENT_IDENTIFIER_PATTERN

PRINTABLE_ASCII = "".join(chr(code_point) for code_point in range(0x21, 0x7F))

VALID_IDENTIFIERS = [
    pytest.param("github", id="word"),
    pytest.param("pull_request.labeled", id="dotted"),
    pytest.param(PRINTABLE_ASCII, id="every_printable_ascii_character"),
    pytest.param("!", id="lowest_code_point"),
    pytest.param("~", id="highest_code_point"),
    pytest.param("s" * ID_LEN, id="as_long_as_its_column"),
]
INVALID_IDENTIFIERS = [
    pytest.param("", id="empty"),
    pytest.param("s" * (ID_LEN + 1), id="longer_than_its_column"),
    pytest.param("git hub", id="space"),
    pytest.param(" github", id="leading_space"),
    pytest.param("github ", id="trailing_space"),
    pytest.param("git\thub", id="tab"),
    pytest.param("github\n", id="trailing_newline"),
    pytest.param("git\x00hub", id="nul"),
    pytest.param("git\x7fhub", id="delete"),
    pytest.param("git\N{LATIN SMALL LETTER E WITH ACUTE}hub", id="latin_1"),
    pytest.param("git\N{NO-BREAK SPACE}hub", id="no_break_space"),
    pytest.param("git\N{HIRAGANA LETTER A}hub", id="inside_the_bmp"),
    pytest.param("git\N{ROCKET}hub", id="outside_the_bmp"),
    pytest.param("git\ud800hub", id="lone_surrogate"),
]


@pytest.mark.parametrize("value", VALID_IDENTIFIERS)
def test_validate_event_identifier_accepts_printable_ascii_without_spaces(value):
    validate_event_identifier("source", value)


@pytest.mark.parametrize("name", ["source", "type", "dedup_key"])
@pytest.mark.parametrize(
    "value",
    [
        *INVALID_IDENTIFIERS,
        pytest.param(None, id="none"),
        pytest.param(42, id="int"),
        pytest.param(b"github", id="bytes"),
    ],
)
def test_validate_event_identifier_rejects_and_names_the_field(name, value):
    with pytest.raises(
        InvalidEventError, match=f"^Event {name} must be 1 to 250 printable ASCII characters without spaces$"
    ):
        validate_event_identifier(name, value)


def test_sdk_subscriptions_use_the_pattern_of_events():
    assert SDK_EVENT_IDENTIFIER_PATTERN == EVENT_IDENTIFIER_PATTERN


@pytest.mark.parametrize("field", ["source", "type"])
@pytest.mark.parametrize("value", VALID_IDENTIFIERS)
def test_sdk_subscription_accepts_every_identifier_an_event_can_carry(field, value):
    subscription = EventSubscription(**{"source": "github", "type": "pull_request.labeled", field: value})

    assert getattr(subscription, field) == value


@pytest.mark.parametrize("field", ["source", "type"])
@pytest.mark.parametrize("value", INVALID_IDENTIFIERS)
def test_sdk_subscription_rejects_every_identifier_an_event_cannot_carry(field, value):
    with pytest.raises(ValueError, match=f"^EventSubscription {field} "):
        EventSubscription(**{"source": "github", "type": "pull_request.labeled", field: value})


def _is_refused(check: Callable[[], Any]) -> bool:
    try:
        check()
    except ValueError:
        return True
    return False


@pytest.mark.parametrize(
    ("match", "refused"),
    [
        pytest.param({}, False, id="empty"),
        pytest.param({"repo": "apache/airflow", "pr_number": "42"}, False, id="strings"),
        pytest.param({"repo": "\N{HIRAGANA LETTER A}", "\N{ROCKET}": ""}, False, id="unicode"),
        # {"k":"<value>"} is 8 bytes around the value.
        pytest.param({"k": "v" * (MAX_EVENT_KEYS_SIZE - 8)}, False, id="at_the_size_of_event_keys"),
        pytest.param({"k": "v" * (MAX_EVENT_KEYS_SIZE - 7)}, True, id="one_byte_over"),
        pytest.param({"k": "\N{ROCKET}" * (MAX_EVENT_KEYS_SIZE // 4)}, True, id="over_in_utf8"),
        pytest.param({"k" * MAX_EVENT_KEYS_SIZE: "v"}, True, id="name_over"),
        pytest.param({"k": "a\x00b"}, True, id="nul_in_a_value"),
        pytest.param({"a\x00b": "v"}, True, id="nul_in_a_name"),
        pytest.param({"k": "\ud800"}, True, id="lone_surrogate_in_a_value"),
        pytest.param({"\udfff": "v"}, True, id="lone_surrogate_in_a_name"),
        pytest.param({"": "v"}, True, id="empty_name"),
        *(
            pytest.param({"repo": "apache/airflow", name: "v"}, True, id=f"reserved_name{name}")
            for name in sorted(FORBIDDEN_XCOM_KEYS)
        ),
    ],
)
def test_sdk_refuses_a_resolved_match_exactly_when_the_execution_api_does(match, refused):
    def resolve_in_the_sdk():
        EventSubscription(source="github", type="pull_request.labeled", match=match).resolve_match(None)

    def validate_in_the_execution_api():
        TIEventWaitSubscription(source="github", type="pull_request.labeled", match=match)

    assert (_is_refused(resolve_in_the_sdk), _is_refused(validate_in_the_execution_api)) == (refused, refused)


def test_encode_event_json_is_compact_and_utf8():
    value = {"repo": "apache/airflow", "labels": ["preview", "\N{ROCKET}"], "merged": True, "base": None}

    assert encode_event_json(value) == (
        b'{"repo":"apache/airflow","labels":["preview","\xf0\x9f\x9a\x80"],"merged":true,"base":null}'
    )


def _nest(levels: int) -> dict:
    """Build ``levels`` objects and arrays inside each other, an object outermost."""
    value: Any = 1
    for level in range(levels, 0, -1):
        value = {"child": value} if level % 2 else [value]
    return value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        pytest.param({"score": math.nan}, "NaN and Infinity are not JSON numbers", id="nan"),
        pytest.param({"score": math.inf}, "NaN and Infinity are not JSON numbers", id="infinity"),
        pytest.param(
            {"a": [1, {"b": -math.inf}]},
            "NaN and Infinity are not JSON numbers",
            id="nested_negative_infinity",
        ),
        pytest.param(
            json.loads('{"score": 1e999}'), "NaN and Infinity are not JSON numbers", id="float_overflow"
        ),
        pytest.param({"title": "\ud800"}, "lone surrogate", id="lone_surrogate_in_a_value"),
        pytest.param({"\udfff": "x"}, "lone surrogate", id="lone_surrogate_in_a_name"),
        pytest.param({"title": ["a\x00b"]}, "NUL character", id="nul_in_a_value"),
        pytest.param({"a\x00b": "x"}, "NUL character", id="nul_in_a_name"),
        pytest.param(_nest(101), "nested deeper than 100 levels", id="one_level_too_deep"),
        pytest.param({"n": 2**64}, "outside the 64-bit range", id="integer_above_unsigned_64_bits"),
        pytest.param({"n": [-(2**63) - 1]}, "outside the 64-bit range", id="integer_below_signed_64_bits"),
        pytest.param({"k" * 65536: 1}, "name is longer than 65535 bytes", id="name_one_byte_too_long"),
        pytest.param(
            {"a": {"\N{ROCKET}" * 16384: 1}}, "name is longer than 65535 bytes", id="name_too_long_in_utf8"
        ),
    ],
)
def test_encode_event_json_rejects_what_not_every_database_stores_unchanged(value, message):
    with pytest.raises(ValueError, match=message):
        encode_event_json(value)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(_nest(100), id="deepest_nesting"),
        pytest.param({"n": [2**64 - 1, -(2**63)]}, id="widest_integers"),
        pytest.param({"k" * 65535: True, "x": 1e308}, id="longest_name"),
    ],
)
def test_encode_event_json_accepts_the_limits_of_every_database(value):
    assert json.loads(encode_event_json(value)) == value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        pytest.param(
            {"at": datetime.datetime(2026, 11, 19)}, "a value of type datetime is not JSON", id="datetime"
        ),
        pytest.param({"labels": {"preview"}}, "a value of type set is not JSON", id="set"),
        pytest.param({"raw": b"abc"}, "a value of type bytes is not JSON", id="bytes"),
        pytest.param({"pr": {42: "number"}}, "an object name is not a string", id="integer_name"),
        pytest.param({None: 1}, "an object name is not a string", id="null_name"),
    ],
)
def test_encode_event_json_rejects_what_only_python_can_hold(value, message):
    with pytest.raises(ValueError, match=f"^{message}$"):
        encode_event_json(value)


def test_validate_event_content_accepts_keys_and_payload_at_their_size_limits():
    # The compact encoding of {"k":"<value>"} is 8 bytes plus the value.
    validate_event_content(
        keys={"k": "x" * (MAX_EVENT_KEYS_SIZE - 8)}, payload={"k": "x" * 56}, max_payload_size=64
    )


@pytest.mark.parametrize(
    ("keys", "payload", "message"),
    [
        pytest.param(
            {},
            {"k": "x" * 57},
            "The event payload exceeds the 64 bytes allowed by [events] max_payload_size",
            id="payload_one_byte_over",
        ),
        pytest.param(
            {},
            # 4 bytes each in UTF-8, the encoding that is measured.
            {"k": "\N{ROCKET}" * 15},
            "The event payload exceeds the 64 bytes allowed by [events] max_payload_size",
            id="payload_over_in_utf8",
        ),
        pytest.param(
            {"k": "x" * (MAX_EVENT_KEYS_SIZE - 7)},
            {},
            "The event keys exceed the 16384 bytes allowed for their compact JSON encoding",
            id="keys_one_byte_over",
        ),
        pytest.param(
            {},
            {"__type": "x" * 52},
            "The event payload exceeds the 64 bytes allowed by [events] max_payload_size",
            id="payload_over_with_a_reserved_key",
        ),
    ],
)
def test_validate_event_content_bounds_the_compact_encoding(keys, payload, message):
    with pytest.raises(EventTooLargeError, match=f"^{re.escape(message)}$"):
        validate_event_content(keys=keys, payload=payload, max_payload_size=64)


@pytest.mark.parametrize(
    ("keys", "payload", "message"),
    [
        pytest.param({}, ["not", "an", "object"], "The event payload must be an object", id="payload_list"),
        pytest.param({}, None, "The event payload must be an object", id="payload_none"),
        pytest.param(
            [("repo", "apache/airflow")],
            {},
            "The event keys must be an object whose values are strings",
            id="keys_list",
        ),
        pytest.param(
            {"pr_number": 42},
            {},
            "The event keys must be an object whose values are strings",
            id="keys_integer_value",
        ),
        pytest.param(
            {},
            {"title": "a\x00b"},
            "The event payload cannot be stored: a string holds the NUL character (U+0000)",
            id="payload_not_storable",
        ),
        pytest.param(
            {"repo": "\ud800"},
            {},
            "The event keys cannot be stored: a string holds a lone surrogate, which UTF-8 cannot encode",
            id="keys_not_storable",
        ),
    ],
)
def test_validate_event_content_rejects_and_names_the_field(keys, payload, message):
    with pytest.raises(InvalidEventError, match=f"^{re.escape(message)}$") as raised:
        validate_event_content(keys=keys, payload=payload, max_payload_size=1024)

    assert not isinstance(raised.value, EventTooLargeError)


RESERVED_KEY_CASES = [
    pytest.param(field, value, path, name, id=f"{place}-{name}")
    for name in sorted(FORBIDDEN_XCOM_KEYS)
    for place, field, value, path in (
        ("payload", "payload", {"action": "labeled", name: "x"}, "payload"),
        (
            "payload_in_an_object",
            "payload",
            {"pull_request": {"head": {name: {"sha": "abc123"}}}},
            "payload.pull_request.head",
        ),
        (
            "payload_in_an_array",
            "payload",
            {"checks": [{"name": "lint"}, [{name: None}]]},
            "payload.checks[1][0]",
        ),
        # The values of keys are strings, so keys have no deeper level.
        ("keys", "keys", {"repo": "apache/airflow", name: "x"}, "keys"),
    )
]


@pytest.mark.parametrize(
    ("field", "value", "path", "names"),
    [
        *RESERVED_KEY_CASES,
        pytest.param(
            "payload",
            {"asset": {"__var": {"name": "n"}, "__type": "dict"}},
            "payload.asset",
            "__type, __var",
            id="payload_several_in_one_object",
        ),
    ],
)
def test_validate_event_content_rejects_a_reserved_serialization_key(field, value, path, names):
    message = (
        f"{path} contains reserved serialization keys: {names}. These keys are reserved for internal use."
    )

    with pytest.raises(InvalidEventError, match=f"^{re.escape(message)}$") as raised:
        validate_event_content(**{"keys": {}, "payload": {}, field: value}, max_payload_size=1024)

    assert not isinstance(raised.value, EventTooLargeError)


def test_validate_event_content_reads_a_string_as_a_string():
    # Nothing an event is copied to parses a string, unlike an XCom value set through the REST API.
    validate_event_content(
        keys={"raw": '{"__type": "dict"}'}, payload={"raw": '{"__classname__": "x"}'}, max_payload_size=1024
    )


@pytest.mark.parametrize(
    ("occurred_at", "expected"),
    [
        pytest.param(None, None, id="none"),
        pytest.param(
            datetime.datetime(2026, 11, 19, 6, 59, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))),
            datetime.datetime(2026, 11, 19, 11, 59, tzinfo=datetime.UTC),
            id="other_timezone",
        ),
        pytest.param(
            datetime.datetime(1970, 1, 1, 0, 0, 1, tzinfo=datetime.UTC),
            datetime.datetime(1970, 1, 1, 0, 0, 1, tzinfo=datetime.UTC),
            id="earliest",
        ),
        pytest.param(
            datetime.datetime(2038, 1, 19, 3, 14, 7, tzinfo=datetime.UTC),
            datetime.datetime(2038, 1, 19, 3, 14, 7, tzinfo=datetime.UTC),
            id="latest",
        ),
    ],
)
def test_validate_event_occurred_at_returns_the_time_in_utc(occurred_at, expected):
    result = validate_event_occurred_at(occurred_at)

    assert result == expected
    assert result is None or result.utcoffset() == datetime.timedelta(0)


@pytest.mark.parametrize(
    "occurred_at",
    [
        pytest.param(datetime.datetime(2026, 11, 19, 11, 59), id="naive"),
        pytest.param("2026-11-19T11:59:00Z", id="not_a_datetime"),
        pytest.param(datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC), id="before_the_range"),
        pytest.param(datetime.datetime(2038, 1, 19, 3, 14, 8, tzinfo=datetime.UTC), id="after_the_range"),
        pytest.param(
            datetime.datetime(
                9999, 12, 31, 23, 59, 59, tzinfo=datetime.timezone(datetime.timedelta(hours=-12))
            ),
            id="overflows_in_utc",
        ),
        pytest.param(
            datetime.datetime(1, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=14))),
            id="underflows_in_utc",
        ),
    ],
)
def test_validate_event_occurred_at_rejects_what_not_every_database_stores(occurred_at):
    with pytest.raises(
        InvalidEventError,
        match="^Event occurred_at must be a timezone-aware datetime from 1970-01-01T00:00:01Z to "
        "2038-01-19T03:14:07Z$",
    ):
        validate_event_occurred_at(occurred_at)

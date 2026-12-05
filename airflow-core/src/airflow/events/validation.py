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
"""Rules an event must satisfy whatever its producer and whatever the database; no database access."""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from airflow.api_fastapi.core_api.datamodels.common import find_reserved_keys

if TYPE_CHECKING:
    from collections.abc import Iterable

# 1 to 250 printable ASCII characters without spaces (code points 0x21 to 0x7E): identifiers that
# every database stores and compares alike in the 250-character columns that hold them. Outside
# this range they differ: on MySQL the columns are utf8mb3, which has no character outside the BMP,
# and trailing spaces are ignored when comparing; PostgreSQL rejects NUL.
# Keep identical to EVENT_IDENTIFIER_PATTERN in airflow.sdk.definitions.event, which cannot import
# this module: a subscription must accept exactly the identifiers an event can carry.
EVENT_IDENTIFIER_PATTERN = r"^[\x21-\x7E]{1,250}$"

_EVENT_IDENTIFIER_RE = re.compile(EVENT_IDENTIFIER_PATTERN)

# Bounds the compact JSON encoding of the correlation keys of an event, in bytes. Small enough for
# the audit log row of the request on every backend (a MySQL TEXT column holds 64 KiB), large enough
# for any realistic set of keys.
MAX_EVENT_KEYS_SIZE = 16 * 1024


class InvalidEventError(ValueError):
    """An event breaks a rule that holds for every producer, so it is not stored."""


class EventTooLargeError(InvalidEventError):
    """The keys or the payload of an event are over their size limit."""


def validate_event_identifier(name: str, value: str) -> None:
    """
    Check that ``value`` can be the ``source``, ``type`` or ``dedup_key`` of an event.

    :param name: The field ``value`` is meant for; the error message names it.
    :raises InvalidEventError: If ``value`` is not 1 to 250 printable ASCII characters without spaces.
    """
    # fullmatch, not match: "$" also matches before a trailing newline.
    if not isinstance(value, str) or not _EVENT_IDENTIFIER_RE.fullmatch(value):
        raise InvalidEventError(f"Event {name} must be 1 to 250 printable ASCII characters without spaces")


# The range of a MySQL TIMESTAMP column, the narrowest of the supported databases.
_MIN_OCCURRED_AT = datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC)
_MAX_OCCURRED_AT = datetime(2038, 1, 19, 3, 14, 7, tzinfo=UTC)


def validate_event_occurred_at(occurred_at: Any) -> datetime | None:
    """
    Check that ``occurred_at`` can be stored with an event, and return it in UTC.

    :raises InvalidEventError: If ``occurred_at`` is neither None nor a timezone-aware datetime from
        1970-01-01T00:00:01Z to 2038-01-19T03:14:07Z, the range every supported database stores.
    """
    if occurred_at is None:
        return None
    if (
        not isinstance(occurred_at, datetime)
        or occurred_at.tzinfo is None
        or not _MIN_OCCURRED_AT <= occurred_at <= _MAX_OCCURRED_AT
    ):
        raise InvalidEventError(
            "Event occurred_at must be a timezone-aware datetime from 1970-01-01T00:00:01Z to "
            "2038-01-19T03:14:07Z"
        )
    return occurred_at.astimezone(UTC)


# What every supported database stores unchanged in a JSON column. MySQL refuses a document with
# more than 100 levels of objects and arrays, a number too large for a double and an object name
# longer than 65535 bytes, and it turns an integer outside 64 bits into a double. PostgreSQL refuses
# U+0000 in JSONB, the type of the run conf that a subscription fills from the payload.
_MAX_JSON_DEPTH = 100
_MIN_JSON_INTEGER = -(2**63)
_MAX_JSON_INTEGER = 2**64 - 1
_MAX_JSON_NAME_SIZE = 65535


def _find_unstorable_json(value: Any, depth: int = 1) -> str | None:
    """Return why ``value`` is not JSON that every database stores unchanged, or None if it is."""
    # bool is an int, so it is told apart before the integer range applies.
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        return "a string holds the NUL character (U+0000)" if "\x00" in value else None
    if isinstance(value, float):
        return None if math.isfinite(value) else "NaN and Infinity are not JSON numbers"
    if isinstance(value, int):
        if _MIN_JSON_INTEGER <= value <= _MAX_JSON_INTEGER:
            return None
        return "an integer is outside the 64-bit range (-2**63 to 2**64 - 1)"
    if not isinstance(value, (dict, list, tuple)):
        return f"a value of type {type(value).__name__} is not JSON"
    if depth > _MAX_JSON_DEPTH:
        return f"it is nested deeper than {_MAX_JSON_DEPTH} levels"
    members: Iterable[Any] = value
    if isinstance(value, dict):
        for name in value:
            # json would write any other name as a string, so the event read back from the database
            # would differ from the one handed to listeners.
            if not isinstance(name, str):
                return "an object name is not a string"
            if reason := _find_unstorable_json(name, depth):
                return reason
            # A character is at most 4 bytes in UTF-8, so shorter names need no encoding to be measured.
            if (
                len(name) > _MAX_JSON_NAME_SIZE // 4
                and len(name.encode(errors="surrogatepass")) > _MAX_JSON_NAME_SIZE
            ):
                return f"an object name is longer than {_MAX_JSON_NAME_SIZE} bytes"
        members = value.values()
    for member in members:
        if reason := _find_unstorable_json(member, depth + 1):
            return reason
    return None


def encode_event_json(value: Any) -> bytes:
    """
    Encode ``value`` as compact JSON in UTF-8, the form the size limits of an event measure.

    Python's ``json`` also reads and writes NaN, Infinity and lone surrogates, which are not JSON,
    and documents that not every database stores: whether those are stored, changed or rejected
    depends on the database, so they are refused here.

    :raises ValueError: If ``value`` holds something that is not JSON (a number JSON cannot
        represent such as NaN or Infinity, a value of another type than JSON has, an object name
        that is not a string), a string UTF-8 cannot encode (a lone surrogate), or something a
        supported database does not store unchanged (more than 100 levels of objects and arrays, an
        integer outside 64 bits, an object name longer than 65535 bytes, the NUL character in a
        string). The message says which.
    """
    if reason := _find_unstorable_json(value):
        raise ValueError(reason)
    try:
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    except UnicodeEncodeError:
        raise ValueError("a string holds a lone surrogate, which UTF-8 cannot encode") from None


def _encode_event_field(field: str, value: Any) -> bytes:
    try:
        return encode_event_json(value)
    except ValueError as error:
        raise InvalidEventError(f"The event {field} cannot be stored: {error}") from None


def validate_event_content(*, keys: Any, payload: Any, max_payload_size: int) -> None:
    """
    Check that ``keys`` and ``payload`` can be stored with an event and copied to runs and tasks.

    :param max_payload_size: The number of bytes the compact JSON encoding of ``payload`` may have.
    :raises InvalidEventError: If ``keys`` is not an object of strings, ``payload`` is not an
        object, one of them holds something :func:`encode_event_json` refuses, or an object at any
        depth of one of them has a member whose name is a reserved serialization key
        (``FORBIDDEN_XCOM_KEYS``), which Dag run conf and XCom values cannot hold either.
    :raises EventTooLargeError: If the compact JSON encoding of ``payload`` is over
        ``max_payload_size`` bytes, or that of ``keys`` over ``MAX_EVENT_KEYS_SIZE`` bytes.
    """
    if not isinstance(payload, dict):
        raise InvalidEventError("The event payload must be an object")
    # Subscriptions match keys by equality with strings, so any other value would never match.
    if not isinstance(keys, dict) or not all(isinstance(value, str) for value in keys.values()):
        raise InvalidEventError("The event keys must be an object whose values are strings")
    # The compact encoding is measured, so a limit does not depend on how a producer formats its JSON.
    if len(_encode_event_field("payload", payload)) > max_payload_size:
        raise EventTooLargeError(
            f"The event payload exceeds the {max_payload_size} bytes allowed by [events] max_payload_size"
        )
    if len(_encode_event_field("keys", keys)) > MAX_EVENT_KEYS_SIZE:
        raise EventTooLargeError(
            f"The event keys exceed the {MAX_EVENT_KEYS_SIZE} bytes allowed for their compact JSON encoding"
        )
    # An event is copied into the conf of the runs it starts, into next_kwargs of the task it resumes
    # and into XCom when a task returns it, so it holds what those may hold. The string values are
    # not decoded: a string stays a string on each of these paths. The checks above bound the
    # nesting that this one recurses into.
    for field, value in (("payload", payload), ("keys", keys)):
        if found := find_reserved_keys(value, root=field):
            path, names = found
            raise InvalidEventError(
                f"{path} contains reserved serialization keys: {', '.join(names)}. "
                "These keys are reserved for internal use."
            )

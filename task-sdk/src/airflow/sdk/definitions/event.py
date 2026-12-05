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

import json
import re
from collections.abc import Mapping
from typing import Any

import attrs

from airflow.sdk._shared.serialization import FORBIDDEN_XCOM_KEYS

__all__ = ["EventSubscription", "FromRun"]


def _validate_non_empty_string(instance, attribute, value):
    if not isinstance(value, str) or not value:
        raise ValueError(f"{type(instance).__name__} {attribute.name} must be a non-empty string")


# 1 to 250 printable ASCII characters without spaces (code points 0x21 to 0x7E): the values that the
# columns for the source and type of events and of subscriptions store and compare alike on every
# database. A value they cannot store (too long, a character outside the BMP on MySQL, NUL on
# PostgreSQL) fails the Dag processor's database write, which loses every Dag of the parsed file.
# Keep identical to EVENT_IDENTIFIER_PATTERN in airflow.events.validation (airflow-core), which this
# module cannot import: a subscription must accept exactly the identifiers an event can carry.
EVENT_IDENTIFIER_PATTERN = r"^[\x21-\x7E]{1,250}$"

_EVENT_IDENTIFIER_RE = re.compile(EVENT_IDENTIFIER_PATTERN)
_MAX_IDENTIFIER_LENGTH = 250


def _validate_identifier(instance, attribute, value):
    # The pattern also rejects an empty or too long value; these two checks say which it is.
    _validate_non_empty_string(instance, attribute, value)
    if len(value) > _MAX_IDENTIFIER_LENGTH:
        raise ValueError(
            f"{type(instance).__name__} {attribute.name} cannot exceed {_MAX_IDENTIFIER_LENGTH} characters"
        )
    # fullmatch, not match: "$" also matches before a trailing newline.
    if not _EVENT_IDENTIFIER_RE.fullmatch(value):
        raise ValueError(
            f"{type(instance).__name__} {attribute.name} must contain only printable ASCII characters "
            "without spaces"
        )


@attrs.define(frozen=True)
class FromRun:
    """
    Read a ``match`` value from the run's conf when an event is matched.

    ``FromRun("pr_number")`` inside :attr:`EventSubscription.match` compares the event key against
    ``conf["pr_number"]`` of the run the subscription is evaluated against. The conf entry is read as
    data; nothing is rendered. A task that waits for an event reads it from the conf of its own Dag
    run. A ``schedule`` subscription has no run yet, so it cannot use this.

    :param key: Name of the run conf entry that holds the expected value.
    """

    key: str = attrs.field(validator=_validate_non_empty_string)


def _validate_match(instance, attribute, value):
    if not isinstance(value, dict):
        raise ValueError(f"{type(instance).__name__} {attribute.name} must be a dict")
    for key, expected in value.items():
        if not isinstance(key, str) or not key:
            raise ValueError(f"{type(instance).__name__} {attribute.name} keys must be non-empty strings")
        if not isinstance(expected, str | FromRun):
            raise ValueError(
                f"{type(instance).__name__} {attribute.name} value for {key!r} must be a string or FromRun"
            )
    # The API server stores no event whose keys or payload have a member of one of these names
    # (validate_event_content in airflow-core), so the subscription would never match.
    if reserved := FORBIDDEN_XCOM_KEYS & value.keys():
        raise ValueError(
            f"{type(instance).__name__} {attribute.name} contains reserved serialization keys: "
            f"{', '.join(sorted(reserved))}. These keys are reserved for internal use, so no event "
            "can carry them."
        )


def _validate_conf(instance, attribute, value):
    if not isinstance(value, dict):
        raise ValueError(f"{type(instance).__name__} {attribute.name} must be a dict")
    for name, path in value.items():
        if not isinstance(name, str) or not name:
            raise ValueError(f"{type(instance).__name__} {attribute.name} keys must be non-empty strings")
        if not isinstance(path, str) or not path:
            raise ValueError(
                f"{type(instance).__name__} {attribute.name} value for {name!r} must be a non-empty string"
            )
    # The names become the top-level names of the run conf, and the API server refuses a run conf
    # with one of these from every other producer (check_conf_reserved_keys in airflow-core).
    if reserved := FORBIDDEN_XCOM_KEYS & value.keys():
        raise ValueError(
            f"{type(instance).__name__} {attribute.name} contains reserved serialization keys: "
            f"{', '.join(sorted(reserved))}. These keys are reserved for internal use."
        )
    # A segment of a path names a member of the payload (read_payload_path in airflow-core), and no
    # payload has a member of one of these names, so the conf entry would never be filled.
    for name, path in value.items():
        if reserved := FORBIDDEN_XCOM_KEYS.intersection(path.split(".")):
            raise ValueError(
                f"{type(instance).__name__} {attribute.name} value for {name!r} reads reserved "
                f"serialization keys: {', '.join(sorted(reserved))}. These keys are reserved for "
                "internal use, so no event payload can hold them."
            )


# What the API server accepts as the match of a task that parks, which is what the keys of an event
# can equal: TIEventWaitSubscription.check_match_can_equal_event_keys in the Execution API, with
# encode_event_json and MAX_EVENT_KEYS_SIZE of airflow.events.validation (airflow-core), which this
# module cannot import. Keep identical: a match the server refuses leaves the task instance running
# without a process until its heartbeat times out. The rules of that check on the names alone
# (not empty, not a reserved serialization key) are applied by _validate_match.
_MAX_RESOLVED_MATCH_SIZE = 16 * 1024


def _validate_resolved_match(match: dict[str, str]) -> None:
    for key, value in match.items():
        for text in (key, value):
            if "\x00" in text:
                raise ValueError(
                    f"Cannot wait for an event with match key {key!r}: the key or its value holds the "
                    "NUL character (U+0000), which no event key can carry"
                )
            try:
                text.encode()
            except UnicodeEncodeError:
                raise ValueError(
                    f"Cannot wait for an event with match key {key!r}: the key or its value holds a "
                    "lone surrogate, which no event key can carry"
                ) from None
    # The compact encoding in UTF-8, as the keys of an event are measured.
    size = len(json.dumps(match, separators=(",", ":"), ensure_ascii=False).encode())
    if size > _MAX_RESOLVED_MATCH_SIZE:
        raise ValueError(
            f"Cannot wait for an event: the match is {size} bytes as compact JSON, more than the "
            f"{_MAX_RESOLVED_MATCH_SIZE} bytes the keys of an event can have"
        )


@attrs.define(frozen=True)
class EventSubscription:
    """
    Describe the events a Dag reacts to.

    Pass one subscription, or a list of them, as ``DAG(schedule=...)`` to start a run for every
    matching event, or let a task wait for the next matching event with
    :meth:`~airflow.sdk.BaseOperator.wait_for_event`. A subscription is evaluated as data, so it
    holds no callables.

    .. code-block:: python

        preview_requested = EventSubscription(
            source="github",
            type="pull_request.labeled",
            match={"repo": "apache/airflow", "label": "preview"},
            conf={"pr_number": "pull_request.number"},
        )

    :param source: System the event comes from, e.g. ``github``. 1 to 250 printable ASCII characters
        without spaces.
    :param type: What happened, in the source's vocabulary, e.g. ``pull_request.labeled``. 1 to 250
        printable ASCII characters without spaces.
    :param match: Correlation keys the event must carry, each with the expected value. Every entry
        must match; a key that is not listed matches any value. A :class:`FromRun` value is read
        from the conf of an existing run, so a subscription used as a ``schedule`` rejects it. A key
        cannot be a reserved serialization key such as ``__type``, which no event can carry.
    :param conf: Run conf entries to fill from the event payload, as a mapping from the conf name
        to a dotted path into the payload, e.g. ``{"pr_number": "pull_request.number"}``. A conf name
        cannot be a reserved serialization key such as ``__type``, which no run conf can hold, and a
        path cannot go through one, as no payload can hold it. Only a ``schedule`` subscription
        creates a run, so a subscription a task waits on must leave it empty.
    """

    source: str = attrs.field(validator=_validate_identifier)
    type: str = attrs.field(validator=_validate_identifier)
    match: dict[str, str | FromRun] = attrs.field(factory=dict, validator=_validate_match)
    conf: dict[str, str] = attrs.field(factory=dict, validator=_validate_conf)

    def __hash__(self) -> int:
        # Keys are unique, so sorting the items never compares a str value against a FromRun.
        return hash(
            (self.source, self.type, tuple(sorted(self.match.items())), tuple(sorted(self.conf.items())))
        )

    def has_from_run(self) -> bool:
        """Whether any ``match`` value is read from the run's conf."""
        return any(isinstance(value, FromRun) for value in self.match.values())

    def resolve_match(self, run_conf: Mapping[str, Any] | None) -> dict[str, str]:
        """
        Return ``match`` with every :class:`FromRun` value replaced by the run's conf entry.

        Event keys are strings, so a conf entry must be a string, or an integer, which is compared
        as its decimal text (a conf filled from an event payload keeps the JSON type of the value).

        :param run_conf: The conf of the run the subscription is evaluated against.
        :raises ValueError: When a conf entry is missing, or is neither a string nor an integer, or
            when no event can carry the result as its keys: it holds the NUL character or a lone
            surrogate, or its compact JSON encoding is larger than 16384 bytes.
        """
        resolved: dict[str, str] = {}
        for key, expected in self.match.items():
            if isinstance(expected, str):
                resolved[key] = expected
                continue
            if run_conf is None or expected.key not in run_conf:
                raise ValueError(
                    f"Cannot resolve FromRun({expected.key!r}) for match key {key!r}: "
                    f"the Dag run conf has no entry {expected.key!r}"
                )
            value = run_conf[expected.key]
            # bool is a subclass of int, and str(True) is not what an event key would carry.
            if isinstance(value, bool) or not isinstance(value, str | int):
                raise ValueError(
                    f"Cannot resolve FromRun({expected.key!r}) for match key {key!r}: the Dag run conf "
                    f"entry {expected.key!r} must be a string or an integer, got {type(value).__name__}"
                )
            resolved[key] = str(value)
        _validate_resolved_match(resolved)
        return resolved

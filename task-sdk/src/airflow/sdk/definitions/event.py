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

import re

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
    ``conf["pr_number"]`` of the run the subscription is evaluated against. The scheduler reads the
    conf entry as data; nothing is rendered. A ``schedule`` subscription has no run yet, so it cannot
    use this. No released feature evaluates a subscription against a run yet.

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


@attrs.define(frozen=True)
class EventSubscription:
    """
    Describe the events a Dag reacts to.

    Pass one subscription, or a list of them, as ``DAG(schedule=...)`` to start a run for every
    matching event. The scheduler evaluates a subscription as data, so it holds no callables.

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
        path cannot go through one, as no payload can hold it.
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

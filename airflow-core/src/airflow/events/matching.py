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
"""Pure functions that evaluate event subscriptions against an event; no database access."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

# No list is long enough to need more digits, and ``int`` raises for a string of several thousand.
_MAX_LIST_INDEX_DIGITS = 18


def is_from_run(value: Any) -> bool:
    """Tell whether a stored ``match`` value is the tagged ``FromRun`` form."""
    return isinstance(value, Mapping) and value.get("__type") == "from_run"


def match_keys(match: Mapping[str, Any], keys: Mapping[str, str]) -> bool:
    """
    Tell whether an event's correlation ``keys`` satisfy a subscription's ``match``.

    Every ``match`` entry must equal the event key of the same name, so an empty ``match``
    matches every event. A ``FromRun`` value stands for a value of a run's conf, which this
    function does not know, so it never matches here. Only an ``event_subscription`` row of the
    kind ``wait`` holds one, and those rows are not matched against events: the worker resolves
    ``FromRun`` before the task parks, so the ``match`` of an ``event_wait`` row is plain strings.
    """
    return all(
        not is_from_run(expected) and name in keys and keys[name] == expected
        for name, expected in match.items()
    )


def read_payload_path(payload: Any, path: str) -> tuple[bool, Any]:
    """
    Look up a dotted ``path`` in a JSON ``payload``.

    A segment indexes a mapping by key, or a list by position when it is a non-negative
    integer string. Returns ``(found, value)`` so a stored ``None`` is told apart from a
    missing path.
    """
    value = payload
    for segment in path.split("."):
        if isinstance(value, Mapping):
            if segment not in value:
                return False, None
            value = value[segment]
        elif (
            isinstance(value, list)
            and segment.isdecimal()
            and len(segment) <= _MAX_LIST_INDEX_DIGITS
            and int(segment) < len(value)
        ):
            value = value[int(segment)]
        else:
            return False, None
    return True, value


def extract_conf(mapping: Mapping[str, str], payload: Any) -> dict[str, Any]:
    """Build run conf from a subscription's ``conf`` mapping, leaving out names whose path is missing."""
    conf: dict[str, Any] = {}
    for name, path in mapping.items():
        found, value = read_payload_path(payload, path)
        if found:
            conf[name] = value
    return conf

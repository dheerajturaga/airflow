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

import operator
from typing import Any

import attrs

from airflow._shared.serialization import FORBIDDEN_XCOM_KEYS
from airflow.events.validation import validate_event_identifier
from airflow.serialization.enums import DagAttributeTypes as DAT


@attrs.define(frozen=True)
class SerializedFromRun:
    """
    Serialized representation of :class:`airflow.sdk.FromRun`.

    Marks an :class:`SerializedEventSubscription` ``match`` value that stands for an entry of a
    run's conf, to be resolved against a run instead of being compared literally. For a task that
    waits for an event, the worker resolves it before the task parks.

    :meta private:
    """

    key: str

    def as_row_match(self) -> dict[str, str]:
        """Return the tagged JSON form stored in ``event_subscription.match``."""
        return {"__type": DAT.FROM_RUN.value, "key": self.key}


@attrs.define(frozen=True)
class SerializedEventSubscription:
    """
    Serialized representation of :class:`airflow.sdk.EventSubscription`.

    :meta private:
    """

    source: str
    type: str
    match: dict[str, str | SerializedFromRun] = attrs.field(factory=dict)
    conf: dict[str, str] = attrs.field(factory=dict)

    def __hash__(self) -> int:
        return hash(
            (
                self.source,
                self.type,
                tuple(sorted(self.match.items(), key=operator.itemgetter(0))),
                tuple(sorted(self.conf.items())),
            )
        )

    def has_from_run(self) -> bool:
        """Whether any ``match`` value is resolved from the run's conf."""
        return any(isinstance(value, SerializedFromRun) for value in self.match.values())

    def validate(self) -> None:
        """
        Check what the SDK checks when it builds a subscription.

        A serialized Dag can come from a producer other than the SDK. A subscription the database
        cannot store fails the write of every Dag parsed with it, and one that ingest cannot
        evaluate fails every event of its source and type.

        :raises ValueError: If ``source`` or ``type`` is not an event identifier, ``match`` or
            ``conf`` has a name or a ``conf`` path that is not a non-empty string, or a ``match``
            name, a ``conf`` name or a segment of a ``conf`` path is a reserved serialization key.
        """
        validate_event_identifier("subscription source", self.source)
        validate_event_identifier("subscription type", self.type)
        if not all(isinstance(name, str) and name for name in self.match):
            raise ValueError("Event subscription match keys must be non-empty strings")
        # validate_event_content stores no event whose keys or payload have a member of one of these
        # names, so the subscription would never match.
        if reserved := FORBIDDEN_XCOM_KEYS & self.match.keys():
            raise ValueError(
                "Event subscription match contains reserved serialization keys: "
                f"{', '.join(sorted(reserved))}. These keys are reserved for internal use, so no "
                "event can carry them."
            )
        for name, path in self.conf.items():
            if not isinstance(name, str) or not name:
                raise ValueError("Event subscription conf keys must be non-empty strings")
            if not isinstance(path, str) or not path:
                raise ValueError(f"Event subscription conf value for {name!r} must be a non-empty string")
        # The names become the top-level names of the run conf, which check_conf_reserved_keys
        # refuses with one of these from every other producer.
        if reserved := FORBIDDEN_XCOM_KEYS & self.conf.keys():
            raise ValueError(
                "Event subscription conf contains reserved serialization keys: "
                f"{', '.join(sorted(reserved))}. These keys are reserved for internal use."
            )
        # A segment names a member of the payload (read_payload_path), and no payload has a member
        # of one of these names, so the conf entry would never be filled.
        for name, path in self.conf.items():
            if reserved := FORBIDDEN_XCOM_KEYS.intersection(path.split(".")):
                raise ValueError(
                    f"Event subscription conf value for {name!r} reads reserved serialization keys: "
                    f"{', '.join(sorted(reserved))}. These keys are reserved for internal use, so no "
                    "event payload can hold them."
                )

    def as_row_match(self) -> dict[str, Any]:
        """
        Return ``match`` in the JSON form stored in ``event_subscription.match``.

        Plain values are kept as strings; a :class:`SerializedFromRun` becomes the tagged
        ``{"__type": "from_run", "key": ...}`` dict, which describes the Dag file and is not
        matched against events as it is: ``airflow.events.matching.match_keys`` never matches it.
        """
        return {
            key: value.as_row_match() if isinstance(value, SerializedFromRun) else value
            for key, value in self.match.items()
        }

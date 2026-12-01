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

from typing import TYPE_CHECKING

import attrs

from airflow.sdk.bases.timetable import BaseTimetable
from airflow.sdk.definitions.event import EventSubscription
from airflow.sdk.exceptions import AirflowTimetableInvalid

if TYPE_CHECKING:
    from collections.abc import Iterable


def _coerce_subscriptions(subscriptions: Iterable[EventSubscription]) -> list[EventSubscription]:
    return list(subscriptions)


@attrs.define
class EventTriggeredTimetable(BaseTimetable):
    """
    Schedule one Dag run for every event that matches one of the subscriptions.

    :param event_subscriptions: Subscriptions that start a run. An event that matches any of them
        starts a run; there is no AND between subscriptions.
    """

    event_triggered = True
    event_subscriptions: list[EventSubscription] = attrs.field(
        converter=_coerce_subscriptions,
        validator=attrs.validators.deep_iterable(
            member_validator=attrs.validators.instance_of(EventSubscription),
            iterable_validator=attrs.validators.instance_of(list),
        ),
    )

    def validate(self) -> None:
        if not self.event_subscriptions:
            raise AirflowTimetableInvalid("An event schedule requires at least one EventSubscription")
        if any(subscription.has_from_run() for subscription in self.event_subscriptions):
            raise AirflowTimetableInvalid(
                "FromRun cannot be used in a schedule subscription; there is no run to read conf from"
            )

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

import pytest
from pendulum import UTC, DateTime

from airflow._shared.module_loading import qualname
from airflow.exceptions import AirflowTimetableInvalid
from airflow.sdk import EventSubscription
from airflow.sdk.definitions.timetables.event_subscription import (
    EventTriggeredTimetable as SdkEventTriggeredTimetable,
)
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.definitions.event import SerializedEventSubscription, SerializedFromRun
from airflow.serialization.encoders import encode_timetable
from airflow.serialization.helpers import is_core_timetable_import_path
from airflow.timetables.base import DataInterval, TimeRestriction, Timetable
from airflow.timetables.event_subscription import EventTriggeredTimetable
from airflow.timetables.simple import NullTimetable
from airflow.utils.types import DagRunType

SDK_SUBSCRIPTION = EventSubscription(
    source="github",
    type="pull_request.labeled",
    match={"repo": "apache/airflow"},
    conf={"pr_number": "pull_request.number"},
)
SUBSCRIPTION = SerializedEventSubscription(
    source="github",
    type="pull_request.labeled",
    match={"repo": "apache/airflow"},
    conf={"pr_number": "pull_request.number"},
)
ENCODED_SUBSCRIPTION = {
    "__type": "event_subscription",
    "source": "github",
    "type": "pull_request.labeled",
    "match": {"repo": "apache/airflow"},
    "conf": {"pr_number": "pull_request.number"},
}
IMPORT_PATH = "airflow.timetables.event_subscription.EventTriggeredTimetable"


def test_timetable_protocol_defaults():
    class CustomTimetable(Timetable):
        pass

    assert CustomTimetable().event_triggered is False
    assert CustomTimetable().event_subscriptions == ()
    assert NullTimetable().event_triggered is False
    assert NullTimetable().event_subscriptions == ()


def test_flags_and_descriptions():
    timetable = EventTriggeredTimetable([SUBSCRIPTION])

    assert timetable.event_triggered is True
    assert timetable.asset_triggered is False
    assert timetable.can_be_scheduled is True
    assert timetable.periodic is False
    assert not timetable.asset_condition
    assert timetable.summary == "Event"
    assert timetable.description == "Triggered by events"
    assert timetable.type_name == "EventTriggeredTimetable"


def test_import_path_is_a_core_timetable():
    assert qualname(EventTriggeredTimetable) == IMPORT_PATH
    assert is_core_timetable_import_path(IMPORT_PATH)


@pytest.mark.parametrize(
    "subscriptions",
    [
        pytest.param([SUBSCRIPTION], id="list"),
        pytest.param((SUBSCRIPTION,), id="tuple"),
    ],
)
def test_event_subscriptions_are_stored_as_a_list(subscriptions):
    timetable = EventTriggeredTimetable(subscriptions)

    assert timetable.event_subscriptions == [SUBSCRIPTION]
    assert isinstance(timetable.event_subscriptions, list)


def test_serialize():
    assert EventTriggeredTimetable([SUBSCRIPTION]).serialize() == {
        "event_subscriptions": [ENCODED_SUBSCRIPTION]
    }


def test_deserialize():
    encoded_with_from_run = {
        **ENCODED_SUBSCRIPTION,
        "match": {"repo": "apache/airflow", "pr_number": {"__type": "from_run", "key": "pr_number"}},
    }

    timetable = EventTriggeredTimetable.deserialize(
        {"event_subscriptions": [ENCODED_SUBSCRIPTION, encoded_with_from_run]}
    )

    assert isinstance(timetable, EventTriggeredTimetable)
    assert timetable.event_subscriptions == [
        SUBSCRIPTION,
        SerializedEventSubscription(
            source="github",
            type="pull_request.labeled",
            match={"repo": "apache/airflow", "pr_number": SerializedFromRun(key="pr_number")},
            conf={"pr_number": "pull_request.number"},
        ),
    ]


@pytest.mark.parametrize(
    "timetable",
    [
        pytest.param(EventTriggeredTimetable([SUBSCRIPTION]), id="core"),
        pytest.param(SdkEventTriggeredTimetable([SDK_SUBSCRIPTION]), id="sdk"),
    ],
)
def test_encode_decode_timetable_round_trip(timetable):
    encoded = encode_timetable(timetable)

    assert encoded == {"__type": IMPORT_PATH, "__var": {"event_subscriptions": [ENCODED_SUBSCRIPTION]}}
    decoded = decode_timetable(encoded)
    assert isinstance(decoded, EventTriggeredTimetable)
    assert decoded.event_subscriptions == [SUBSCRIPTION]
    assert decoded == timetable


def test_eq_compares_subscriptions():
    timetable = EventTriggeredTimetable([SUBSCRIPTION])
    other_subscription = SerializedEventSubscription(source="github", type="pull_request.closed")

    assert timetable == EventTriggeredTimetable([SUBSCRIPTION])
    assert timetable == SdkEventTriggeredTimetable([SDK_SUBSCRIPTION])
    assert timetable != EventTriggeredTimetable([other_subscription])
    assert timetable != NullTimetable()
    assert hash(timetable) == hash(EventTriggeredTimetable([SUBSCRIPTION]))


def test_validate_accepts_schedule_subscriptions():
    EventTriggeredTimetable([SUBSCRIPTION]).validate()


@pytest.mark.parametrize(
    ("subscriptions", "message"),
    [
        pytest.param([], "requires at least one EventSubscription", id="empty"),
        pytest.param(
            [
                SerializedEventSubscription(
                    source="github",
                    type="check_suite.completed",
                    match={"pr_number": SerializedFromRun(key="pr_number")},
                )
            ],
            "FromRun cannot be used in a schedule subscription",
            id="from-run",
        ),
    ],
)
def test_validate_rejects(subscriptions, message):
    with pytest.raises(AirflowTimetableInvalid, match=message):
        EventTriggeredTimetable(subscriptions).validate()


@pytest.mark.parametrize(
    "data_interval",
    [
        pytest.param(None, id="no-data-interval"),
        pytest.param(
            DataInterval(DateTime(2025, 6, 1, tzinfo=UTC), DateTime(2025, 6, 7, tzinfo=UTC)),
            id="data-interval",
        ),
    ],
)
def test_generate_run_id(data_interval):
    run_after = DateTime(2025, 6, 7, 8, 9, tzinfo=UTC)

    run_id = EventTriggeredTimetable([SUBSCRIPTION]).generate_run_id(
        run_type=DagRunType.MANUAL, data_interval=data_interval, run_after=run_after
    )

    assert run_id == "manual__2025-06-07T08:09:00+00:00"


@pytest.mark.parametrize(
    "last_automated_data_interval",
    [
        pytest.param(None, id="first-run"),
        pytest.param(DataInterval.exact(DateTime(2025, 6, 7, 8, 9, tzinfo=UTC)), id="has-run"),
    ],
)
def test_next_dagrun_info_never_schedules(last_automated_data_interval):
    restriction = TimeRestriction(earliest=None, latest=None, catchup=True)

    assert (
        EventTriggeredTimetable([SUBSCRIPTION]).next_dagrun_info(
            last_automated_data_interval=last_automated_data_interval, restriction=restriction
        )
        is None
    )

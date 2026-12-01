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
import time_machine

from airflow._shared.timezones import timezone
from airflow.events.manager import event_manager
from airflow.listeners.listener import get_listener_manager
from airflow.listeners.types import Event

from tests_common.test_utils.db import clear_db_events
from unit.listeners import event_listener

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True)
def clean_listener_state():
    """Clear listener state after each test."""
    yield
    event_listener.clear()


@pytest.fixture(autouse=True)
def _clean_db_events():
    clear_db_events()
    yield
    clear_db_events()


def test_on_event_received_hookspec_is_registered():
    assert get_listener_manager().hook.on_event_received.has_spec()


@time_machine.travel("2026-11-19T12:00:00+00:00", tick=False)
def test_event_listener_on_event_received(session, listener_manager):
    listener_manager(event_listener)

    event = event_manager.register_event(
        source="github",
        type="pull_request.labeled",
        dedup_key="delivery-1",
        keys={"repo": "apache/airflow", "pr_number": "42"},
        payload={"pull_request": {"number": 42}},
        occurred_at=timezone.datetime(2026, 11, 19, 11, 59),
        session=session,
    ).event

    assert event_listener.received == [
        Event(
            id=event.id,
            source="github",
            type="pull_request.labeled",
            dedup_key="delivery-1",
            keys={"repo": "apache/airflow", "pr_number": "42"},
            payload={"pull_request": {"number": 42}},
            occurred_at=timezone.datetime(2026, 11, 19, 11, 59),
            received_at=timezone.datetime(2026, 11, 19, 12),
        )
    ]

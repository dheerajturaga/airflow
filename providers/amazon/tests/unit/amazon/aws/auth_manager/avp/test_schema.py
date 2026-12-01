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
from pathlib import Path

import pytest

from airflow.providers.amazon.aws.auth_manager import avp
from airflow.providers.amazon.aws.auth_manager.avp.entities import AvpEntities


@pytest.fixture(scope="module")
def schema() -> dict:
    with open(Path(avp.__file__).parent / "schema.json") as schema_file:
        return json.load(schema_file)["Airflow"]


def test_event_entity_type_is_declared(schema):
    assert AvpEntities.EVENT.value in schema["entityTypes"]


@pytest.mark.parametrize("method", ["GET", "LIST", "POST"])
def test_event_actions_apply_to_the_event_entity(schema, method):
    action = schema["actions"][f"{AvpEntities.EVENT.value}.{method}"]

    assert action["appliesTo"] == {"principalTypes": ["User"], "resourceTypes": [AvpEntities.EVENT.value]}

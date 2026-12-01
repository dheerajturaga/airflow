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
import pytest

from airflow.sdk import EventSubscription, FromRun
from airflow.sdk._shared.serialization import FORBIDDEN_XCOM_KEYS
from airflow.sdk.definitions.context import KNOWN_CONTEXT_KEYS, Context


class TestFromRun:
    def test_construction(self):
        assert FromRun("pr_number").key == "pr_number"
        assert FromRun(key="pr_number").key == "pr_number"

    @pytest.mark.parametrize("key", ["", None, 42], ids=["empty", "none", "int"])
    def test_rejects_invalid_key(self, key):
        with pytest.raises(ValueError, match="FromRun key must be a non-empty string"):
            FromRun(key)

    def test_is_frozen(self):
        from_run = FromRun("pr_number")
        with pytest.raises(attrs.exceptions.FrozenInstanceError):
            from_run.key = "sha"  # type: ignore[misc]

    def test_equality_and_hash(self):
        assert FromRun("pr_number") == FromRun("pr_number")
        assert hash(FromRun("pr_number")) == hash(FromRun("pr_number"))
        assert FromRun("pr_number") != FromRun("sha")
        assert len({FromRun("pr_number"), FromRun("pr_number"), FromRun("sha")}) == 2


class TestEventSubscription:
    def test_defaults(self):
        subscription = EventSubscription(source="github", type="pull_request.labeled")
        assert subscription.source == "github"
        assert subscription.type == "pull_request.labeled"
        assert subscription.match == {}
        assert subscription.conf == {}
        assert subscription.has_from_run() is False

    def test_positional_source_and_type(self):
        subscription = EventSubscription("github", "pull_request.labeled")
        assert (subscription.source, subscription.type) == ("github", "pull_request.labeled")

    def test_full_construction(self):
        match = {"repo": "apache/airflow", "pr_number": FromRun("pr_number")}
        conf = {"pr_number": "pull_request.number", "sha": "pull_request.head.sha"}
        subscription = EventSubscription(
            source="github", type="check_suite.completed", match=match, conf=conf
        )
        assert subscription.match == match
        assert subscription.conf == conf
        assert subscription.has_from_run() is True

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param(
                {"source": ""}, "EventSubscription source must be a non-empty string", id="empty_source"
            ),
            pytest.param(
                {"source": 1}, "EventSubscription source must be a non-empty string", id="int_source"
            ),
            pytest.param({"type": ""}, "EventSubscription type must be a non-empty string", id="empty_type"),
            pytest.param({"type": None}, "EventSubscription type must be a non-empty string", id="none_type"),
            pytest.param(
                {"source": "s" * 251},
                "EventSubscription source cannot exceed 250 characters",
                id="source_too_long",
            ),
            pytest.param(
                {"type": "t" * 251}, "EventSubscription type cannot exceed 250 characters", id="type_too_long"
            ),
            pytest.param(
                {"source": "git hub"},
                "EventSubscription source must contain only printable ASCII characters without spaces",
                id="source_with_space",
            ),
            pytest.param(
                {"source": "github\n"},
                "EventSubscription source must contain only printable ASCII characters without spaces",
                id="source_with_trailing_newline",
            ),
            pytest.param(
                {"type": "pull_request.labeled\N{ROCKET}"},
                "EventSubscription type must contain only printable ASCII characters without spaces",
                id="type_outside_the_bmp",
            ),
            pytest.param(
                {"type": "pull\x00request"},
                "EventSubscription type must contain only printable ASCII characters without spaces",
                id="type_with_nul",
            ),
            pytest.param(
                {"match": [("repo", "x")]}, "EventSubscription match must be a dict", id="match_list"
            ),
            pytest.param({"match": "repo"}, "EventSubscription match must be a dict", id="match_str"),
            pytest.param(
                {"match": {"": "x"}},
                "EventSubscription match keys must be non-empty strings",
                id="empty_match_key",
            ),
            pytest.param(
                {"match": {1: "x"}},
                "EventSubscription match keys must be non-empty strings",
                id="int_match_key",
            ),
            pytest.param(
                {"match": {"repo": 1}},
                "EventSubscription match value for 'repo' must be a string or FromRun",
                id="int_match_value",
            ),
            pytest.param(
                {"match": {"repo": None}},
                "EventSubscription match value for 'repo' must be a string or FromRun",
                id="none_match_value",
            ),
            pytest.param(
                {"match": {"repo": ["apache/airflow"]}},
                "EventSubscription match value for 'repo' must be a string or FromRun",
                id="list_match_value",
            ),
            pytest.param(
                {"conf": "pull_request.number"}, "EventSubscription conf must be a dict", id="conf_str"
            ),
            pytest.param(
                {"conf": {"": "pull_request.number"}},
                "EventSubscription conf keys must be non-empty strings",
                id="empty_conf_key",
            ),
            pytest.param(
                {"conf": {1: "pull_request.number"}},
                "EventSubscription conf keys must be non-empty strings",
                id="int_conf_key",
            ),
            pytest.param(
                {"conf": {"pr_number": ""}},
                "EventSubscription conf value for 'pr_number' must be a non-empty string",
                id="empty_conf_value",
            ),
            pytest.param(
                {"conf": {"pr_number": FromRun("pr_number")}},
                "EventSubscription conf value for 'pr_number' must be a non-empty string",
                id="from_run_conf_value",
            ),
            pytest.param(
                {"conf": {"pr_number": 1}},
                "EventSubscription conf value for 'pr_number' must be a non-empty string",
                id="int_conf_value",
            ),
        ],
    )
    def test_rejects_invalid_arguments(self, kwargs, message):
        with pytest.raises(ValueError, match=re.escape(message)):
            EventSubscription(**{"source": "github", "type": "pull_request.labeled", **kwargs})

    @pytest.mark.parametrize("name", sorted(FORBIDDEN_XCOM_KEYS))
    def test_rejects_a_conf_name_that_no_run_conf_can_hold(self, name):
        message = (
            f"EventSubscription conf contains reserved serialization keys: {name}. "
            "These keys are reserved for internal use."
        )
        with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
            EventSubscription(
                source="github",
                type="pull_request.labeled",
                conf={"pr_number": "pull_request.number", name: "pull_request.head"},
            )

    @pytest.mark.parametrize(
        ("match", "names"),
        [
            *(
                pytest.param({"repo": "apache/airflow", name: FromRun("kind")}, name, id=name)
                for name in sorted(FORBIDDEN_XCOM_KEYS)
            ),
            pytest.param({"__var": "x", "repo": "apache/airflow", "__type": "y"}, "__type, __var", id="two"),
        ],
    )
    def test_rejects_a_match_key_that_no_event_can_carry(self, match, names):
        message = (
            f"EventSubscription match contains reserved serialization keys: {names}. "
            "These keys are reserved for internal use, so no event can carry them."
        )
        with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
            EventSubscription(source="github", type="pull_request.labeled", match=match)

    @pytest.mark.parametrize(
        ("path", "names"),
        [
            *(
                pytest.param(f"pull_request.{name}.sha", name, id=name)
                for name in sorted(FORBIDDEN_XCOM_KEYS)
            ),
            pytest.param("__type", "__type", id="only_segment"),
            pytest.param("__var.head.__type", "__type, __var", id="first_and_last_segment"),
        ],
    )
    def test_rejects_a_conf_path_through_a_name_that_no_payload_can_hold(self, path, names):
        message = (
            f"EventSubscription conf value for 'sha' reads reserved serialization keys: {names}. "
            "These keys are reserved for internal use, so no event payload can hold them."
        )
        with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
            EventSubscription(
                source="github",
                type="pull_request.labeled",
                conf={"pr_number": "pull_request.number", "sha": path},
            )

    def test_accepts_source_and_type_as_long_as_their_columns(self):
        subscription = EventSubscription(source="s" * 250, type="t" * 250)
        assert (len(subscription.source), len(subscription.type)) == (250, 250)

    def test_accepts_every_printable_ascii_character_in_source_and_type(self):
        identifier = "".join(chr(code_point) for code_point in range(0x21, 0x7F))
        subscription = EventSubscription(source=identifier, type=identifier)
        assert (subscription.source, subscription.type) == (identifier, identifier)

    def test_is_frozen(self):
        subscription = EventSubscription(source="github", type="pull_request.labeled")
        with pytest.raises(attrs.exceptions.FrozenInstanceError):
            subscription.source = "gitlab"  # type: ignore[misc]

    def test_equal_subscriptions_hash_alike_regardless_of_dict_order(self):
        first = EventSubscription(
            source="github",
            type="pull_request.labeled",
            match={"repo": "apache/airflow", "label": "preview"},
            conf={"pr_number": "pull_request.number", "sha": "pull_request.head.sha"},
        )
        second = EventSubscription(
            source="github",
            type="pull_request.labeled",
            match={"label": "preview", "repo": "apache/airflow"},
            conf={"sha": "pull_request.head.sha", "pr_number": "pull_request.number"},
        )
        assert first == second
        assert hash(first) == hash(second)
        assert len({first, second}) == 1
        assert {first: "a"}[second] == "a"

    def test_hash_with_from_run_values(self):
        first = EventSubscription(
            source="github",
            type="check_suite.completed",
            match={"repo": "apache/airflow", "pr_number": FromRun("pr_number")},
        )
        second = EventSubscription(
            source="github",
            type="check_suite.completed",
            match={"pr_number": FromRun("pr_number"), "repo": "apache/airflow"},
        )
        assert first == second
        assert hash(first) == hash(second)

    @pytest.mark.parametrize(
        "other",
        [
            pytest.param(
                EventSubscription(source="gitlab", type="t", match={"k": "v"}, conf={"c": "p"}), id="source"
            ),
            pytest.param(
                EventSubscription(source="github", type="u", match={"k": "v"}, conf={"c": "p"}), id="type"
            ),
            pytest.param(
                EventSubscription(source="github", type="t", match={"k": "w"}, conf={"c": "p"}),
                id="match_value",
            ),
            pytest.param(
                EventSubscription(source="github", type="t", match={"j": "v"}, conf={"c": "p"}),
                id="match_key",
            ),
            pytest.param(
                EventSubscription(source="github", type="t", match={"k": FromRun("v")}, conf={"c": "p"}),
                id="from_run",
            ),
            pytest.param(
                EventSubscription(source="github", type="t", match={"k": "v"}, conf={"c": "q"}),
                id="conf_value",
            ),
            pytest.param(EventSubscription(source="github", type="t", match={"k": "v"}), id="no_conf"),
            pytest.param(EventSubscription(source="github", type="t", conf={"c": "p"}), id="no_match"),
        ],
    )
    def test_different_subscriptions_are_distinct(self, other):
        base = EventSubscription(source="github", type="t", match={"k": "v"}, conf={"c": "p"})
        assert base != other
        assert len({base, other}) == 2

    @pytest.mark.parametrize(
        ("match", "expected"),
        [
            pytest.param({}, False, id="empty"),
            pytest.param({"repo": "apache/airflow"}, False, id="strings_only"),
            pytest.param({"repo": "apache/airflow", "pr_number": FromRun("pr_number")}, True, id="mixed"),
            pytest.param({"pr_number": FromRun("pr_number")}, True, id="from_run_only"),
        ],
    )
    def test_has_from_run(self, match, expected):
        assert EventSubscription(source="github", type="t", match=match).has_from_run() is expected


def test_triggering_events_is_a_known_context_key():
    assert "triggering_events" in Context.__annotations__
    assert "triggering_events" in KNOWN_CONTEXT_KEYS

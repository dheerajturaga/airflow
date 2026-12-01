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

from airflow.events.matching import extract_conf, is_from_run, match_keys, read_payload_path

FROM_RUN = {"__type": "from_run", "key": "pr_number"}
PAYLOAD = {
    "action": "labeled",
    "pull_request": {
        "number": 42,
        "head": {"sha": "abc123"},
        "labels": [{"name": "preview"}, {"name": "docs"}],
    },
    "merged_at": None,
}


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(FROM_RUN, True, id="tagged_from_run"),
        pytest.param("preview", False, id="plain_string"),
        pytest.param({"__type": "asset", "key": "pr_number"}, False, id="other_tag"),
        pytest.param({"key": "pr_number"}, False, id="untagged_dict"),
        pytest.param(None, False, id="none"),
    ],
)
def test_is_from_run(value, expected):
    assert is_from_run(value) is expected


@pytest.mark.parametrize(
    ("match", "keys", "expected"),
    [
        pytest.param({}, {"repo": "apache/airflow"}, True, id="empty_match_matches_everything"),
        pytest.param({}, {}, True, id="empty_match_without_keys"),
        pytest.param(
            {"repo": "apache/airflow"}, {"repo": "apache/airflow", "pr": "42"}, True, id="extra_keys_ignored"
        ),
        pytest.param(
            {"repo": "apache/airflow", "label": "preview"},
            {"repo": "apache/airflow", "label": "preview"},
            True,
            id="all_entries_equal",
        ),
        pytest.param({"repo": "apache/airflow"}, {"repo": "apache/superset"}, False, id="different_value"),
        pytest.param({"repo": "apache/airflow"}, {}, False, id="missing_key"),
        pytest.param(
            {"repo": "apache/airflow", "label": "preview"},
            {"repo": "apache/airflow"},
            False,
            id="one_entry_missing",
        ),
        pytest.param({"pr_number": FROM_RUN}, {"pr_number": "42"}, False, id="from_run_never_matches"),
        pytest.param(
            {"repo": "apache/airflow", "pr_number": FROM_RUN},
            {"repo": "apache/airflow", "pr_number": "42"},
            False,
            id="from_run_fails_match_even_when_other_entries_equal",
        ),
    ],
)
def test_match_keys(match, keys, expected):
    assert match_keys(match, keys) is expected


@pytest.mark.parametrize(
    ("payload", "path", "expected"),
    [
        pytest.param(PAYLOAD, "action", (True, "labeled"), id="top_level"),
        pytest.param(PAYLOAD, "pull_request.number", (True, 42), id="nested"),
        pytest.param(PAYLOAD, "pull_request.head.sha", (True, "abc123"), id="deeply_nested"),
        pytest.param(PAYLOAD, "pull_request", (True, PAYLOAD["pull_request"]), id="whole_subtree"),
        pytest.param(PAYLOAD, "merged_at", (True, None), id="null_value_is_found"),
        pytest.param(PAYLOAD, "pull_request.labels.1.name", (True, "docs"), id="list_index"),
        pytest.param(PAYLOAD, "pull_request.labels.2", (False, None), id="list_index_out_of_range"),
        pytest.param(PAYLOAD, "pull_request.labels.-1", (False, None), id="negative_list_index"),
        pytest.param(
            PAYLOAD, "pull_request.labels." + "9" * 5000, (False, None), id="list_index_too_long_for_int"
        ),
        pytest.param(PAYLOAD, "pull_request.labels.name", (False, None), id="non_integer_segment_on_list"),
        pytest.param(PAYLOAD, "pull_request.title", (False, None), id="missing_key"),
        pytest.param(PAYLOAD, "action.length", (False, None), id="segment_below_scalar"),
        pytest.param([{"id": 7}], "0.id", (True, 7), id="list_at_root"),
        pytest.param({"0": "zero"}, "0", (True, "zero"), id="digit_string_is_a_mapping_key"),
        pytest.param("scalar", "field", (False, None), id="scalar_root"),
        pytest.param({"field": 1}, "", (False, None), id="empty_path"),
    ],
)
def test_read_payload_path(payload, path, expected):
    assert read_payload_path(payload, path) == expected


@pytest.mark.parametrize(
    ("mapping", "expected"),
    [
        pytest.param({}, {}, id="empty_mapping"),
        pytest.param(
            {"pr_number": "pull_request.number", "sha": "pull_request.head.sha"},
            {"pr_number": 42, "sha": "abc123"},
            id="all_paths_found",
        ),
        pytest.param(
            {"pr_number": "pull_request.number", "title": "pull_request.title"},
            {"pr_number": 42},
            id="missing_path_is_omitted",
        ),
        pytest.param({"merged_at": "merged_at"}, {"merged_at": None}, id="null_value_is_kept"),
        pytest.param(
            {"first_label": "pull_request.labels.0.name"}, {"first_label": "preview"}, id="list_index"
        ),
    ],
)
def test_extract_conf(mapping, expected):
    assert extract_conf(mapping, PAYLOAD) == expected

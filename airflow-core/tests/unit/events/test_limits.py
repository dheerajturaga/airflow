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

from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from airflow.events.limits import IDLE_BUCKET_TTL_SECONDS, MAX_TRACKED_SOURCES, SourceRateLimiter

from tests_common.test_utils.config import conf_vars

LIMIT_OPTION = ("events", "max_events_per_minute_per_source")
MONOTONIC = "airflow.events.limits.time.monotonic"


@conf_vars({LIMIT_OPTION: "3"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_try_acquire_allows_the_limit_then_rejects(mock_monotonic):
    limiter = SourceRateLimiter()

    assert [limiter.try_acquire("github") for _ in range(4)] == [True, True, True, False]


@conf_vars({LIMIT_OPTION: "1"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_sources_have_independent_buckets(mock_monotonic):
    limiter = SourceRateLimiter()

    assert limiter.try_acquire("github") is True
    assert limiter.try_acquire("dbt_cloud") is True
    assert limiter.try_acquire("github") is False


@conf_vars({LIMIT_OPTION: "60"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_tokens_refill_continuously_up_to_capacity(mock_monotonic):
    limiter = SourceRateLimiter()
    assert all(limiter.try_acquire("github") for _ in range(60))
    assert limiter.try_acquire("github") is False

    # 60 per minute refills one token per second; the unused half token is kept.
    mock_monotonic.return_value = 1_001.5
    assert [limiter.try_acquire("github") for _ in range(2)] == [True, False]

    mock_monotonic.return_value = 1_003.0
    assert [limiter.try_acquire("github") for _ in range(3)] == [True, True, False]

    # A long idle period refills to capacity, never beyond it.
    mock_monotonic.return_value = 10_000.0
    assert all(limiter.try_acquire("github") for _ in range(60))
    assert limiter.try_acquire("github") is False


@conf_vars({LIMIT_OPTION: "5"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_retry_after_seconds_is_zero_while_tokens_remain(mock_monotonic):
    limiter = SourceRateLimiter()

    assert limiter.retry_after_seconds("github") == 0
    limiter.try_acquire("github")
    assert limiter.retry_after_seconds("github") == 0


@pytest.mark.parametrize(
    ("limit", "elapsed", "expected"),
    [
        pytest.param("60", 0.0, 1, id="one_token_per_second"),
        pytest.param("6", 0.0, 10, id="one_token_per_ten_seconds"),
        pytest.param("6", 5.0, 5, id="partial_refill_shortens_the_wait"),
        pytest.param("6", 9.99, 1, id="rounded_up_to_a_whole_second"),
    ],
)
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_retry_after_seconds_until_the_next_token(mock_monotonic, limit, elapsed, expected):
    with conf_vars({LIMIT_OPTION: limit}):
        limiter = SourceRateLimiter()
        while limiter.try_acquire("github"):
            pass
        mock_monotonic.return_value = 1_000.0 + elapsed

        assert limiter.retry_after_seconds("github") == expected


@conf_vars({LIMIT_OPTION: "0"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_limit_zero_disables_the_limiter(mock_monotonic):
    limiter = SourceRateLimiter()

    assert all(limiter.try_acquire("github") for _ in range(1_000))
    assert limiter.retry_after_seconds("github") == 0


@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_limit_is_read_from_config_on_first_use(mock_monotonic):
    limiter = SourceRateLimiter()

    with conf_vars({LIMIT_OPTION: "1"}):
        assert [limiter.try_acquire("github") for _ in range(2)] == [True, False]


@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_reset_forgets_buckets_and_rereads_the_limit(mock_monotonic):
    limiter = SourceRateLimiter()
    with conf_vars({LIMIT_OPTION: "1"}):
        assert [limiter.try_acquire("github") for _ in range(2)] == [True, False]

    with conf_vars({LIMIT_OPTION: "2"}):
        assert limiter.try_acquire("github") is False
        limiter.reset()
        assert [limiter.try_acquire("github") for _ in range(3)] == [True, True, False]


@conf_vars({LIMIT_OPTION: "2"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_idle_bucket_is_evicted_and_starts_full_again(mock_monotonic):
    limiter = SourceRateLimiter()
    assert [limiter.try_acquire("github") for _ in range(3)] == [True, True, False]

    mock_monotonic.return_value = 1_000.0 + IDLE_BUCKET_TTL_SECONDS - 0.5
    assert list(limiter._buckets) == ["github"]

    mock_monotonic.return_value = 1_000.0 + IDLE_BUCKET_TTL_SECONDS
    assert list(limiter._buckets) == []
    assert [limiter.try_acquire("github") for _ in range(3)] == [True, True, False]


@conf_vars({LIMIT_OPTION: "1"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_buckets_never_exceed_their_bound(mock_monotonic):
    limiter = SourceRateLimiter()
    sources = [f"source-{index}" for index in range(MAX_TRACKED_SOURCES + 100)]

    bucket_counts = set()
    for source in sources:
        assert limiter.try_acquire(source) is True
        bucket_counts.add(len(limiter._buckets))

    assert max(bucket_counts) == MAX_TRACKED_SOURCES
    # The buckets that made room are the least recently used ones. Their sources start full again;
    # every other source is still out of tokens.
    assert limiter.try_acquire(sources[-1]) is False
    assert limiter.try_acquire(sources[100]) is False
    assert limiter.try_acquire(sources[99]) is True


@conf_vars({LIMIT_OPTION: "50"})
@mock.patch(MONOTONIC, autospec=True, return_value=1_000.0)
def test_try_acquire_is_thread_safe(mock_monotonic):
    limiter = SourceRateLimiter()

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: limiter.try_acquire("github"), range(500)))

    assert sum(results) == 50

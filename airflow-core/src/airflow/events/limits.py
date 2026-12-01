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

import math
import threading
import time

from cachetools import TTLCache

from airflow.configuration import conf

# The source is chosen by the caller, so the buckets must not grow with the sources a caller
# invents. A bucket refills completely within a minute, so forgetting one that has been idle for
# longer changes nothing for its source. Only with more than MAX_TRACKED_SOURCES sources in use at
# once is a bucket (the least recently used) forgotten early, which refills it.
MAX_TRACKED_SOURCES = 10_000
IDLE_BUCKET_TTL_SECONDS = 120.0


class SourceRateLimiter:
    """
    Per-source token bucket that bounds how many events a source may register per minute.

    The bucket of a source holds ``[events] max_events_per_minute_per_source`` tokens and
    refills continuously at that many tokens per minute; ``0`` disables the limit. The state
    lives in this process only, so every API server process enforces the limit on its own.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._limit: int | None = None
        # Maps a source to the tokens it had left after it last took one, and the time it took it.
        self._buckets: TTLCache[str, tuple[float, float]] = TTLCache(
            maxsize=MAX_TRACKED_SOURCES, ttl=IDLE_BUCKET_TTL_SECONDS, timer=time.monotonic
        )

    def reset(self) -> None:
        """Forget every bucket and read the limit from the configuration again on next use."""
        with self._lock:
            self._limit = None
            self._buckets.clear()

    def try_acquire(self, source: str) -> bool:
        """Take one token from the bucket of ``source``; return ``False`` when it is empty."""
        with self._lock:
            limit = self._get_limit()
            if limit <= 0:
                return True
            now = time.monotonic()
            tokens = self._compute_tokens(source, limit, now)
            if tokens < 1.0:
                return False
            self._buckets[source] = (tokens - 1.0, now)
            return True

    def retry_after_seconds(self, source: str) -> int:
        """Return the whole seconds until ``source`` has a token again, ``0`` when it already has one."""
        with self._lock:
            limit = self._get_limit()
            if limit <= 0:
                return 0
            tokens = self._compute_tokens(source, limit, time.monotonic())
            if tokens >= 1.0:
                return 0
            return math.ceil((1.0 - tokens) * 60.0 / limit)

    def _get_limit(self) -> int:
        if self._limit is None:
            self._limit = conf.getint("events", "max_events_per_minute_per_source")
        return self._limit

    def _compute_tokens(self, source: str, limit: int, now: float) -> float:
        """Return the tokens ``source`` holds at ``now``; a source without a bucket holds a full one."""
        tokens, refilled_at = self._buckets.get(source, (float(limit), now))
        return min(float(limit), tokens + (now - refilled_at) * limit / 60.0)


source_rate_limiter = SourceRateLimiter()

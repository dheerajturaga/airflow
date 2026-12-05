/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
import { describe, expect, it } from "vitest";

import { useEventServiceGetEventWaitsKey, useGridServiceGetDagStructureKey } from "openapi/queries";

import { gridQueryKeys, tiPerAttemptQueryKeys } from "./gridViewQueryKeys";

describe("gridQueryKeys", () => {
  it("includes the Dag structure key so structure refreshes on invalidation instead of polling", () => {
    const keys = gridQueryKeys("dag_1");

    expect(keys.some((key) => key[0] === useGridServiceGetDagStructureKey)).toBe(true);
  });

  it("scopes every key to the given dagId", () => {
    const keys = gridQueryKeys("dag_1");

    keys.forEach((key) => {
      expect(key[1]).toMatchObject({ dagId: "dag_1" });
    });
  });
});

describe("tiPerAttemptQueryKeys", () => {
  // Marking a waiting task instance keeps its id, so only an invalidation makes its wait panel read again.
  it("includes the event wait key so a change to a task instance refreshes what it waited for", () => {
    expect(tiPerAttemptQueryKeys.some((key) => key[0] === useEventServiceGetEventWaitsKey)).toBe(true);
  });
});

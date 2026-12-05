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
import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { $TaskInstanceStateCount } from "openapi/requests/schemas.gen";
import type { TaskInstanceStateCount } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { TaskInstanceMetrics } from "./TaskInstanceMetrics";

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("TaskInstanceMetrics", () => {
  it("shows a section for every state the API counts task instances in", () => {
    const states = $TaskInstanceStateCount.required;
    const counts = Object.fromEntries(states.map((state) => [state, 1])) as TaskInstanceStateCount;

    render(
      <TaskInstanceMetrics
        countsAreLowerBounds={false}
        startDate="2026-10-01T00:00:00Z"
        taskInstanceStates={counts}
      />,
      { wrapper: Wrapper },
    );

    expect(states.filter((state) => screen.queryByText(`states.${state}`) === null)).toEqual([]);
  });
});

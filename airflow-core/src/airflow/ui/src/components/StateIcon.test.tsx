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
import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { $TaskInstanceState } from "openapi/requests/schemas.gen";

import { StateIcon } from "./StateIcon";

describe("StateIcon", () => {
  it("gives every task instance state an icon of its own", () => {
    const icons = [undefined, ...$TaskInstanceState.enum].map(
      (state) => render(<StateIcon state={state} />).container.innerHTML,
    );

    expect(new Set(icons).size).toBe(icons.length);
  });
});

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
import { Text, VStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiCalendar, FiZap } from "react-icons/fi";

import { useEventServiceGetDagEventSubscriptions } from "openapi/queries";
import type { EventSubscriptionResponse } from "openapi/requests/types.gen";

import { Tooltip } from "src/system-components";

import type { ExpressionType } from "src/components/AssetExpression";

import { AssetSchedule } from "./AssetSchedule";

// Mirrors AssetTriggeredTimetable.summary on the server. It is a fixed literal sent as-is,
// so it must be compared literally rather than through a translated string.
const ASSET_TIMETABLE_SUMMARY = "Asset";
// EventTriggeredTimetable.summary, a fixed literal in the same way.
const EVENT_TIMETABLE_SUMMARY = "Event";

type Props = {
  readonly assetExpression: ExpressionType | null | undefined;
  readonly dagId: string;
  readonly timetableDescription?: string | null;
  readonly timetablePartitioned: boolean | null;
  readonly timetableSummary: string | null;
};

const formatSubscription = ({ match, source, type }: EventSubscriptionResponse) => {
  const conditions = Object.entries(match).map(
    ([key, value]) => `${key}=${typeof value === "string" ? value : JSON.stringify(value)}`,
  );

  return conditions.length === 0 ? `${source} / ${type}` : `${source} / ${type} (${conditions.join(", ")})`;
};

/**
 * The events a Dag is scheduled on. It is the content of a lazily mounted tooltip, so a list of Dags
 * asks for no subscriptions until one of them is hovered.
 */
const EventSubscriptions = ({
  dagId,
  timetableDescription,
}: Pick<Props, "dagId" | "timetableDescription">) => {
  const { t: translate } = useTranslation("components");
  const { data } = useEventServiceGetDagEventSubscriptions({ dagId });
  // The endpoint returns every kind of subscription of the Dag; only these start runs.
  const subscriptions = (data?.event_subscriptions ?? []).filter(({ kind }) => kind === "schedule");
  // Only the first page is asked for, so a Dag scheduled on more subscriptions says how many are left out.
  const hiddenCount = (data?.total_entries ?? 0) - (data?.event_subscriptions.length ?? 0);

  return (
    <VStack align="start" gap={1}>
      <Text>{timetableDescription}</Text>
      {subscriptions.map((subscription) => (
        <Text key={subscription.id}>{formatSubscription(subscription)}</Text>
      ))}
      {hiddenCount > 0 ? <Text>{translate("limitedList", { count: hiddenCount })}</Text> : undefined}
    </VStack>
  );
};

export const Schedule = ({
  assetExpression,
  dagId,
  timetableDescription,
  timetablePartitioned,
  timetableSummary,
}: Props) =>
  Boolean(timetableSummary) ? (
    Boolean(assetExpression) || timetableSummary === ASSET_TIMETABLE_SUMMARY ? (
      <AssetSchedule
        assetExpression={assetExpression}
        dagId={dagId}
        timetablePartitioned={timetablePartitioned}
        timetableSummary={timetableSummary}
      />
    ) : timetableSummary === EVENT_TIMETABLE_SUMMARY ? (
      <Tooltip
        content={<EventSubscriptions dagId={dagId} timetableDescription={timetableDescription} />}
        lazyMount
        portalled
        unmountOnExit
      >
        <Text fontSize="sm">
          <FiZap style={{ display: "inline" }} /> {timetableSummary}
        </Text>
      </Tooltip>
    ) : (
      <Tooltip content={timetableDescription} portalled>
        <Text fontSize="sm">
          <FiCalendar style={{ display: "inline" }} /> {timetableSummary}
        </Text>
      </Tooltip>
    )
  ) : undefined;

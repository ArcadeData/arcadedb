/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.ContinuousAggregate;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

public class FetchFromSchemaContinuousAggregatesStep extends AbstractFetchFromSchemaListStep {

  public FetchFromSchemaContinuousAggregatesStep(final CommandContext context) {
    super(context);
  }

  @Override
  protected void fetchListing(final CommandContext context) {
    final DatabaseInternal database = context.getDatabase();
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    // asked once for the whole listing: a user who reads every type is given every query
    final boolean readsEveryType = SecurityHelper.canReadEveryType(database, user);
    final ContinuousAggregate[] aggregates = database.getSchema().getContinuousAggregates();

    final List<ContinuousAggregate> ordered = Arrays.stream(aggregates)
        .sorted(Comparator.comparing(ContinuousAggregate::getName, String::compareToIgnoreCase))
        .collect(Collectors.toList());

    for (final ContinuousAggregate ca : ordered) {
      // An aggregate is listed to a user who may read its backing type, as schema:types lists that type
      if (!SecurityHelper.canAccessType(user, ca.getBackingType(), SecurityDatabaseUser.ACCESS.READ_RECORD))
        continue;

      final ResultInternal r = new ResultInternal(database);
      result.add(r);

      r.setProperty("name", ca.getName());
      if (readsEveryType || SecurityHelper.canReadQuery(database, user, ca.getQuery()))
        r.setProperty("query", ca.getQuery());
      r.setProperty("backingType", ca.getBackingType().getName());
      if (SecurityHelper.canAccessType(user, database.getSchema().getTypeOrNull(ca.getSourceTypeName()),
          SecurityDatabaseUser.ACCESS.READ_RECORD))
        r.setProperty("sourceType", ca.getSourceTypeName());
      r.setProperty("bucketIntervalMs", ca.getBucketIntervalMs());
      r.setProperty("bucketColumn", ca.getBucketColumn());
      r.setProperty("timestampColumn", ca.getTimestampColumn());
      r.setProperty("watermarkTs", ca.getWatermarkTs());
      // #8152: 0 alone cannot say whether the aggregate has ever been refreshed or is anchored at the epoch.
      r.setProperty("watermarkSet", ca.isWatermarkSet());
      r.setProperty("lastRefreshTime", ca.getLastRefreshTime());
      r.setProperty("status", ca.getStatus());

      // Runtime metrics
      r.setProperty("refreshCount", ca.getRefreshCount());
      r.setProperty("refreshTotalTimeMs", ca.getRefreshTotalTimeMs());
      r.setProperty("refreshMinTimeMs", ca.getRefreshMinTimeMs());
      r.setProperty("refreshMaxTimeMs", ca.getRefreshMaxTimeMs());
      final long count = ca.getRefreshCount();
      r.setProperty("refreshAvgTimeMs", count > 0 ? ca.getRefreshTotalTimeMs() / count : 0L);
      r.setProperty("errorCount", ca.getErrorCount());
      r.setProperty("lastRefreshDurationMs", ca.getLastRefreshDurationMs());

      context.setVariable("current", r);
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FETCH DATABASE METADATA CONTINUOUS AGGREGATES";
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";
    return result;
  }
}

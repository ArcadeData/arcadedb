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
package com.arcadedb.server.http;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.serializer.json.JSONHeapEstimator;
import com.arcadedb.utility.FileUtils;

/**
 * Reserves from the heap budget of {@code arcadedb.queryMaxHeapRAM} what the parsed form of a large JSON text of a request takes,
 * before it is parsed. A text of up to {@link #UNCOUNTED_CHARS} characters pays nothing.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class JsonHeapReservation {
  public static final int UNCOUNTED_CHARS = 1024 * 1024;

  private JsonHeapReservation() {
  }

  /**
   * @return the tracker holding the reservation, to close when the parsed form is no longer used, or {@code null} when the text
   *     is too small to be counted
   *
   * @throws QueryHeapBudgetExceededException when what else is running leaves no room for it now
   * @throws RequestBodyTooLargeException                            when it does not fit the budget even alone
   */
  public static QueryHeapTracker reserve(final String json) {
    if (json.length() <= UNCOUNTED_CHARS || !QueryHeapBudget.isEnabled())
      return null;
    final QueryHeapTracker tracker = new QueryHeapTracker();
    charge(tracker, JSONHeapEstimator.estimateBytes(json));
    return tracker;
  }

  /**
   * Charges {@code tracker} with {@code bytes} of a parsed JSON text, nothing when the budget is disabled.
   *
   * @throws QueryHeapBudgetExceededException when what else is running leaves no room for it now
   * @throws RequestBodyTooLargeException                            when the tracker would hold more than the whole budget
   */
  public static void charge(final QueryHeapTracker tracker, final long bytes) {
    try {
      tracker.charge(bytes, "JSON request body");
    } catch (final HeapLimitExceededException e) {
      final long limit = QueryHeapBudget.getLimitBytes();
      throw new RequestBodyTooLargeException(
          "The JSON request needs more heap once parsed than the budget of " + FileUtils.getSizeAsString(limit)
              + ". Split the request or raise '" + GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey() + "'", limit,
          GlobalConfiguration.QUERY_MAX_HEAP_RAM);
    }
  }
}

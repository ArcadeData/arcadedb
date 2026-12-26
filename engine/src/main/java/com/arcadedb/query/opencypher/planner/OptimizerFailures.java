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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;

import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * JVM-wide record of the exceptions the openCypher optimizer threw (issue #15585). The query is answered all the same, by the step
 * pipeline, so without this record an optimizer bug is only ever seen as a slow query.
 * <p>
 * Every failure is counted, at most one a minute is a WARNING and the others are logged at FINE: a query that fails fails on every
 * execution, since no plan is cached.
 */
public final class OptimizerFailures {
  private static final long WARN_THROTTLE_INTERVAL_MS = 60_000L;
  private static final int  MAX_QUERY_LENGTH          = 500;

  private static final AtomicLong COUNT        = new AtomicLong();
  // 0 and not Long.MIN_VALUE: the subtraction below would overflow and suppress the first warning
  private static final AtomicLong LAST_WARN_MS = new AtomicLong();

  private OptimizerFailures() {
  }

  /**
   * @param failure   what the optimizer threw
   * @param queryText the query, or its plan cache key, null when the caller has none. Parameters are not to be passed
   */
  public static void record(final Exception failure, final String queryText) {
    final long count = COUNT.incrementAndGet();
    final long now = System.currentTimeMillis();
    final long last = LAST_WARN_MS.get();
    final boolean warn = now - last > WARN_THROTTLE_INTERVAL_MS && LAST_WARN_MS.compareAndSet(last, now);
    LogManager.instance().log(OptimizerFailures.class, warn ? Level.WARNING : Level.FINE,
        "The openCypher optimizer failed with %s: the query runs without it, possibly slower (%d failures since startup). Query: %s",
        failure, failure.getClass().getSimpleName(), count, printable(queryText));
  }

  /** @return how many times the optimizer failed since the JVM started */
  public static long getCount() {
    return COUNT.get();
  }

  static void resetThrottleForTest() {
    LAST_WARN_MS.set(0L);
  }

  /**
   * The query without the prefix the plan cache key of a conditional branch starts with, on one line, cut to a length a log line
   * can carry. A NUL inside a string literal is legal, so only a leading prefix is removed and any other NUL is escaped, like the
   * line breaks that would otherwise start what reads as another log record.
   */
  private static String printable(final String queryText) {
    if (queryText == null)
      return "(query text not available)";
    String query = queryText;
    if (query.startsWith(OpenCypherQueryEngine.WHEN_BRANCH_KEY_PREFIX))
      query = query.substring(query.indexOf('\u0000', OpenCypherQueryEngine.WHEN_BRANCH_KEY_PREFIX.length()) + 1);
    else if (query.startsWith(OpenCypherQueryEngine.ELSE_BRANCH_KEY_PREFIX))
      query = query.substring(OpenCypherQueryEngine.ELSE_BRANCH_KEY_PREFIX.length());
    query = query.replace("\u0000", "\\u0000").replace("\r", "\\r").replace("\n", "\\n");
    return query.length() > MAX_QUERY_LENGTH ? query.substring(0, MAX_QUERY_LENGTH) + "..." : query;
  }
}

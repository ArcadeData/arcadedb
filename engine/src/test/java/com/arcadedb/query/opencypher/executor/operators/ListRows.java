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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/** A leaf of a test plan that hands out fixed rows, and counts how often it is executed and how many rows are pulled from it. */
final class ListRows extends AbstractPhysicalOperator {
  private final List<Result> rows;
  int executions;
  int pulled;
  /** The most rows of one execution the consumer knew of: a hasNext() answered true counts the row it announces, as next() does. */
  int asked;

  ListRows(final double estimatedCost, final List<Map<String, Object>> values) {
    super(estimatedCost, values.size());
    this.rows = new ArrayList<>(values.size());
    for (final Map<String, Object> value : values)
      rows.add(new ResultInternal(value));
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    ++executions;
    return new ResultSet() {
      private int next = 0;

      @Override
      public boolean hasNext() {
        if (next >= rows.size())
          return false;
        asked = Math.max(asked, next + 1);
        return true;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        ++pulled;
        return rows.get(next++);
      }

      @Override
      public void close() {
        next = rows.size();
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "ListRows";
  }
}

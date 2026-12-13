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
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * The plan of a MATCH that cannot produce a row by what it says, whatever the graph holds: a conjunct of its WHERE no row can satisfy
 * ({@code WHERE false}, issue #15432). No scan, expansion or join is built beneath it, and none of the subquery expressions of the
 * patterns is ever evaluated: the operator answers no row without reading anything.
 * <p>
 * It still refuses the user who may not read a label of the pattern, as the scan it replaces would have when it opened the type, so the
 * statement does not answer an empty result where the same statement without the constant would have been refused.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class NoRowsOperator extends AbstractPhysicalOperator {
  private final String       reason;
  private final List<String> labels;

  /**
   * @param reason what makes the pattern unsatisfiable, for EXPLAIN
   * @param labels the labels of the pattern, which the user running the statement must be allowed to read
   */
  public NoRowsOperator(final String reason, final List<String> labels) {
    super(0, 0);
    this.reason = reason;
    this.labels = labels;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    for (final String label : labels)
      requireReadable(context, label);
    return new IteratorResultSet(Collections.emptyIterator());
  }

  @Override
  public String getOperatorType() {
    return "NoRows";
  }

  @Override
  public String explain(final int depth) {
    return getIndent(depth) + "+ NoRows [reason=" + reason + ", cost=" + String.format(Locale.US, "%.2f", estimatedCost) + ", rows="
        + estimatedCardinality + "]\n";
  }
}

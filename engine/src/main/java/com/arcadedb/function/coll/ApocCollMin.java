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
package com.arcadedb.function.coll;

import com.arcadedb.query.opencypher.ast.ComparisonExpression;

/**
 * apoc.coll.min(list), as APOC answers it (issue #13815): an element replaces the minimum found so far only when Cypher's {@code
 * <} is true, so a value that cannot be compared with it (one of another type, NaN, a duration) does not and the first one found
 * is kept. ArcadeDB's own {@code coll.min} ranks the types as {@code ORDER BY} does and keeps doing so.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class ApocCollMin extends CollMin {
  // Shared: it carries no operand, and its memos are immutable snapshots behind a volatile
  private static final ComparisonExpression LESS_THAN = ComparisonExpression.valueComparator(ComparisonExpression.Operator.LESS_THAN);

  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  protected boolean replaces(final Object item, final Object min) {
    return Boolean.TRUE.equals(LESS_THAN.evaluateWithValues(item, min));
  }
}

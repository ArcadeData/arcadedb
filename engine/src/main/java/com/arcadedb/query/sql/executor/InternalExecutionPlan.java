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

import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.util.List;

/**
 * Created by luigidellaquila on 06/07/16.
 */
@ExcludeFromJacocoGeneratedReport
public interface InternalExecutionPlan extends ExecutionPlan {

  String JAVA_TYPE = "javaType";

  default void close() {
    // NO ACTION
  }

  /**
   * if the execution can still return N elements, then the result will contain them all. If the execution contains less than N
   * elements, then the result will contain them all, next result(s) will contain zero elements
   *
   * @param n
   *
   * @return
   */
  ResultSet fetchNext(int n);

  void reset(CommandContext context);

  default long getCost() {
    return -1;
  }

  default InternalExecutionPlan copy(final CommandContext context) {
    throw new UnsupportedOperationException();
  }

  boolean canBeCached();

  /**
   * Whether this plan, taken from the execution plan cache, still answers its statement. A plan is cached on the schema it was
   * planned against, and a DDL clears the cache; a plan that also rests on what the database held at planning time answers no
   * once that has changed, and the statement is planned again (issue #14905).
   */
  default boolean isStillValid(final CommandContext context) {
    return true;
  }

  /**
   * Hands the plan the rows the caller of its statement reads at most (see {@link com.arcadedb.query.ResultRowCapScope}, issue
   * #12016), before the first row is pulled. The steps the planner marked stop at it; the plan is not changed in any other way, so a
   * plan taken from the cache serves a caller with a cap and one without.
   *
   * @param rowCap the rows the caller reads after the SKIP of the statement, positive
   */
  default void applyRowCap(final int rowCap) {
    // NO ACTION: A PLAN THAT HOLDS NO ROWS BY ITSELF HAS NOTHING TO BOUND
  }

  /** The facets of a {@code SELECT ... FACETS} plan (see {@link ResultSet#getFacets()}), null for any other plan. */
  default FacetResults getFacets() {
    return null;
  }

  default String getStatement() {
    return null;
  }

  default void setStatements(final List<Statement> stm) {
    // NO ACTIONS
  }
}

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
package com.arcadedb.function.cypher;

import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.SQLFunction;

/**
 * The bridge of the openCypher aggregations that reach a SQL function over one numeric operand: {@code sum()},
 * {@code stdev()} / {@code stdev_samp()} and {@code stdevp()} / {@code stdev_pop()}.
 * <p>
 * The SQL functions add the elements of a multi-valued operand (a collection, an array, the values of a map), which is a SQL
 * feature for multi-valued fields. In openCypher a LIST or a MAP is one value outside the domain of these aggregations: Neo4j
 * raises a type error ("SUM(..) can only handle numerical values, duration, or null."), as this engine's {@code avg()} does,
 * so {@code UNWIND [1, [1, 2], 2] AS v RETURN sum(v)} must not answer 6 (issue #13516). The explicit {@code sql.sum()} keeps
 * the SQL rule: it is not routed here.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class CypherNumericAggregateBridge extends SQLFunctionBridge {
  private final String domain;

  /**
   * @param domain the accepted input domain, phrased for the error message (for example "an INTEGER or a FLOAT")
   */
  public CypherNumericAggregateBridge(final SQLFunction sqlFunction, final String cypherFunctionName, final String domain) {
    super(sqlFunction, cypherFunctionName);
    this.domain = domain;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    // EXACTLY THE VALUES THE SQL FUNCTION WOULD EXPAND (COLLECTION, MAP, ARRAY INCLUDING A VECTOR OR A BINARY, ITERABLE)
    if (args.length == 1 && MultiValue.isMultiValue(args[0]))
      throw new TypeMismatchException(
          "Type mismatch: " + getName() + "() expects " + domain + " argument but got " + CypherFunctionHelper.cypherTypeName(args[0]));
    return super.execute(args, context);
  }
}

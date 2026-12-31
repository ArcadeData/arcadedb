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
package com.arcadedb.function.convert;

import com.arcadedb.database.Document;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;

import java.util.List;
import java.util.Map;

/**
 * toString() function - converts a value to a string.
 */
public class ToStringFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "toString";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;
    if (args[0] instanceof String || args[0] instanceof Number || args[0] instanceof Boolean)
      return args[0].toString();
    // Temporal types, in Neo4j's text: seconds always printed, no trailing zeros in the fraction (issue #11912). A
    // native temporal (a java.time value, a java.util.Date or Calendar: a Bolt or Java API parameter) prints as the Cypher
    // temporal it stands for, not as Java's own text.
    final Object value = TemporalUtil.isNativeTemporal(args[0]) ? TemporalUtil.fromCoreJavaType(args[0]) : args[0];
    if (value instanceof CypherTemporalValue temporal)
      return TemporalUtil.toCypherString(temporal);
    // A point is a map at runtime: ArcadeDB has no dedicated geometry type yet (issue #4870), so point() builds a
    // map of coordinate keys. Neo4j renders a point as the point literal, and toString() must do the same instead of
    // refusing the value (issue #12397). A map that is not a point is still refused, as it is in Neo4j.
    if (args[0] instanceof Map<?, ?> map) {
      if (CypherValues.isPointShaped(map))
        return CypherPointFunction.renderPoint(map);
      throw new TypeMismatchException("TypeError: InvalidArgumentValue - toString() cannot convert Map");
    }
    // Unsupported types: List, Node, Relationship, Path. This is a client-side type error (the
    // query passes the wrong value type to a scalar function), classified by the openCypher TCK as a
    // runtime TypeError/InvalidArgumentValue. Throw a TypeMismatchException so every protocol reports it as a client error
    // (HTTP 400, Neo4j's Statement.TypeError over Bolt, issue #13726) with the descriptive message, not a 500 transaction-commit
    // failure. See issue #5203. A list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array, a LIST all the
    // same: it used to answer the Java identity string "[J@..." (issue #11582). A byte[] (BINARY) has no string form
    // either and used to answer "[B@..." (issue #12780).
    if (args[0] instanceof List || MultiValue.isSequenceArray(args[0]) || args[0] instanceof byte[]
        || args[0] instanceof Vertex || args[0] instanceof Edge
        || args[0] instanceof Document || args[0] instanceof TraversalPath)
      throw new TypeMismatchException("TypeError: InvalidArgumentValue - toString() cannot convert " + args[0].getClass().getSimpleName());
    return args[0].toString();
  }
}

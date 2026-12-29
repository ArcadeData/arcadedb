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
package com.arcadedb.function.sql.graph;

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.function.sql.SQLFunctionConfigurableAbstract;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * Converts a Cypher-style numeric id (the value returned by the OpenCypher {@code id()} function and the SQL {@code .asCypherRID()} method) back into a native
 * {@link RID}, so it can be used as the target of a SQL {@code SELECT}/{@code UPDATE}/{@code DELETE} and resolved to the record in O(1) (e.g.
 * {@code SELECT FROM cypherRID(:id)}). It is the inverse of {@code .asCypherRID()} and shares its configurable bit split
 * ({@code arcadedb.opencypher.idBucketBits}).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionCypherRID extends SQLFunctionConfigurableAbstract {
  public static final String NAME = "cypherrid";

  public SQLFunctionCypherRID() {
    super(NAME);
  }

  /** The declared arity is the contract the parse-time gate enforces (issue #11927): it used to be checked only inside execute(). */
  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    final Object value = params[0];
    if (value == null)
      return null;

    final long encoded;
    if (value instanceof Number number)
      // issue #10850: a Cypher id is a whole number - longValue() read 1.9 as the id 1
      encoded = requireWholeLongArgument(NAME, number, "cypherId");
    else {
      try {
        encoded = Long.parseLong(value.toString());
      } catch (final NumberFormatException e) {
        throw new TypeMismatchException(NAME + "() requires a numeric Cypher id, but got: " + value);
      }
    }

    if (!IdFunction.isRecordId(context.getDatabase(), encoded))
      throw new InvalidArgumentException(NAME + "() received a negative id (" + encoded
          + "): the only negative Cypher ids are the ones of the records of a linked database, and this is not one of them");

    return IdFunction.decodeLongToRid(context.getDatabase(), encoded);
  }

  @Override
  public String getSyntax() {
    return "cypherRID(<cypherId>)";
  }
}

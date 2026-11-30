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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.List;

/**
 * Returns the number of dimensions in a vector.
 * Useful for validating vector dimensionality and compatibility.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorDimension extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.dimension";

  public SQLFunctionVectorDimension() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    final Object vector = params[0];

    return switch (vector) {
      // Issue #3099: a NULL argument returns 0, consistent with .size()/.length() on a null collection,
      // instead of throwing.
      case null -> 0;
      case float[] floatArray -> floatArray.length;
      // The shapes the HTTP handler gives a JSON array (double[] for [0.1, 0.2], long[] for [1, 2]) and the other primitive arrays that
      // VectorUtils.toFloatArray reads, so every vector.* function takes the same arguments
      case double[] doubleArray -> doubleArray.length;
      case long[] longArray -> longArray.length;
      case int[] intArray -> intArray.length;
      case short[] shortArray -> shortArray.length;
      case Object[] objArray -> objArray.length;
      case List<?> list -> list.size();
      // A vector.toString() image ('[1.0, 2.0]', '1.0 2.0', ...) is parsed by VectorUtils.toFloatArray for every other vector.* function,
      // so its dimension is the one that parse reads
      case String string -> VectorUtils.toFloatArray(string).length;
      default ->
          throw new CommandSQLParsingException("Vector must be an array or list, found: " + vector.getClass().getSimpleName());
    };
  }

  public String getSyntax() {
    return NAME + "(<vector>)";
  }
}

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
package com.arcadedb.query.sql.method.collection;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.SQLMethod;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.query.sql.method.DefaultSQLMethodFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Transform the element in a collections or map.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodTransform extends AbstractSQLMethod {

  public static final  String   NAME       = "transform";
  private static final Object[] EMPTY_ARGS = new Object[] {};

  public SQLMethodTransform() {
    super(NAME, 0, -1);
  }

  @Override
  public String getSyntax() {
    return "transform()";
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context,
      final Object[] params) {
    if (params == null || params.length == 0)
      return null;

    // THE METHODS ARE RESOLVED AND VALIDATED BEFORE THE RECEIVER IS LOOKED AT, AS A DIRECT CALL IS (MethodCall): A MISTAKE IN THE
    // CALL IS REFUSED WHATEVER THE ROW HOLDS, NOT ONLY ON THE ROWS WHERE THE VALUE IS NOT NULL (ISSUE #14646)
    final DefaultSQLMethodFactory methodFactory = ((SQLQueryEngine) context.getDatabase()
        .getQueryEngine("SQL")).getMethodFactory();
    final List<SQLMethod> transformers = new ArrayList<>(params.length);
    for (final Object o : params) {
      if (o == null)
        throw new CommandSQLParsingException("Null argument in arguments for transform() method");
      final SQLMethod method = methodFactory.createMethod(o.toString());
      // EACH METHOD RUNS WITH NO ARGUMENTS: ONE THAT NEEDS AN ARGUMENT IS REFUSED AS A DIRECT CALL IS, NOT LEFT TO READ params[0]
      method.checkArity(EMPTY_ARGS);
      transformers.add(method);
    }

    if (value == null)
      return null;

    if (value instanceof Set set) {
      final Set<Object> newSet = new HashSet<>(set.size());
      for (final Object o : set) {
        Object transformed = o;

        for (final SQLMethod m : transformers)
          transformed = m.execute(transformed, null, context, EMPTY_ARGS);

        newSet.add(transformed);
      }
      return newSet;
    }

    // A LIST, AN ARRAY OR ANY OTHER COLLECTION (ISSUE #7027): SCALARS STAY AN IDENTITY
    final List<Object> list = listReceiverOrNull(value);
    if (list != null) {
      final List<Object> newList = new ArrayList<>(list.size());
      for (final Object o : list) {
        Object transformed = o;

        for (final SQLMethod m : transformers)
          transformed = m.execute(transformed, null, context, EMPTY_ARGS);

        newList.add(transformed);
      }
      return newList;
    }

    return value;
  }
}

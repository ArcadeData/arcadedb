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
package com.arcadedb.query.opencypher.procedures.schema;

import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Procedure: schema.properties.distinct(label, key) (APOC's {@code apoc.schema.properties.distinct}): the distinct values the range
 * index over {@code label.key} holds, in the order of the index, as one list in the column {@code value}. As in APOC the answer is read
 * from the index: a label or key with no single-property range index answers an empty list. neo4j-graphrag's enhanced schema lists
 * the values of a string property this way once {@code schema.nodes} told it the index has few of them.
 */
public class SchemaPropertiesDistinct implements CypherProcedure {
  public static final String NAME = "schema.properties.distinct";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Returns the distinct values of a property, read from the range index over it";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    if (args[0] == null || args[1] == null)
      throw new IllegalArgumentException(getName() + "(): label and key must not be null");
    final String label = args[0].toString();
    final String key = args[1].toString();

    final Set<Object> values = new LinkedHashSet<>();
    final var database = (com.arcadedb.database.DatabaseInternal) context.getDatabase();
    final DocumentType type = SecurityHelper.readableTypes(database).stream().filter(t -> t.getName().equals(label)).findFirst()
        .orElse(null);
    if (type != null)
      for (final TypeIndex index : type.getAllIndexes(false)) {
        if (index.getType() != Schema.INDEX_TYPE.LSM_TREE || index.getPropertyNames().size() != 1
            || !index.getPropertyNames().getFirst().equals(key))
          continue;
        final IndexCursor cursor = index.iterator(true);
        while (cursor.hasNext()) {
          cursor.next();
          for (final Object k : cursor.getKeys())
            values.add(k);
        }
        break;
      }

    final ResultInternal row = new ResultInternal();
    row.setProperty("value", new ArrayList<>(values));
    return Stream.of(row);
  }
}

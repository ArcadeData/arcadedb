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

import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalVertexType;

import java.util.NoSuchElementException;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class CreateRecordStep extends AbstractExecutionStep {
  private       int    created = 0;
  private final int    total;
  private final String typeName;

  public CreateRecordStep(final String typeName, final CommandContext context, final int total) {
    super(context);

    if (typeName == null || typeName.isEmpty())
      throw new CommandSQLParsingException("Record type is not specified");

    this.typeName = typeName;
    this.total = total;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    if (total == 0)
      // NOTHING TO CREATE (AN EMPTY CONTENT ARRAY, ISSUE #14546): THE TARGET IS STILL CHECKED, SO AN EMPTY INSERT INTO A MISSING
      // TYPE OR AN EDGE TYPE FAILS AS A NON-EMPTY ONE DOES INSTEAD OF SUCCEEDING SILENTLY
      checkTargetType(context);

    return new ResultSet() {
      int locallyCreated = 0;

      @Override
      public boolean hasNext() {
        if (locallyCreated >= nRecords) {
          return false;
        }
        return created < total;
      }

      @Override
      public Result next() {
        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        try {
          if (!hasNext()) {
            throw new NoSuchElementException();
          }
          created++;
          locallyCreated++;

          final DocumentType type = checkTargetType(context);

          final MutableDocument instance;
          if (type instanceof LocalVertexType)
            instance = context.getDatabase().newVertex(typeName);
          else
            instance = context.getDatabase().newDocument(typeName);

          return new UpdatableResult(instance);
        } finally {
          if (context.isProfiling()) {
            cost += System.nanoTime() - begin;
          }
        }
      }

    };
  }

  /**
   * @return the target type, which must exist ({@code SchemaException} otherwise) and must not be an edge
   * type: an edge is created with CREATE EDGE, between two vertices
   */
  private DocumentType checkTargetType(final CommandContext context) {
    final DocumentType type = context.getDatabase().getSchema().getType(typeName);
    if (type instanceof LocalEdgeType)
      throw new IllegalArgumentException("Cannot instantiate an edge");
    return type;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ CREATE EMPTY RECORDS");
    if (context.isProfiling()) {
      result.append(" (").append(getCostFormatted()).append(")");
    }
    result.append("\n");
    result.append(spaces);
    if (total == 1) {
      result.append("  1 record");
    } else {
      result.append("  ").append(total).append(" record");
    }
    return result.toString();
  }

}

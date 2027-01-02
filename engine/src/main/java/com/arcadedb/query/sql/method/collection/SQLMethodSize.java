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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.graph.CSRVertexIterable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.security.SecurityHelper;

/**
 * @author Johann Sorel (Geomatys)
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodSize extends AbstractSQLMethod {

  public static final String NAME = "size";

  public SQLMethodSize() {
    super(NAME);
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context,
      final Object[] params) {

    final int size;
    if (value != null) {
      switch (value) {
      case CSRVertexIterable csr -> size = csr.size(); // O(1) via CSR array length
      case Result result -> size = result.getRecord().isPresent() ? sizeOf(result.getRecord().get()) : -1;
      case Identifiable rid -> {
        int s = 0;
        try {
          final Record record = rid.getRecord(true);
          if (record != null)
            s = sizeOf(record);
        } catch (final Exception e) {
          // NO DATABASE CONTEXT AVAILABLE
        }
        size = s;
      }
      // Unicode characters, as length() counts them, not UTF-16 code units (issue #10378)
      case String s -> size = CypherFunctionHelper.codePointLength(s);
      default -> size = MultiValue.getSize(value);
      }

    } else {
      size = 0;
    }

    return size;
  }

  /**
   * The stored length of a record whose content is whole. A masked record answers the count of the properties the user can read:
   * its stored length would tell how long a hidden value is.
   */
  private static int sizeOf(final Record record) {
    return SecurityHelper.isMasked(record) ? ((Document) record).getPropertyNames().size() : record.size();
  }
}

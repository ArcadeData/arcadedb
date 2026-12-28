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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.Map;

public class DropContinuousAggregateStatement extends DDLStatement {
  public Identifier name;
  public boolean ifExists = false;

  public DropContinuousAggregateStatement() {
  }

  /**
   * Batchable into a DDL script's bulk schema scope (issue #6990). Dropping a continuous aggregate unregisters it and drops its backing type; nothing is re-aggregated.
   */
  @Override
  public boolean isBulkSchemaScopeSafe(final DatabaseInternal database) {
    return true;
  }

  @Override
  public ResultSet executeDDL(final CommandContext context) {
    // The schema permission is required for the whole statement, IF [NOT] EXISTS included
    context.getDatabase().checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final Database database = context.getDatabase();
    final String caName = name.getStringValue();

    if (!database.getSchema().existsContinuousAggregate(caName)) {
      if (ifExists) {
        final InternalResultSet result = new InternalResultSet();
        final ResultInternal r = new ResultInternal();
        r.setProperty("operation", "drop continuous aggregate");
        r.setProperty("name", caName);
        r.setProperty("dropped", false);
        result.add(r);
        return result;
      }
      throw new SchemaException("Continuous aggregate '" + caName + "' does not exist");
    }

    database.getSchema().dropContinuousAggregate(caName);

    final InternalResultSet result = new InternalResultSet();
    final ResultInternal r = new ResultInternal();
    r.setProperty("operation", "drop continuous aggregate");
    r.setProperty("name", caName);
    r.setProperty("dropped", true);
    result.add(r);
    return result;
  }

  /** Overrides the two-arg form, not just the no-arg one - see {@link CreateMaterializedViewStatement} (issue #7800/#7794). */
  @Override
  public void toString(final Map<String, Object> params, final StringBuilder builder) {
    builder.append("DROP CONTINUOUS AGGREGATE ");
    if (ifExists)
      builder.append("IF EXISTS ");
    name.toString(params, builder);
  }

  @Override
  public DropContinuousAggregateStatement copy() {
    final DropContinuousAggregateStatement result = new DropContinuousAggregateStatement();
    result.name = name == null ? null : name.copy();
    result.ifExists = ifExists;
    return result;
  }

  @Override
  protected Object[] getIdentityElements() {
    return new Object[] { name, ifExists };
  }
}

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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Map;
import java.util.Objects;

/**
 * SQL Statement for DROP DATABASE LINK command (issue #15819).
 * Syntax: DROP DATABASE LINK [IF EXISTS] TO database
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class DropDatabaseLinkStatement extends DDLStatement {
  public Identifier target;
  public boolean    ifExists = false;

  @Override
  public boolean isBulkSchemaScopeSafe(final DatabaseInternal database) {
    return true;
  }

  @Override
  public ResultSet executeDDL(final CommandContext context) {
    final String database = target.getStringValue();
    final boolean dropped = DatabaseLinks.drop(context.getDatabase(), database);
    if (!dropped && !ifExists)
      throw new SchemaException("Database '" + context.getDatabase().getName() + "' has no link to '" + database + "'");

    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("operation", "drop database link");
    result.setProperty("database", database);
    result.setProperty("dropped", dropped);
    final InternalResultSet rs = new InternalResultSet();
    rs.add(result);
    return rs;
  }

  @Override
  public void toString(final Map<String, Object> params, final StringBuilder builder) {
    builder.append("DROP DATABASE LINK ");
    if (ifExists)
      builder.append("IF EXISTS ");
    builder.append("TO ");
    target.toString(params, builder);
  }

  @Override
  public DropDatabaseLinkStatement copy() {
    final DropDatabaseLinkStatement result = new DropDatabaseLinkStatement();
    result.target = target == null ? null : target.copy();
    result.ifExists = ifExists;
    return result;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final DropDatabaseLinkStatement that = (DropDatabaseLinkStatement) o;
    return ifExists == that.ifExists && Objects.equals(target, that.target);
  }

  @Override
  public int hashCode() {
    return Objects.hash(target, ifExists);
  }
}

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
import com.arcadedb.database.DatabaseLinks.DatabaseLink;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.Map;
import java.util.Objects;

/**
 * SQL Statement for CREATE DATABASE LINK command (issue #15819).
 * Syntax: CREATE DATABASE LINK [IF NOT EXISTS] name TO database
 * <p>
 * The answer carries the number of the link, the first of the three numbers of the RIDs that go through it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CreateDatabaseLinkStatement extends DDLStatement {
  public Identifier name;
  public Identifier target;
  public boolean    ifNotExists = false;

  @Override
  public boolean isBulkSchemaScopeSafe(final DatabaseInternal database) {
    return true;
  }

  @Override
  public ResultSet executeDDL(final CommandContext context) {
    final String linkName = name.getStringValue();
    final String targetName = target.getStringValue();

    // Before the link is looked up: the answer tells whether it exists, and its database
    context.getDatabase().checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    DatabaseLink link = null;
    boolean created = false;
    if (ifNotExists)
      for (final DatabaseLink existing : DatabaseLinks.list(context.getDatabase()))
        if (existing.name().equals(linkName))
          link = existing;
    if (link == null) {
      link = DatabaseLinks.create(context.getDatabase(), linkName, targetName);
      created = true;
    } else if (!link.database().equals(targetName))
      // SAYING NOTHING WOULD LEAVE THE CALLER WITH A LINK TO ANOTHER DATABASE THAN THE ONE IT NAMED
      throw new AlreadyExistsException(AlreadyExistsException.Kind.DATABASE_LINK,
          "Database link '" + linkName + "' already exists, and links to another database");

    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("operation", "create database link");
    result.setProperty("name", link.name());
    result.setProperty("id", link.id());
    result.setProperty("database", link.database());
    result.setProperty("created", created);
    final InternalResultSet rs = new InternalResultSet();
    rs.add(result);
    return rs;
  }

  @Override
  public void toString(final Map<String, Object> params, final StringBuilder builder) {
    builder.append("CREATE DATABASE LINK ");
    if (ifNotExists)
      builder.append("IF NOT EXISTS ");
    name.toString(params, builder);
    builder.append(" TO ");
    target.toString(params, builder);
  }

  @Override
  public CreateDatabaseLinkStatement copy() {
    final CreateDatabaseLinkStatement result = new CreateDatabaseLinkStatement();
    result.name = name == null ? null : name.copy();
    result.target = target == null ? null : target.copy();
    result.ifNotExists = ifNotExists;
    return result;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final CreateDatabaseLinkStatement that = (CreateDatabaseLinkStatement) o;
    return ifNotExists == that.ifNotExists && Objects.equals(name, that.name) && Objects.equals(target, that.target);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, target, ifNotExists);
  }
}

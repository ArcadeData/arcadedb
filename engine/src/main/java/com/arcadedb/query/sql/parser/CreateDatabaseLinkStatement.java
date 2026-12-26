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
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Map;
import java.util.Objects;

/**
 * SQL Statement for CREATE DATABASE LINK command (issue #15819).
 * Syntax: CREATE DATABASE LINK [IF NOT EXISTS] TO database [UNIDIRECTIONAL]
 * <p>
 * The answer carries the number of the link, the first of the three numbers of the RIDs that go through it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CreateDatabaseLinkStatement extends DDLStatement {
  public Identifier target;
  public boolean    unidirectional = false;
  public boolean    ifNotExists    = false;

  @Override
  public boolean isBulkSchemaScopeSafe(final DatabaseInternal database) {
    // THE LINK BACK CHANGES THE SCHEMA OF THE OTHER DATABASE, WHICH MUST NOT WAIT WHILE THE ONE OF THIS IS HELD BY THE SCRIPT
    return unidirectional;
  }

  @Override
  public ResultSet executeDDL(final CommandContext context) {
    final DatabaseLinks.Creation creation = DatabaseLinks.create(context.getDatabase(), target.getStringValue(), unidirectional, ifNotExists);
    final DatabaseLink link = creation.link();

    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("operation", "create database link");
    result.setProperty("id", link.id());
    result.setProperty("database", link.database());
    result.setProperty("created", creation.created());
    final InternalResultSet rs = new InternalResultSet();
    rs.add(result);
    return rs;
  }

  @Override
  public void toString(final Map<String, Object> params, final StringBuilder builder) {
    builder.append("CREATE DATABASE LINK ");
    if (ifNotExists)
      builder.append("IF NOT EXISTS ");
    builder.append("TO ");
    target.toString(params, builder);
    if (unidirectional)
      builder.append(" UNIDIRECTIONAL");
  }

  @Override
  public CreateDatabaseLinkStatement copy() {
    final CreateDatabaseLinkStatement result = new CreateDatabaseLinkStatement();
    result.target = target == null ? null : target.copy();
    result.unidirectional = unidirectional;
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
    return ifNotExists == that.ifNotExists && unidirectional == that.unidirectional && Objects.equals(target, that.target);
  }

  @Override
  public int hashCode() {
    return Objects.hash(target, unidirectional, ifNotExists);
  }
}

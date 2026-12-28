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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Optional;
import java.util.function.Supplier;

/**
 * The result of a command run by code stored in the database. Its rows are computed as the user that code ran as, also when they are
 * read after the code has ended.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class StoredCodeResultSet implements ResultSet {
  private final Database       database;
  private final StoredCodeUser user;
  private final ResultSet      result;

  StoredCodeResultSet(final Database database, final StoredCodeUser user, final ResultSet result) {
    this.database = database;
    this.user = user;
    this.result = result;
  }

  private <T> T asItsUser(final Supplier<T> read) {
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null)
      context = DatabaseContext.INSTANCE.init((DatabaseInternal) database);
    final SecurityDatabaseUser previous = context.getCurrentUser();
    if (previous == user)
      return read.get();

    context.setCurrentUser(user);
    try {
      return read.get();
    } finally {
      context.setCurrentUser(previous);
    }
  }

  @Override
  public boolean hasNext() {
    return asItsUser(result::hasNext);
  }

  @Override
  public Result next() {
    return asItsUser(result::next);
  }

  @Override
  public void reset() {
    asItsUser(() -> {
      result.reset();
      return null;
    });
  }

  @Override
  public void close() {
    result.close();
  }

  @Override
  public Optional<ExecutionPlan> getExecutionPlan() {
    return result.getExecutionPlan();
  }

  @Override
  public Optional<QueryStatistics> getStatistics() {
    return result.getStatistics();
  }

  @Override
  public int getStatementLimit() {
    return result.getStatementLimit();
  }

  @Override
  public FacetResults getFacets() {
    return asItsUser(result::getFacets);
  }
}

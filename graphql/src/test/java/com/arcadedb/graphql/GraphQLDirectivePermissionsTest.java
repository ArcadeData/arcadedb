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
package com.arcadedb.graphql;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The statement of a {@code @sql}, {@code @cypher} or {@code @gremlin} directive runs with the permissions that the user who declared
 * the {@code Query} type and the user who queries the field both have, when the query starts and while its rows are read.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GraphQLDirectivePermissionsTest {
  private static final String DB_PATH = "./target/testgraphqldirectivepermissions";
  private static final String FIELDS = " { id name } }";

  private final Map<String, SecurityDatabaseUser> users = new HashMap<>();
  private       Database                          database;

  @BeforeEach
  void createDatabase() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    database = new DatabaseFactory(DB_PATH).setSecurity(new SecurityManager() {
      @Override
      public void updateSchema(final DatabaseInternal database) {
      }

      @Override
      public SecurityDatabaseUser getDatabaseUser(final DatabaseInternal database, final String name) {
        return users.get(name);
      }
    }).create();
    database.getSchema().createVertexType("Book");
    database.transaction(() -> {
      database.newVertex("Book").set("id", "book-1", "name", "First").save();
      database.newVertex("Book").set("id", "book-2", "name", "Second").save();
    });
  }

  @AfterEach
  void dropDatabase() {
    if (database != null)
      database.drop();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "sql|SELECT FROM Book", "cypher|MATCH (b:Book) RETURN b", "gremlin|g.V().hasLabel('Book')" })
  void statementReadsWhatBothUsersMayRead(final String language, final String statement) {
    final TestUser everything = user("everything", null, false);
    final TestUser noBooks = user("noBooks", "Book", false);

    // declared by a user who may read the books
    as(everything, () -> declare(language, statement));
    as(everything, () -> assertThat(readBooks()).hasSize(2));
    as(user("reader", null, false), () -> assertThat(readBooks()).hasSize(2));
    as(noBooks, () -> assertRefused("noBooks with the permissions of everything"));

    // declared by a user who may not
    as(noBooks, () -> declare(language, statement));
    as(everything, () -> assertRefused("everything with the permissions of noBooks"));

    // declared again by the first one
    as(everything, () -> declare(language, statement));
    as(user("reader", null, false), () -> assertThat(readBooks()).hasSize(2));
  }

  @Test
  void anotherTypeDeclaredLaterKeepsWhoDeclaredTheQuery() {
    final TestUser everything = user("everything", null, false);
    final TestUser noBooks = user("noBooks", "Book", false);

    as(noBooks, () -> declare("sql", "SELECT FROM Book"));
    as(everything, () -> database.command("graphql", "type Book { id: String name: String }"));
    as(everything, () -> assertRefused("everything with the permissions of noBooks"));

    as(everything, () -> declare("sql", "SELECT FROM Book"));
    as(noBooks, () -> database.command("graphql", "type Book { id: String name: String }"));
    as(everything, () -> assertThat(readBooks()).hasSize(2));
  }

  @Test
  void statementNeedsBothUsersToBeAdministrators() {
    final TestUser administrator = user("administrator", null, true);
    final TestUser designer = user("designer", null, false);
    final String statement = "SELECT FROM Book";

    as(designer, () -> declare("sql", statement));
    as(administrator, () -> assertThat(administratorWhileReading(administrator)).isFalse());
    assertThat(administrator.seen()).noneMatch(user -> user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SECURITY));

    as(administrator, () -> declare("sql", statement));
    final TestUser other = user("other", null, true);
    as(other, () -> assertThat(administratorWhileReading(other)).isTrue());
    assertThat(other.seen()).allMatch(user -> user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SECURITY));

    // the same user, in a session that was not the administrator's
    as(user("administrator", null, false), () -> declare("sql", statement));
    as(administrator, () -> assertThat(administratorWhileReading(administrator)).isFalse());
  }

  @Test
  void userOfTheThreadIsTheSameAfterEachCall() {
    final TestUser declarer = user("declarer", null, false);
    final TestUser reader = user("reader", null, false);
    as(declarer, () -> declare("sql", "SELECT FROM Book"));
    as(reader, () -> {
      final ResultSet books = database.query("graphql", "{ books" + FIELDS);
      assertThat(SecurityHelper.currentUser(database)).isSameAs(reader);
      assertThat(books.hasNext()).isTrue();
      assertThat(SecurityHelper.currentUser(database)).isSameAs(reader);
      books.next();
      assertThat(SecurityHelper.currentUser(database)).isSameAs(reader);
      books.close();
      assertThat(SecurityHelper.currentUser(database)).isSameAs(reader);
    });
  }

  @Test
  void aThreadWithNoUserAddsNoLimit() {
    declare("sql", "SELECT FROM Book");
    assertThat(readBooks()).hasSize(2);
    as(user("reader", null, false), () -> assertThat(readBooks()).hasSize(2));

    // the user who declared it limits the statement also when nobody is bound
    as(user("noBooks", "Book", false), () -> declare("sql", "SELECT FROM Book"));
    assertRefused("noBooks");
  }

  /** A user known to the database by its name, the first one created under it. */
  private TestUser user(final String name, final String deniedType, final boolean administrator) {
    final TestUser user = new TestUser(database, name, deniedType, administrator, Collections.synchronizedList(new ArrayList<>()));
    users.putIfAbsent(name, user);
    return user;
  }

  private void declare(final String language, final String statement) {
    database.command("graphql", "type Query { books: [Book] @" + language + "(statement: \"" + statement + "\") } "
        + "type Book { id: String name: String }").close();
  }

  private List<String> readBooks() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet books = database.query("graphql", "{ books" + FIELDS)) {
      while (books.hasNext())
        names.add(books.next().getProperty("name"));
    }
    return names;
  }

  /** Whether the user who runs the statement, seen from a permission check of {@code user}, administers the server. */
  private boolean administratorWhileReading(final TestUser user) {
    user.seen().clear();
    assertThat(readBooks()).hasSize(2);
    assertThat(user.seen()).as("the statement asked for a permission").isNotEmpty();
    return user.seen().stream().allMatch(SecurityDatabaseUser::isServerAdministrator);
  }

  private void assertRefused(final String userName) {
    assertThatThrownBy(this::readBooks).satisfies(e -> {
      Throwable cause = e;
      while (!(cause instanceof SecurityException) && cause.getCause() != null)
        cause = cause.getCause();
      assertThat(cause).isInstanceOf(SecurityException.class).hasMessageContaining("User '" + userName + "'");
    });
  }

  private void as(final SecurityDatabaseUser user, final Runnable task) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(
        ((DatabaseInternal) database).getDatabasePath());
    context.setCurrentUser(user);
    try {
      task.run();
    } finally {
      context.setCurrentUser(null);
    }
  }

  /**
   * @param deniedType the type whose records the user may not read, or null
   * @param seen       the users bound to the thread each time this one was asked for a permission on records
   */
  private record TestUser(Database database, String name, String deniedType, boolean administrator, List<SecurityDatabaseUser> seen)
      implements SecurityDatabaseUser {
    @Override
    public String getName() {
      return name;
    }

    @Override
    public boolean isServerAdministrator() {
      return administrator;
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return access == DATABASE_ACCESS.UPDATE_SCHEMA || administrator;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      seen.add(SecurityHelper.currentUser(database));
      return deniedType == null || !database.getSchema().getType(deniedType).getBucketIds(false).contains(fileId);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return !typeName.equals(deniedType);
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}

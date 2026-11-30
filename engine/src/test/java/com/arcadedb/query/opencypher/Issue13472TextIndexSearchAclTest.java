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
package com.arcadedb.query.opencypher;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13472, follow-up: a search of a Cypher TEXT index is refused to a user who may not read the label, as the walk of its
 * buckets is (issue #11904), whatever the pattern is: one the index narrows, one it narrows to nothing, and one too short for a
 * trigram, which the label scan answers. The database has a security manager, without which every check passes.
 */
class Issue13472TextIndexSearchAclTest {
  private static final String PATH = "target/databases/Issue13472TextIndexSearchAclTest";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    command("CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        command("CREATE (:Doc {id: " + i + ", body: 'hello " + i + "'})");
    });
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void aUserWhoMayNotReadTheLabelIsRefusedWhateverThePatternIs() {
    assertThat(explain("MATCH (n:Doc) WHERE n.body CONTAINS 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
    assertThat(count("llo")).isEqualTo(50);

    final Set<Integer> denied = new HashSet<>(database.getSchema().getType("Doc").getBucketIds(true));
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(denyingUser(denied));
    for (final String pattern : new String[] { "llo", "zzzz", "lo" })
      assertThatThrownBy(() -> count(pattern)).as(pattern).isInstanceOf(SecurityException.class);
  }

  private int count(final String pattern) {
    int count = 0;
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Doc) WHERE n.body CONTAINS '" + pattern + "' RETURN n.id")) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  private String explain(final String query) {
    final StringBuilder plan = new StringBuilder();
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      while (rs.hasNext())
        plan.append(rs.next().toJSON());
    }
    return plan.toString();
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  /** Denies the read of every record of the buckets, and grants everything else. */
  private static SecurityDatabaseUser denyingUser(final Set<Integer> deniedBucketIds) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !deniedBucketIds.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}

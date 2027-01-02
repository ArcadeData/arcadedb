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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The plan of a Cypher subquery body is cached by the parsed body, which the statement cache hands to every execution of the same
 * text, whoever runs it. A plan made for a user with no read rule may take a shortcut that never reads the records, so the body plans
 * of a user with a read rule must be kept apart: in either order, the restricted user counts the rows it may read and the unrestricted
 * one counts them all.
 */
class FineGrainedSubqueryPlanCacheTest {
  private static final String   PATH        = "target/databases/FineGrainedSubqueryPlanCacheTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;
  private static final String   UNCORRELATED = "CALL { MATCH (n:Post) RETURN count(n) AS c } RETURN c";
  private static final String   CORRELATED   = "UNWIND [1] AS x CALL { WITH x MATCH (n:Post) RETURN count(n) AS c } RETURN c";
  private static final long     VISIBLE     = 3;
  private static final long     STORED      = 5;

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final var post = database.getSchema().createVertexType("Post");
    post.createProperty("secret", Type.BOOLEAN);
    database.transaction(() -> {
      for (int i = 0; i < STORED; i++)
        database.newVertex("Post").set("secret", i >= VISIBLE).save();
    });
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    database.drop();
    factory.close();
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long countRestricted(final String query) {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).bind();
    try {
      return count(query);
    } finally {
      PolicyTestUser.unbind(database);
    }
  }

  @Test
  void unrestrictedFirstThenRestricted() {
    for (final String query : new String[] { UNCORRELATED, CORRELATED }) {
      assertThat(count(query)).as(query).isEqualTo(STORED);
      assertThat(countRestricted(query)).as(query).isEqualTo(VISIBLE);
      assertThat(count(query)).as(query).isEqualTo(STORED);
    }
  }

  @Test
  void restrictedFirstThenUnrestricted() {
    for (final String query : new String[] { UNCORRELATED, CORRELATED }) {
      assertThat(countRestricted(query)).as(query).isEqualTo(VISIBLE);
      assertThat(count(query)).as(query).isEqualTo(STORED);
      assertThat(countRestricted(query)).as(query).isEqualTo(VISIBLE);
    }
  }
}

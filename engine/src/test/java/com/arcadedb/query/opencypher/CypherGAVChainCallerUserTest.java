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
import com.arcadedb.database.Document;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A fused chain over a Graph Analytical View walks its sources on pool threads, and evaluates the filter pushed into it
 * there: the records that filter reads are read as the user who issued the query.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherGAVChainCallerUserTest {
  private static final String PATH        = "target/databases/CypherGAVChainCallerUserTest";
  private static final String USER_NAME   = "reader";
  private static final String NO_USER     = "<none>";
  private static final String POOL_THREAD = "ArcadeDB-QueryWorker-";
  // Above the number of sources the chain walks on one thread
  private static final int    SOURCES     = 9_000;

  private static final String MATCH = "MATCH (a:A)-[:AB]->(b:B)-[:BC]->(c:C) WHERE c.rank = a.id ";

  /** The users of the record reads, and whether a pool thread made any of them. */
  private final    Set<String> readingUsers = ConcurrentHashMap.newKeySet();
  private volatile boolean     readOnPool;

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    // A security manager, or the database checks no permission at all
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    for (final String typeName : new String[] { "A", "B", "C" })
      database.getSchema().createVertexType(typeName);
    database.getSchema().createEdgeType("AB");
    database.getSchema().createEdgeType("BC");
    database.transaction(() -> {
      for (int i = 0; i < SOURCES; i++) {
        final MutableVertex a = database.newVertex("A").set("id", i).save();
        final MutableVertex b = database.newVertex("B").save();
        // "rank" is left out of the view, so the filter reads it from the record
        final MutableVertex c = database.newVertex("C").set("rank", i).save();
        a.newEdge("AB", b);
        b.newEdge("BC", c);
      }
    });
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW chain VERTEX TYPES (A, B, C) EDGE TYPES (AB, BC) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "chain").awaitReady(60, TimeUnit.SECONDS)).isTrue();

    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      if (record instanceof Document document && "C".equals(document.getTypeName())) {
        final String user = database.getCurrentUserName();
        readingUsers.add(user != null ? user : NO_USER);
        if (Thread.currentThread().getName().startsWith(POOL_THREAD))
          readOnPool = true;
      }
      return record;
    });
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user());
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void theFilterOfACountReadsAsTheCaller() {
    final String query = MATCH + "RETURN count(*) AS n";
    assertThat(plan(query)).contains("GAVFusedChain");

    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(SOURCES);
    }
    assertReadAsTheCaller();
  }

  @Test
  void theFilterOfTheRowsReadsAsTheCaller() {
    final String query = MATCH + "RETURN a.id AS id";
    assertThat(plan(query)).contains("GAVFusedChain");

    int rows = 0;
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }
    assertThat(rows).isEqualTo(SOURCES);
    assertReadAsTheCaller();
  }

  private void assertReadAsTheCaller() {
    assertThat(readingUsers).containsExactly(USER_NAME);
    if (Runtime.getRuntime().availableProcessors() > 1)
      assertThat(readOnPool).as("the walk of %s sources runs on the pool", SOURCES).isTrue();
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().map(plan -> plan.prettyPrint(0, 2)).orElse("");
    }
  }

  /** May do everything: only its name is looked at. */
  private static SecurityDatabaseUser user() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return USER_NAME;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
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

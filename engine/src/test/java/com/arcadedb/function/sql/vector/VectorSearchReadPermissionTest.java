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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A vector search asks the read permission of every bucket it searches, as a walk of those buckets does: a user who may not read
 * one of them is refused, and a user who may read all of them is answered.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class VectorSearchReadPermissionTest {
  private static final String  PATH   = "target/databases/VectorSearchReadPermissionTest";
  private static final float[] VECTOR = { 1.0f, 0.0f, 0.0f, 0.0f };

  private static final String NEIGHBORS        = "SELECT expand(`vector.neighbors`(:index, :vector, 10, :options))";
  private static final String SPARSE_NEIGHBORS = "SELECT expand(`vector.sparseNeighbors`(:index, :tokens, :weights, 10, :options))";
  private static final String QUERY_NODES      =
      "CALL db.index.vector.queryNodes($index, 10, $vector, $options) YIELD node, score RETURN score";

  private final Map<String, RID> firstRecord = new HashMap<>();

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    // without a security manager the engine asks no file permission at all, whatever user is bound
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    for (final String type : new String[] { "Open", "Restricted", "Parent" }) {
      createType(type);
      database.command("sql", "CREATE INDEX ON " + type + " (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
    }
    database.command("sql", "CREATE INDEX ON Open (embedding) LSM_VECTOR METADATA " + denseMetadata());
    database.command("sql", "CREATE INDEX RestrictedByName ON Restricted (embedding) LSM_VECTOR METADATA " + denseMetadata());
    database.command("sql", "CREATE INDEX ON Parent (embedding) LSM_VECTOR METADATA " + denseMetadata());
    database.command("sql", "CREATE VERTEX TYPE Child EXTENDS Parent BUCKETS 2");

    createType("Left");
    createType("Right");
    database.command("opencypher", "CREATE VECTOR INDEX LeftOrRight FOR (n:Left|Right) ON n.embedding OPTIONS {indexConfig: "
        + "{`vector.dimensions`: 4, `vector.similarity_function`: 'euclidean'}}");

    database.transaction(() -> {
      for (final String type : new String[] { "Open", "Restricted", "Child", "Left", "Right" })
        for (int i = 0; i < 4; i++) {
          final MutableDocument record = newRecord(type, i);
          if (i == 0)
            firstRecord.put(type, record.getIdentity());
        }
      firstRecord.put("Parent", newRecord("Parent", 20).getIdentity());
    });

    // the graphs are built before any user is bound
    for (final String index : new String[] { "Open[embedding]", "Restricted[embedding]", "Parent[embedding]", "LeftOrRight" })
      assertThat(rows("sql", NEIGHBORS, dense(index, Map.of()))).isPositive();
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void aDenseSearchOfATypeTheUserMayNotReadIsRefused() {
    deny("Restricted");

    final List<String> notRefused = new ArrayList<>();
    for (final String index : new String[] { "Restricted[embedding]", "RestrictedByName" })
      for (final Map<String, Object> options : denseOptions("Restricted"))
        if (!refused("sql", NEIGHBORS, dense(index, options)))
          notRefused.add(index + " " + options);
    assertThat(notRefused).isEmpty();
  }

  @Test
  void aSparseSearchOfATypeTheUserMayNotReadIsRefused() {
    deny("Restricted");

    final List<String> notRefused = new ArrayList<>();
    for (final Map<String, Object> options : sparseOptions("Restricted"))
      if (!refused("sql", SPARSE_NEIGHBORS, sparse("Restricted[tokens,weights]", options)))
        notRefused.add(options.toString());
    assertThat(notRefused).isEmpty();
  }

  @Test
  void queryNodesOfATypeTheUserMayNotReadIsRefused() {
    deny("Restricted");

    final RID existing = firstRecord.get("Restricted");
    final List<String> notRefused = new ArrayList<>();
    for (final String index : new String[] { "Restricted[embedding]", "RestrictedByName" })
      for (final Map<String, Object> options : List.<Map<String, Object>>of(Map.of(), Map.of("filter", List.of(existing)),
          Map.of("filter", List.of(missingRecord("Restricted"))), Map.of("filter", List.of()), Map.of("where", Map.of("tag", "none"))))
        if (!refused("opencypher", QUERY_NODES, dense(index, options)))
          notRefused.add(index + " " + options);
    assertThat(notRefused).isEmpty();
  }

  @Test
  void theSearchClauseOverATypeTheUserMayNotReadIsRefused() {
    deny("Restricted");

    for (final String where : new String[] { "", "WHERE n.tag = 'none' " })
      assertThat(refused("opencypher",
          "MATCH (n) SEARCH n IN (VECTOR INDEX RestrictedByName FOR $vector " + where + "LIMIT 3) RETURN n.tag",
          Map.of("vector", VECTOR))).as(where).isTrue();
  }

  @Test
  void theSearchClauseWithANullVectorOverATypeTheUserMayNotReadIsRefused() {
    // A null query vector answers no rows (issue #14793), but only to a user who may read what would have been searched:
    // "no rows" and "refused" must not depend on the vector
    final String search = "MATCH (n) SEARCH n IN (VECTOR INDEX RestrictedByName FOR null LIMIT 3) RETURN n.tag";
    assertThat(rows("opencypher", search, Map.of())).isZero();

    deny("Restricted");
    assertThat(refused("opencypher", search, Map.of())).isTrue();
  }

  @Test
  void recommendationAndDiscoveryOverATypeTheUserMayNotReadAreRefused() {
    deny("Restricted");

    // the example records are of readable types
    final Map<String, Object> examples = Map.of("positive", firstRecord.get("Open"), "negative", firstRecord.get("Left"));
    assertThat(refused("sql", "SELECT expand(`vector.recommend`('Restricted[embedding]', [:positive], [], 3))", examples)).isTrue();
    assertThat(refused("sql", "SELECT expand(`vector.discover`('Restricted[embedding]', [[:positive, :negative]], 3))",
        examples)).isTrue();
  }

  @Test
  void aSubTypeTheUserMayNotReadRefusesTheSearchOfItsSuperType() {
    deny("Child");

    for (final String index : new String[] { "Parent[embedding]", "Child[embedding]" }) {
      for (final Map<String, Object> options : denseOptions("Child"))
        assertThat(refused("sql", NEIGHBORS, dense(index, options))).as(index + " " + options).isTrue();
      assertThat(refused("opencypher", QUERY_NODES, dense(index, Map.of()))).as(index).isTrue();
    }
    for (final Map<String, Object> options : sparseOptions("Child"))
      assertThat(refused("sql", SPARSE_NEIGHBORS, sparse("Parent[tokens,weights]", options))).as(options.toString()).isTrue();
  }

  @Test
  void aSubTypeTheUserMayReadIsSearchedWhileItsSuperTypeIsNotReadable() {
    deny("Parent");

    assertThat(rows("sql", NEIGHBORS, dense("Child[embedding]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("Child[tokens,weights]", Map.of()))).isEqualTo(4);
    assertThat(rows("opencypher", QUERY_NODES, dense("Child[embedding]", Map.of()))).isEqualTo(4);
  }

  /**
   * The weights of an IDF search are made of the postings and of the record counts of every bucket of the index, the buckets of
   * the super type of a sub-type searched included (issue #14525): they tell what the super type holds, so its read is asked
   * where a search without the modifier asks for the sub-type's alone (see the test above).
   */
  @Test
  void anIdfSearchOfASubTypeNeedsTheReadOfItsSuperTypeToo() {
    createType("IdfParent");
    database.command("sql",
        "CREATE INDEX ON IdfParent (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16, modifier: 'IDF' }");
    database.command("sql", "CREATE VERTEX TYPE IdfChild EXTENDS IdfParent BUCKETS 2");
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        newRecord("IdfParent", i);
      for (int i = 0; i < 4; i++) {
        final MutableDocument record = newRecord("IdfChild", i);
        if (i == 0)
          firstRecord.put("IdfChild", record.getIdentity());
      }
    });

    // no user bound, then a user who reads both types
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("IdfChild[tokens,weights]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("IdfParent[tokens,weights]", Map.of()))).isEqualTo(6);
    deny("Restricted");
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("IdfChild[tokens,weights]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("IdfParent[tokens,weights]", Map.of()))).isEqualTo(6);

    // an empty filter answers no row before any weight is resolved, so it is left out
    deny("IdfParent");
    for (final Map<String, Object> options : List.<Map<String, Object>>of(Map.of(), Map.of("filter", List.of(firstRecord.get("IdfChild"))),
        Map.of("minScore", 1000.0), Map.of("where", Map.of("tag", "a")), Map.of("groupBy", "tag")))
      assertThat(refused("sql", SPARSE_NEIGHBORS, sparse("IdfChild[tokens,weights]", options))).as(options.toString()).isTrue();
    assertThat(refused("sql", SPARSE_NEIGHBORS, sparse("IdfParent[tokens,weights]", Map.of()))).isTrue();
  }

  @Test
  void aSearchOverSeveralTypesIsRefusedWhenOneOfThemIsNotReadable() {
    deny("Right");

    for (final Map<String, Object> options : denseOptions("Right"))
      assertThat(refused("sql", NEIGHBORS, dense("LeftOrRight", options))).as(options.toString()).isTrue();
    assertThat(refused("opencypher", QUERY_NODES, dense("LeftOrRight", Map.of()))).isTrue();
    assertThat(rows("sql", NEIGHBORS, dense("Left[embedding]", Map.of()))).isEqualTo(4);
  }

  @Test
  void aTypeTheUserMayReadIsSearchedWhileAnotherIsNotReadable() {
    deny("Restricted", "Child");

    final Map<String, Object> one = Map.of("filter", List.of(firstRecord.get("Open")));
    assertThat(rows("sql", NEIGHBORS, dense("Open[embedding]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", NEIGHBORS, dense("Open[embedding]", one))).isEqualTo(1);
    assertThat(rows("sql", NEIGHBORS, dense("Open[embedding]", Map.of("maxDistance", -1.0)))).isZero();
    assertThat(rows("sql", NEIGHBORS, dense("Open[embedding]", Map.of("filter", List.of())))).isZero();
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("Open[tokens,weights]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("Open[tokens,weights]", one))).isEqualTo(1);
    assertThat(rows("opencypher", QUERY_NODES, dense("Open[embedding]", Map.of()))).isEqualTo(4);
    assertThat(rows("opencypher", QUERY_NODES, dense("Open[embedding]", one))).isEqualTo(1);
  }

  @Test
  void aSearchWithNoBoundUserIsAnswered() {
    // an embedded call has no user bound
    assertThat(rows("sql", NEIGHBORS, dense("Restricted[embedding]", Map.of()))).isEqualTo(4);
    assertThat(rows("sql", NEIGHBORS, dense("Parent[embedding]", Map.of()))).isEqualTo(5);
    assertThat(rows("sql", SPARSE_NEIGHBORS, sparse("Restricted[tokens,weights]", Map.of()))).isEqualTo(4);
    assertThat(rows("opencypher", QUERY_NODES, dense("LeftOrRight", Map.of()))).isEqualTo(8);
  }

  private void createType(final String type) {
    database.command("sql", "CREATE VERTEX TYPE " + type + " BUCKETS 2");
    database.command("sql", "CREATE PROPERTY " + type + ".embedding ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY " + type + ".tokens ARRAY_OF_INTEGERS");
    database.command("sql", "CREATE PROPERTY " + type + ".weights ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY " + type + ".tag STRING");
  }

  private static String denseMetadata() {
    return "{ dimensions: 4, similarity: 'EUCLIDEAN', quantization: 'INT8' }";
  }

  private MutableDocument newRecord(final String type, final int i) {
    return database.newVertex(type).set("embedding", new float[] { 1.0f, i * 0.1f, 0.0f, 0.0f }).set("tokens", new int[] { 1 })
        .set("weights", new float[] { 1.0f + i * 0.1f }).set("tag", "a").save();
  }

  /** A RID of the first bucket of the type that holds no record. */
  private RID missingRecord(final String type) {
    return new RID(database.getSchema().getType(type).getBucketIds(false).getFirst(), 1_000_000L);
  }

  private List<Map<String, Object>> denseOptions(final String type) {
    return List.of(Map.of(), Map.of("filter", List.of(firstRecord.get(type))), Map.of("filter", List.of(missingRecord(type))),
        Map.of("filter", List.of()), Map.of("maxDistance", -1.0), Map.of("maxDistance", 1000.0), Map.of("where", Map.of("tag", "a")),
        Map.of("where", Map.of("tag", "none")), Map.of("groupBy", "tag"));
  }

  private List<Map<String, Object>> sparseOptions(final String type) {
    return List.of(Map.of(), Map.of("filter", List.of(firstRecord.get(type))), Map.of("filter", List.of(missingRecord(type))),
        Map.of("filter", List.of()), Map.of("minScore", 1000.0), Map.of("minScore", 0.0), Map.of("where", Map.of("tag", "a")),
        Map.of("where", Map.of("tag", "none")), Map.of("groupBy", "tag"));
  }

  private static Map<String, Object> dense(final String index, final Map<String, Object> options) {
    return Map.of("index", index, "vector", VECTOR, "options", options);
  }

  private static Map<String, Object> sparse(final String index, final Map<String, Object> options) {
    return Map.of("index", index, "tokens", new int[] { 1 }, "weights", new float[] { 1.0f }, "options", options);
  }

  private boolean refused(final String language, final String statement, final Map<String, Object> parameters) {
    for (Throwable e = catchThrowable(() -> rows(language, statement, parameters)); e != null; e = e.getCause())
      if (e instanceof SecurityException)
        return true;
    return false;
  }

  /** The number of rows of the statement. */
  private long rows(final String language, final String statement, final Map<String, Object> parameters) {
    long rows = 0;
    try (final ResultSet rs = database.query(language, statement, parameters)) {
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
    }
    return rows;
  }

  /** Denies the read of every record of the types, and grants everything else. */
  private void deny(final String... typeNames) {
    final Set<Integer> deniedBucketIds = new HashSet<>();
    for (final String typeName : typeNames)
      deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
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
    });
  }
}

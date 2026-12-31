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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.InternalExecutionPlan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.query.sql.parser.LocalResultSet;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index another session creates after a transaction wrote to its type holds nothing of what the transaction wrote until the commit
 * queues the entries it owes (issue #14689): the queries of that transaction answered through it by the committed values. It is hidden
 * from the transaction: a query reads the records instead, and one that only an index can answer is refused with a retryable error.
 * <p>
 * The thread of the test holds the transaction, the other one runs the DDL.
 */
class IndexBoundDuringTransactionTest extends TestHelper {
  private static final String KEY_INDEX  = "NOTUNIQUE";
  private static final String HASH_INDEX = "NOTUNIQUE_HASH";

  private final ExecutorService otherSession = Executors.newSingleThreadExecutor();

  @AfterEach
  void stopTheOtherSession() {
    if (database.isTransactionActive())
      database.rollback();
    otherSession.shutdownNow();
  }

  @ParameterizedTest
  @ValueSource(strings = { KEY_INDEX, HASH_INDEX })
  void sqlReadsWhatTheTransactionWrote(final String indexType) throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) " + indexType);

    checkSql(true);
    database.commit();
    checkSql(false);
    checkIndexIsUsedBySql();
  }

  @ParameterizedTest
  @ValueSource(strings = { KEY_INDEX, HASH_INDEX })
  void openCypherReadsWhatTheTransactionWrote(final String indexType) throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) " + indexType);

    checkCypher(true);
    database.commit();
    checkCypher(false);
  }

  @ParameterizedTest
  @ValueSource(strings = { KEY_INDEX, HASH_INDEX })
  void theJavaSelectReadsWhatTheTransactionWrote(final String indexType) throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) " + indexType);

    checkJavaSelect();
    database.commit();
    checkJavaSelect();
  }

  @ParameterizedTest
  @ValueSource(strings = { KEY_INDEX, HASH_INDEX })
  void anIndexDroppedAndCreatedAgainIsHiddenToo(final String indexType) throws Exception {
    createRecords();
    database.command("sql", "CREATE INDEX ON T (n) " + indexType).close();
    writeInTransaction();
    checkSql(false);
    checkCypher(false);
    checkJavaSelect();

    ddl("DROP INDEX `T[n]`", "CREATE INDEX ON T (n) " + indexType);

    checkSql(true);
    checkCypher(true);
    checkJavaSelect();
    database.commit();
    checkSql(false);
    checkCypher(false);
    checkJavaSelect();
  }

  /** A lookup that names the index has nothing else to read: it is refused, and the retry answers. */
  @ParameterizedTest
  @ValueSource(strings = { KEY_INDEX, HASH_INDEX })
  void aDirectLookupIsRefused(final String indexType) throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) " + indexType);

    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("T[n]");
    assertRefused(() -> database.lookupByKey("T", "n", 5));
    assertRefused(() -> index.get(new Object[] { 5 }));
    assertRefused(() -> index.get(new Object[] { 5 }, 1));
    assertRefused(() -> ids("sql", "SELECT rid.id AS id FROM index:`T[n]` WHERE key = 5"));
    assertRefused(() -> ids("sql", "SELECT count(*) AS id FROM index:`T[n]`"));
    if (index.supportsOrderedIterations()) {
      assertRefused(() -> index.range(true, new Object[] { 0 }, false, null, false));
      assertRefused(() -> index.iterator(true));
      assertRefused(() -> index.iterator(true, new Object[] { 0 }, true));
    }
    database.commit();

    // what the retry of the transaction finds
    database.begin();
    database.command("sql", "INSERT INTO T SET id = 9, n = 9").close();
    for (final int key : new int[] { 5, 9 }) {
      final Iterator<Identifiable> found = database.lookupByKey("T", "n", key);
      assertThat(found.next().asDocument().getInteger("n")).isEqualTo(key);
      assertThat(found.hasNext()).isFalse();
    }
    assertThat(ids("sql", "SELECT count(*) AS id FROM index:`T[n]`")).hasSize(1);
  }

  /** The records of a sub type are in the index of its super type. */
  @Test
  void theIndexOfASuperTypeIsHidden() throws Exception {
    createRecords();
    database.command("sql", "CREATE VERTEX TYPE S EXTENDS T").close();
    database.begin();
    database.command("sql", "INSERT INTO S SET id = 2, n = 5").close();
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");

    assertThat(ids("sql", "SELECT id FROM T WHERE n = 5")).containsExactly(2);
    assertThat(ids("sql", "SELECT id FROM S WHERE n = 5")).containsExactly(2);
    assertThat(ids("opencypher", "MATCH (t:S) WHERE t.n = 5 RETURN t.id AS id")).containsExactly(2);
  }

  @Test
  void aDeletedRecordIsNotFound() throws Exception {
    createRecords();
    database.begin();
    database.command("sql", "DELETE FROM T WHERE id = 3").close();
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");

    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).isEmpty();
    assertThat(ids("sql", "SELECT id FROM T WHERE n > 0")).containsExactly(1);
    assertThat(ids("sql", "SELECT max(n) AS id FROM T")).containsExactly(1);
    assertThat(ids("opencypher", "MATCH (t:T) WHERE t.n = 3 RETURN t.id AS id")).isEmpty();
  }

  @Test
  void aggregatesAndOrderReadWhatTheTransactionWrote() throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");

    assertThat(ids("sql", "SELECT max(n) AS id FROM T")).containsExactly(6);
    assertThat(ids("opencypher", "MATCH (t:T) RETURN max(t.n) AS id")).containsExactly(6);
    assertThat(ids("sql", "SELECT id FROM T ORDER BY n DESC LIMIT 2")).containsExactly(3, 2);
    assertThat(ids("opencypher", "MATCH (t:T) RETURN t.id AS id ORDER BY t.n DESC LIMIT 2")).containsExactly(3, 2);
    assertThat(ids("opencypher", "MATCH (t:T) WHERE t.n IS NOT NULL RETURN t.id AS id ORDER BY t.n LIMIT 3")).containsExactly(1, 2, 3);
  }

  @Test
  void aCompositeIndexIsHidden() throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n, id) NOTUNIQUE");

    assertThat(ids("sql", "SELECT id FROM T WHERE n = 5 AND id = 2")).containsExactly(2);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3 AND id = 3")).isEmpty();
    assertThat(ids("opencypher", "MATCH (t:T) WHERE t.n = 6 AND t.id = 3 RETURN t.id AS id")).containsExactly(3);
    assertThat(javaIds(database.select().fromType("T").where().property("n").eq().value(6).and().property("id").eq().value(3)
        .documents().toList())).containsExactly(3);
  }

  /** Writes find their records as reads do. */
  @Test
  void writesFindWhatTheTransactionWrote() throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) UNIQUE");

    database.command("sql", "UPDATE T SET tag = 'a' WHERE n = 5").close();
    database.command("sql", "UPDATE T SET tag = 'b' WHERE n = 3").close();
    database.command("opencypher", "MERGE (t:T {n: 6}) ON CREATE SET t.id = 99 ON MATCH SET t.tag = 'c'").close();
    assertThat(ids("sql", "SELECT id FROM T WHERE tag = 'a'")).containsExactly(2);
    assertThat(ids("sql", "SELECT id FROM T WHERE tag = 'b'")).isEmpty();
    assertThat(ids("sql", "SELECT id FROM T WHERE tag = 'c'")).containsExactly(3);
    assertThat(database.countType("T", true)).isEqualTo(3);
    assertRefused(() -> database.command("sql", "INSERT INTO T CONTENT [ { \"id\": 10, \"n\": 5 } ] ON DUPLICATE KEY SKIP").close());
  }

  /** A relationship is found by an index of its type too. */
  @Test
  void theIndexOfAnEdgeTypeIsHidden() throws Exception {
    createRecords();
    database.command("sql", "CREATE EDGE TYPE L").close();
    database.command("sql", "CREATE PROPERTY L.w INTEGER").close();
    database.begin();
    database.command("sql", "CREATE EDGE L FROM (SELECT FROM T WHERE id = 1) TO (SELECT FROM T WHERE id = 3) SET w = 7").close();
    ddl("CREATE INDEX ON L (w) NOTUNIQUE");

    assertThat(ids("opencypher", "MATCH (a:T)-[l:L]->(b:T) WHERE l.w = 7 RETURN b.id AS id")).containsExactly(3);
    assertThat(ids("opencypher", "MATCH (a:T)-[l:L {w: 7}]->(b:T) RETURN b.id AS id")).containsExactly(3);
    assertThat(ids("sql", "SELECT w AS id FROM L WHERE w = 7")).containsExactly(7);
  }

  @Test
  void aTransactionThatHadNotWrittenToTheTypeUsesTheIndex() throws Exception {
    createRecords();
    database.command("sql", "CREATE DOCUMENT TYPE Other").close();
    database.begin();
    database.command("sql", "INSERT INTO Other SET id = 1").close();
    assertThat(ids("sql", "SELECT id FROM T WHERE id = 1")).containsExactly(1);
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");
    database.command("sql", "INSERT INTO T SET id = 2, n = 5").close();
    database.command("sql", "UPDATE T SET n = 6 WHERE id = 3").close();

    checkSql(false);
    checkCypher(false);
    checkIndexIsUsedBySql();
    assertThat(database.lookupByKey("T", "n", 5).next().asDocument().getInteger("id")).isEqualTo(2);
  }

  @Test
  void theSessionThatCreatesTheIndexUsesIt() {
    createRecords();
    writeInTransaction();
    database.command("sql", "CREATE INDEX ON T (n) NOTUNIQUE").close();

    checkSql(false);
    checkIndexIsUsedBySql();
    assertThat(database.lookupByKey("T", "n", 5).next().asDocument().getInteger("id")).isEqualTo(2);
  }

  /** A plan that reads the index, cached by another session, is not run by the transaction, whose own plans are not cached. */
  @Test
  void theCachedPlansAreKeptApart() throws Exception {
    createRecords();
    writeInTransaction();
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");
    // parameters: a literal is replaced by one in the key of the cache
    final Map<String, Object> six = Map.of("k", 6);
    final String sql = "SELECT id FROM T WHERE n = :k";
    final String cypher = "MATCH (t:T) WHERE t.n = $k RETURN t.id AS id";
    final String update = "UPDATE T SET tag = 'x' WHERE n = :k";
    final ExecutionPlanCache sqlPlans = ((DatabaseInternal) database).getExecutionPlanCache();
    final CypherPlanCache cypherPlans = ((DatabaseInternal) database).getCypherPlanCache();

    // planned by the transaction first: nothing is left for the others
    final long stored = sqlPlans.getPutCount();
    for (int i = 0; i < 4; i++) {
      assertThat(ids("sql", sql, six)).containsExactly(3);
      assertThat(ids("opencypher", cypher, six)).containsExactly(3);
      assertThat(updated(update, six)).isEqualTo(1);
    }
    assertThat(sqlPlans.getPutCount()).isEqualTo(stored);
    assertThat(sqlPlans.contains(sql)).isFalse();
    assertThat(cypherPlans.contains(cypher)).isFalse();

    // planned by the other session, which reads the index: no committed record has the key
    onTheOtherSession(() -> {
      assertThat(ids("sql", sql, six)).isEmpty();
      assertThat(ids("opencypher", cypher, six)).isEmpty();
      database.transaction(() -> assertThat(updated(update, six)).isZero());
    });
    assertThat(sqlPlans.contains(sql)).isTrue();
    assertThat(sqlPlans.getPutCount()).isEqualTo(stored + 2);
    assertThat(cypherPlans.contains(cypher)).isTrue();

    final long taken = sqlPlans.getHitCount();
    assertThat(ids("sql", sql, six)).containsExactly(3);
    assertThat(ids("opencypher", cypher, six)).containsExactly(3);
    assertThat(updated(update, six)).isEqualTo(1);
    assertThat(sqlPlans.getHitCount()).isEqualTo(taken);

    // the plans of the others are still there, for them and for this session once its transaction is over
    database.rollback();
    assertThat(ids("sql", sql, six)).isEmpty();
    assertThat(ids("opencypher", cypher, six)).isEmpty();
    assertThat(sqlPlans.getHitCount()).isEqualTo(taken + 1);
  }

  /** Planned before the index is dropped and created again: the step refuses it, and the statement is planned again on that exception. */
  @Test
  void aPlanMadeBeforeTheIndexWasHiddenDoesNotReadIt() throws Exception {
    createRecords();
    database.command("sql", "CREATE INDEX ON T (n) NOTUNIQUE").close();
    writeInTransaction();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final InternalExecutionPlan plan = ((SQLQueryEngine) database.getQueryEngine("sql")).parse("SELECT id FROM T WHERE n = 6", (DatabaseInternal) database)
        .createExecutionPlanNoCache(context);
    assertThat(plan.prettyPrint(0, 2)).contains("FETCH FROM INDEX T[n]");

    ddl("DROP INDEX `T[n]`");
    ddl("CREATE INDEX ON T (n) NOTUNIQUE");

    assertThatThrownBy(() -> new LocalResultSet(plan).hasNext()).isInstanceOf(StaleIndexException.class);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 6")).containsExactly(3);
  }

  @Test
  void aFullTextSearchIsRefused() throws Exception {
    createRecords();
    database.command("sql", "CREATE PROPERTY T.txt STRING").close();
    database.begin();
    database.command("sql", "INSERT INTO T SET id = 2, txt = 'red apple'").close();
    ddl("CREATE INDEX ON T (txt) FULL_TEXT");

    final String[] statements = {
        "SELECT id FROM T WHERE SEARCH_INDEX('T[txt]', 'apple') = true",
        "SELECT id FROM T WHERE SEARCH_FIELDS(['txt'], 'apple') = true",
        "SELECT id FROM T WHERE SEARCH_INDEX_MORE('T[txt]', [#1:0], {'minTermFreq': 1, 'minDocFreq': 1}) = true",
        "SELECT id FROM T WHERE SEARCH_FIELDS_MORE(['txt'], [#1:0], {'minTermFreq': 1, 'minDocFreq': 1}) = true" };
    for (final String statement : statements)
      assertRefused(() -> ids("sql", statement));
    assertRefused(() -> ids("opencypher", "CALL db.index.fulltext.queryNodes('T[txt]', 'apple') YIELD node RETURN node.id AS id"));
    database.commit();

    assertThat(ids("sql", statements[0])).containsExactly(2);
    assertThat(ids("sql", statements[1])).containsExactly(2);
  }

  @Test
  void aVectorSearchIsRefused() throws Exception {
    createRecords();
    database.command("sql", "CREATE PROPERTY T.v ARRAY_OF_FLOATS").close();
    database.command("sql", "CREATE PROPERTY T.tokens ARRAY_OF_INTEGERS").close();
    database.command("sql", "CREATE PROPERTY T.weights ARRAY_OF_FLOATS").close();
    final float[] vector = { 1F, 0F, 0F, 0F };
    database.begin();
    database.command("sql", "INSERT INTO T SET id = 2, v = [1.0, 0.0, 0.0, 0.0], tokens = [1, 2], weights = [1.0, 1.0]").close();
    ddl("CREATE INDEX ON T (v) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}",
        "CREATE INDEX ON T (tokens, weights) LSM_SPARSE_VECTOR METADATA {dimensions: 16}");

    assertRefused(() -> ids("sql", "SELECT id FROM (SELECT expand(vectorNeighbors('T[v]', [1.0, 0.0, 0.0, 0.0], 10)))"));
    assertRefused(() -> ids("sql", "SELECT expand(vector.sparseNeighbors('T[tokens,weights]', [1, 2], [1.0, 1.0], 10))"));
    assertRefused(() -> ids("opencypher",
        "CALL db.index.vector.queryNodes('T[v]', 10, [1.0, 0.0, 0.0, 0.0]) YIELD node RETURN node.id AS id"));
    assertRefused(() -> database.select().fromType("T").nearestTo("v", vector, 10).documents());
  }

  /** The compaction of a vector index renames it: the index the transaction created itself stays readable, and commits. */
  @Test
  void theIndexTheTransactionCreatedIsUsedAfterItsRename() throws Exception {
    createRecords();
    database.command("sql", "CREATE PROPERTY T.v ARRAY_OF_FLOATS").close();
    final String search = "SELECT id FROM (SELECT expand(vectorNeighbors('T[v]', [1.0, 0.0, 0.0, 0.0], 10)))";
    // committed vectors, or there is nothing to compact
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 7, v = [0.0, 1.0, 0.0, 0.0]").close());
    database.begin();
    database.command("sql", "INSERT INTO T SET id = 2, v = [1.0, 0.0, 0.0, 0.0]").close();
    database.command("sql", "CREATE INDEX ON T (v) LSM_VECTOR METADATA {dimensions: 4, similarity: 'COSINE'}").close();
    assertThat(ids("sql", search)).containsExactlyInAnyOrder(2, 7);

    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("T[v]");
    final List<String> names = bucketIndexNames(index);
    onTheOtherSession(() -> {
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
        try {
          assertThat(bucketIndex.scheduleCompaction()).isTrue();
          bucketIndex.compact();
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
    });
    assertThat(bucketIndexNames(index)).as("the compaction renames the index").isNotEqualTo(names);

    assertThat(ids("sql", search)).containsExactlyInAnyOrder(2, 7);
    database.commit();
    assertThat(ids("sql", search)).containsExactlyInAnyOrder(2, 7);
  }

  private static List<String> bucketIndexNames(final TypeIndex index) {
    return Arrays.stream(index.getIndexesOnBuckets()).map(IndexInternal::getName).toList();
  }

  /** The refusal is the conflict a retry loop runs the transaction again on. */
  @Test
  void theRetryOfTheTransactionSucceeds() {
    createRecords();
    final int[] attempts = new int[1];
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 2, n = 5").close();
      if (attempts[0]++ == 0)
        try {
          ddl("CREATE INDEX ON T (n) NOTUNIQUE");
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
      assertThat(database.lookupByKey("T", "n", 5).next().asDocument().getInteger("id")).isEqualTo(2);
    }, false, 3);
    assertThat(attempts[0]).isEqualTo(2);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 5")).containsExactly(2);
  }

  private void createRecords() {
    database.command("sql", "CREATE VERTEX TYPE T").close();
    database.command("sql", "CREATE PROPERTY T.n INTEGER").close();
    database.command("sql", "CREATE PROPERTY T.id INTEGER").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 1, n = 1").close();
      database.command("sql", "INSERT INTO T SET id = 3, n = 3").close();
    });
  }

  private void writeInTransaction() {
    database.begin();
    database.command("sql", "INSERT INTO T SET id = 2, n = 5").close();
    database.command("sql", "UPDATE T SET n = 6 WHERE id = 3").close();
  }

  private void checkSql(final boolean hidden) {
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 5")).containsExactly(2);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 6")).containsExactly(3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).isEmpty();
    assertThat(ids("sql", "SELECT id FROM T WHERE n IN [3, 5]")).containsExactly(2);
    assertThat(ids("sql", "SELECT id FROM T WHERE n > 0")).containsExactlyInAnyOrder(1, 2, 3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n BETWEEN 2 AND 5")).containsExactly(2);
    if (hidden)
      assertThat(sqlPlan("SELECT id FROM T WHERE n = 5")).doesNotContain("FETCH FROM INDEX");
  }

  private void checkIndexIsUsedBySql() {
    assertThat(sqlPlan("SELECT id FROM T WHERE n = 5")).contains("FETCH FROM INDEX");
  }

  private void checkCypher(final boolean hidden) {
    assertThat(ids("opencypher", "MATCH (t:T) WHERE t.n = 5 RETURN t.id AS id")).containsExactly(2);
    assertThat(ids("opencypher", "MATCH (t:T {n: 6}) RETURN t.id AS id")).containsExactly(3);
    assertThat(ids("opencypher", "MATCH (t:T {n: 3}) RETURN t.id AS id")).isEmpty();
    assertThat(ids("opencypher", "MATCH (t:T) WHERE t.n > 0 RETURN t.id AS id")).containsExactlyInAnyOrder(1, 2, 3);
    assertThat(ids("opencypher", "UNWIND [3, 5] AS k MATCH (t:T {n: k}) RETURN t.id AS id")).containsExactly(2);
    assertThat(ids("opencypher", "OPTIONAL MATCH (t:T {n: 5}) RETURN t.id AS id")).containsExactly(2);
    final String plan;
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (t:T {n: 6}) RETURN t.id AS id")) {
      plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
    if (hidden)
      assertThat(plan).doesNotContain("NodeIndexSeek");
    else
      assertThat(plan).contains("NodeIndexSeek");
  }

  private void checkJavaSelect() {
    assertThat(javaIds(database.select().fromType("T").where().property("n").eq().value(5).documents().toList())).containsExactly(2);
    assertThat(javaIds(database.select().fromType("T").where().property("n").eq().value(6).documents().toList())).containsExactly(3);
    assertThat(javaIds(database.select().fromType("T").where().property("n").eq().value(3).documents().toList())).isEmpty();
    assertThat(javaIds(database.select().fromType("T").where().property("n").gt().value(0).documents().toList()))
        .containsExactlyInAnyOrder(1, 2, 3);
  }

  private static List<Integer> javaIds(final List<Document> documents) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document document : documents)
      ids.add(document.getInteger("id"));
    return ids;
  }

  private String sqlPlan(final String sql) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + sql)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private long updated(final String update, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.command("sql", update, parameters)) {
      return rs.next().<Number>getProperty("count").longValue();
    }
  }

  private List<Integer> ids(final String language, final String statement) {
    return ids(language, statement, Map.of());
  }

  private List<Integer> ids(final String language, final String statement, final Map<String, Object> parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query(language, statement, parameters)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.add(((Number) row.getProperty("id")).intValue());
      }
    }
    return ids;
  }

  private static void assertRefused(final ThrowingCallable read) {
    assertThatThrownBy(read).isInstanceOf(ConcurrentModificationException.class).hasMessageContaining("Please retry the transaction");
  }

  private void ddl(final String... statements) throws Exception {
    onTheOtherSession(() -> {
      for (final String statement : statements)
        database.command("sql", statement).close();
    });
  }

  private void onTheOtherSession(final Runnable work) throws Exception {
    otherSession.submit(work).get(2, TimeUnit.MINUTES);
  }
}

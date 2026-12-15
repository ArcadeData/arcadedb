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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.InPlaceIndexRebuild;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Type index integrity: planning, equivalence and serialization regressions.
 */
class TypeIndexIntegrityTest {
  /**
   * Regression for #11303: {@link TypeIndex#isReadyForQueries()}, the predicate every planner asks, did not ask {@link TypeIndex#isComplete()},
   * so an index missing the bucket index of one of the buckets it covers was planned on and a lookup through it answered short, while
   * {@link TypeIndex#isValid()} and the load-time SEVERE line both said it was not used. And {@code DROP INDEX} of a bucket index by its
   * own name was the statement that left a type index in that state.
   */
  @Nested
  class IncompleteTypeIndex extends TestHelper {
    private static final String INDEX = "S[k]";

    @Test
    void anIncompleteIndexIsNotPlannedAndTheLookupAnswersWhole() {
      final Bucket subBucket = prepare();
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(INDEX);
      assertThat(index.isReadyForQueries()).isTrue();
      assertThat(explain("SELECT FROM S WHERE k = 'a1'")).contains("FETCH FROM INDEX");

      // the Java API still drops a bucket index by name: it is how the repair tests build the state an earlier version left behind
      database.getSchema().dropIndex(bucketIndexOf(index, subBucket).getName());

      assertThat(index.isValid()).isFalse();
      assertThat(index.isComplete()).isFalse();
      assertThat(index.getBucketsWithoutIndex()).containsExactly(subBucket);
      assertThat(index.isReadyForQueries()).as("an index missing a bucket's sub-index is no planning candidate").isFalse();
      assertThat(TypeIndex.filterReadyForQueries(database.getSchema().getType("S").getAllIndexes(true))).doesNotContain(index);

      // SQL: the plan and the answer, which together fail on the code before the fix
      assertThat(explain("SELECT FROM S WHERE k = 'a1'")).doesNotContain("FETCH FROM INDEX");
      assertThat(count("sql", "SELECT count(*) AS c FROM S WHERE k = 'a1'")).isEqualTo(1L);
      assertThat(count("sql", "SELECT count(*) AS c FROM S WHERE k = 's1'")).isEqualTo(1L);
      // the range and IN shapes go through the same candidate list
      assertThat(count("sql", "SELECT count(*) AS c FROM S WHERE k >= 'a' AND k < 'b'")).isEqualTo(1L);
      assertThat(count("sql", "SELECT count(*) AS c FROM S WHERE k IN ['a1', 's1']")).isEqualTo(2L);
      // openCypher
      assertThat(count("opencypher", "MATCH (n:S) WHERE n.k = 'a1' RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(count("opencypher", "MATCH (n:S {k: 'a1'}) RETURN count(n) AS c")).isEqualTo(1L);
      // the native select API
      assertThat(database.select().fromType("S").where().property("k").eq().value("a1").documents().stream().count()).isEqualTo(1L);

      // SHOW INDEXES does not call it ONLINE, nor POPULATING: nothing is filling it
      assertThat(indexState()).isEqualTo("FAILED");

      // the lookup that has no scan to fall back on refuses, and says why, instead of answering short or "no index"
      final Throwable refused = catchThrowable(() -> database.lookupByKey("S", "k", "a1"));
      assertThat(refused).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(INDEX).hasMessageContaining("REBUILD INDEX");

      // REBUILD INDEX repairs it, and the planner uses it again
      database.command("sql", "REBUILD INDEX `" + INDEX + "`");
      final TypeIndex repaired = (TypeIndex) database.getSchema().getIndexByName(INDEX);
      assertThat(repaired.isReadyForQueries()).isTrue();
      assertThat(explain("SELECT FROM S WHERE k = 'a1'")).contains("FETCH FROM INDEX");
      assertThat(count("sql", "SELECT count(*) AS c FROM S WHERE k = 'a1'")).isEqualTo(1L);
      assertThat(database.lookupByKey("S", "k", "a1").hasNext()).isTrue();
      assertThat(indexState()).isEqualTo("ONLINE");
    }

    private String indexState() {
      try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          if (INDEX.equals(row.getProperty("name")))
            return row.getProperty("state");
        }
      }
      throw new IllegalStateException("SHOW INDEXES does not list " + INDEX);
    }

    @Test
    void dropIndexOfABucketIndexByNameIsRefusedInSqlAndCypher() {
      final Bucket subBucket = prepare();
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(INDEX);
      final String bucketIndexName = bucketIndexOf(index, subBucket).getName();

      for (final String[] statement : new String[][] { { "sql", "DROP INDEX `" + bucketIndexName + "`" },
          { "sql", "DROP INDEX `" + bucketIndexName + "` IF EXISTS" }, { "opencypher", "DROP INDEX `" + bucketIndexName + "`" } }) {
        final Throwable refused = catchThrowable(() -> database.command(statement[0], statement[1]));
        assertThat(refused).as(statement[1]).isNotNull();
        assertThat(CauseChain.find(refused, SchemaException.class)).as("got %s", refused).isNotNull();
        assertThat(CauseChain.find(refused, SchemaException.class).getMessage()).contains(bucketIndexName).contains(INDEX);

        // nothing changed: the index is whole, planned on, and still refuses a duplicate in the sub type's bucket
        assertThat(database.getSchema().existsIndex(bucketIndexName)).isTrue();
        assertThat(index.isComplete()).isTrue();
        assertThat(index.isReadyForQueries()).isTrue();
      }

      assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO A SET k = 'a1'")))).isInstanceOf(
          DuplicatedKeyException.class);

      // the type index itself still drops, with every bucket index it holds
      database.command("sql", "DROP INDEX `" + INDEX + "`");
      assertThat(database.getSchema().existsIndex(INDEX)).isFalse();
      assertThat(database.getSchema().existsIndex(bucketIndexName)).isFalse();
    }

    private Bucket prepare() {
      database.command("sql", "CREATE VERTEX TYPE S BUCKETS 1");
      database.command("sql", "CREATE PROPERTY S.k STRING");
      database.command("sql", "CREATE INDEX ON S (k) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE A EXTENDS S BUCKETS 1");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO S SET k = 's1'");
        database.command("sql", "INSERT INTO A SET k = 'a1'");
      });
      assertThat(database.getSchema().getIndexByName(INDEX).getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
      return database.getSchema().getType("A").getBuckets(false).getFirst();
    }

    private static IndexInternal bucketIndexOf(final TypeIndex index, final Bucket bucket) {
      for (final IndexInternal onBucket : index.getIndexesOnBuckets())
        if (onBucket.getAssociatedBucketId() == bucket.getFileId())
          return onBucket;
      throw new IllegalStateException("No bucket index for bucket " + bucket.getName());
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
        return rs.next().getProperty("executionPlanAsString");
      }
    }

    private long count(final String language, final String query) {
      try (final ResultSet rs = database.query(language, query)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }
  }

  /**
   * Regression for #11392: an index the type already has under another name, or asked for twice without {@code IF NOT EXISTS}, is refused
   * as an {@link EquivalentIndexException}: the definition exists already, which every wire protocol answers as a conflict
   * ({@link ErrorCategory#ALREADY_EXISTS}, Bolt {@code Neo.ClientError.Schema.EquivalentSchemaRuleAlreadyExists}, Postgres
   * {@code 42P07}) rather than as a malformed argument. Still an {@link IllegalArgumentException}, as the builders raised before,
   * and an index of a DIFFERENT definition on the same properties keeps the plain one: that is no equivalent rule.
   */
  @Nested
  class EquivalentIndex extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createDocumentType("Eq").createProperty("a", Type.STRING);
        database.getSchema().getType("Eq").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "a");
      });
    }

    @Test
    void theSameIndexUnderAnotherNameIsEquivalent() {
      final Throwable refused = catchThrowable(() -> database.command("sql", "CREATE INDEX eqOther ON Eq (a) NOTUNIQUE"));

      assertThat(refused).isInstanceOf(IllegalArgumentException.class);
      assertThat(causeChainHolds(refused)).as("the refusal is an equivalent index").isTrue();
      assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.ALREADY_EXISTS);
    }

    @Test
    void theSameIndexAskedTwiceWithoutIfNotExistsIsEquivalent() {
      final Throwable refused = catchThrowable(
          () -> database.getSchema().getType("Eq").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "a"));

      assertThat(refused).isInstanceOf(EquivalentIndexException.class).hasMessageContaining("It already provides what was requested");
      assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.ALREADY_EXISTS);
    }

    @Test
    void aCypherIndexUnderAnotherNameIsEquivalent() {
      database.command("opencypher", "CREATE INDEX cyA FOR (n:CyEq) ON (n.a)");

      final Throwable refused = catchThrowable(() -> database.command("opencypher", "CREATE INDEX cyB FOR (n:CyEq) ON (n.a)"));

      assertThat(causeChainHolds(refused)).isTrue();
      assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.ALREADY_EXISTS);
    }

    /** The control: another definition on the same properties is no equivalent rule, and stays the argument error it was. */
    @Test
    void anotherDefinitionOnTheSamePropertiesIsNotEquivalent() {
      final Throwable refused = catchThrowable(
          () -> database.getSchema().getType("Eq").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "a"));

      assertThat(refused).isInstanceOf(IllegalArgumentException.class).isNotInstanceOf(EquivalentIndexException.class);
      assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.VALIDATION);
    }

    private static boolean causeChainHolds(final Throwable error) {
      for (Throwable t = error; t != null; t = t.getCause())
        if (t instanceof EquivalentIndexException)
          return true;
      return false;
    }
  }

  /**
   * Regression for #11569: a bucket index whose bucket association was lost ({@code associatedBucketId == -1}: corrupt, orphaned or
   * imported metadata) made {@code toJSON()} call {@code getBucketById(-1)}, so serializing its type - and with it every schema
   * save, whatever the change being saved - raised "Bucket with id '-1' was not found". The LSM tree had already been fixed;
   * the hash, vector, sparse-vector, full-text and geospatial indexes had not.
   * <p>
   * A census over {@link Schema.INDEX_TYPE}, the authority that defines the index kinds: every kind is created, orphaned and
   * serialized, and a kind this test does not know how to create fails it, so the next index kind cannot ship without the
   * guarantee.
   */
  @Nested
  class OrphanBucketIndexSerialization extends TestHelper {

    @Test
    void everyIndexKindSerializesAnOrphanedBucketIndex() {
      final Set<Schema.INDEX_TYPE> reached = EnumSet.noneOf(Schema.INDEX_TYPE.class);

      for (final Schema.INDEX_TYPE kind : Schema.INDEX_TYPE.values()) {
        final String typeName = "Orphan" + kind.name().replace("_", "");
        createIndexOfKind(kind, typeName);

        final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType(typeName);
        final List<TypeIndex> typeIndexes = new ArrayList<>(type.getAllIndexes(false));
        assertThat(typeIndexes).as("one index of kind %s on %s", kind, typeName).hasSize(1);
        final TypeIndex typeIndex = typeIndexes.getFirst();
        assertThat(typeIndex.getType()).isEqualTo(kind);

        for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
          final String expectedBucket = database.getSchema().getBucketById(bucketIndex.getAssociatedBucketId()).getName();
          final int associatedBucketId = bucketIndex.getMetadata().associatedBucketId;
          bucketIndex.getMetadata().associatedBucketId = -1;
          try {
            final JSONObject json = bucketIndex.toJSON();
            // recovered from the <bucketName>_<uniqueId> name of the index file, so the loader can relink the orphan
            assertThat(json.getString("bucket")).as("bucket of the orphaned %s index %s", kind, bucketIndex.getName())
                .isEqualTo(expectedBucket);
            assertThat(type.toJSON().getJSONObject("indexes").length()).as("the type of the orphaned %s index serializes", kind)
                .isEqualTo(typeIndex.getIndexesOnBuckets().length);
            assertThat(database.getSchema().getEmbedded().toJSON().getJSONObject("types").has(typeName))
                .as("the schema holding the orphaned %s index serializes", kind).isTrue();
          } finally {
            // put back, or the CHECK DATABASE run after every test reports the type index as lacking the index of that bucket
            bucketIndex.getMetadata().associatedBucketId = associatedBucketId;
          }
        }
        reached.add(kind);
      }

      assertThat(reached).as("the census reaches every Schema.INDEX_TYPE").containsExactlyInAnyOrder(Schema.INDEX_TYPE.values());
    }

    @Test
    void anOrphanWhoseNameNamesNoBucketSerializesWithAnEmptyBucket() {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      final Schema schema = database.getSchema();
      assertThat(IndexInternal.bucketNameForJSON(schema, -1, "NoSuchBucket_123")).isEmpty();
      assertThat(IndexInternal.bucketNameForJSON(schema, -1, "noUnderscore")).isEmpty();
      assertThat(IndexInternal.bucketNameForJSON(schema, -1, null)).isEmpty();
      // a stale id that names no bucket falls back to the name
      final String docBucket = schema.getType("Doc").getBuckets(false).getFirst().getName();
      assertThat(IndexInternal.bucketNameForJSON(schema, Integer.MAX_VALUE, docBucket + "_42")).isEqualTo(docBucket);
      assertThat(IndexInternal.bucketNameForJSON(schema, schema.getBucketByName(docBucket).getFileId(), "whatever"))
          .isEqualTo(docBucket);
    }

    private void createIndexOfKind(final Schema.INDEX_TYPE kind, final String typeName) {
      database.command("sql", "CREATE DOCUMENT TYPE " + typeName + " BUCKETS 2");
      final String create = switch (kind) {
        case LSM_TREE -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
          yield "CREATE INDEX ON " + typeName + " (p) NOTUNIQUE";
        }
        case HASH -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
          yield "CREATE INDEX ON " + typeName + " (p) NOTUNIQUE_HASH";
        }
        case FULL_TEXT -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
          yield "CREATE INDEX ON " + typeName + " (p) FULL_TEXT";
        }
        case GEOSPATIAL -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
          yield "CREATE INDEX ON " + typeName + " (p) GEOSPATIAL";
        }
        case COLUMNAR -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
          yield "CREATE INDEX ON " + typeName + " (p) COLUMNAR";
        }
        case LSM_VECTOR -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".p ARRAY_OF_FLOATS");
          yield "CREATE INDEX ON " + typeName + " (p) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }";
        }
        case LSM_SPARSE_VECTOR -> {
          database.command("sql", "CREATE PROPERTY " + typeName + ".tokens ARRAY_OF_INTEGERS");
          database.command("sql", "CREATE PROPERTY " + typeName + ".weights ARRAY_OF_FLOATS");
          yield "CREATE INDEX ON " + typeName + " (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }";
        }
        // no default: a new Schema.INDEX_TYPE constant fails to compile here, which is the point of the census
      };
      database.command("sql", create);
    }
  }

  /**
   * The streaming readers of a {@link TypeIndex} ({@code range}, {@code iterator}) answer whatever sub-indexes the index
   * has while they run, so an openCypher range scan, an {@code ORDER BY ... LIMIT} or a {@code max()} served by them came back short, with
   * no error, when a concurrent DROP or CREATE INDEX changed the index under them. {@code rangeForQuery} and {@code iteratorForQuery} are
   * the guarded flavours, as {@link TypeIndex#getForQuery} is for a lookup: they refuse an index that is not ready before the read, and
   * raise the {@link StaleIndexException} every guarded reader plans again on as soon as the index is no longer the one they opened,
   * whatever the consumer has read by then.
   */
  @Nested
  class GuardedCursor extends TestHelper {
    private static final int    RECORDS     = 600;
    private static final int    BUCKETS     = 4;
    private static final long   HANG_DETECT = 60;
    private static final String TYPE        = "Doc";

    private final ExecutorService executor = Executors.newCachedThreadPool();

    @AfterEach
    void stopExecutor() {
      IndexBuildTestHooks.onRecordIndexed = null;
      executor.shutdownNow();
    }

    // Regression: #14062
    @Test
    void theGuardedReadersAnswerWhatTheRawOnesAnswer() {
      final TypeIndex index = createIndex();

      assertThat(drain(index.rangeForQuery(true, new Object[] { 10L }, true, new Object[] { 19L }, true))).isNotEmpty()
          .containsExactlyElementsOf(drain(index.range(true, new Object[] { 10L }, true, new Object[] { 19L }, true)));
      assertThat(drain(index.rangeForQuery(false, new Object[] { 19L }, false, new Object[] { 10L }, false))).hasSize(8 * 6)
          .containsExactlyElementsOf(drain(index.range(false, new Object[] { 19L }, false, new Object[] { 10L }, false)));
      assertThat(drain(index.iteratorForQuery(true))).hasSize(RECORDS).containsExactlyElementsOf(drain(index.iterator(true)));
      assertThat(drain(index.iteratorForQuery(false))).hasSize(RECORDS).containsExactlyElementsOf(drain(index.iterator(false)));
      assertThat(drain(index.iteratorForQuery(true, new Object[] { 90L }, true))).isNotEmpty()
          .containsExactlyElementsOf(drain(index.iterator(true, new Object[] { 90L }, true)));
    }

    // Regression: #14062
    @Test
    void aGuardedCursorKeepsTheKeysAndTheRecordOfTheEntryItReturned() {
      final TypeIndex index = createIndex();
      try (final IndexCursor raw = index.iterator(true); final IndexCursor guarded = index.iteratorForQuery(true)) {
        assertThat(guarded.getBinaryKeyTypes()).isEqualTo(raw.getBinaryKeyTypes());
        assertThat(guarded.hasNext()).isTrue();
        final Identifiable entry = guarded.next();
        assertThat(guarded.getRecord()).isEqualTo(entry);
        assertThat(guarded.getKeys()).containsExactly(0L);
      }
    }

    // Regression: #14062
    @Test
    void aReadOfAnIndexWithoutSubIndexesIsRefusedAtOpen() {
      final TypeIndex index = createIndex();

      // the state a concurrent drop leaves for a moment: the wrapper still valid, its sub-indexes gone
      final IndexInternal[] snapshot = index.getIndexesOnBuckets();
      for (final IndexInternal subIndex : snapshot)
        index.removeIndexOnBucket(subIndex);
      try {
        assertThatThrownBy(() -> index.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
            StaleIndexException.class);
        assertThatThrownBy(() -> index.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
        assertThatThrownBy(() -> index.iteratorForQuery(false, new Object[] { 9L }, true)).isInstanceOf(StaleIndexException.class);
      } finally {
        for (final IndexInternal subIndex : snapshot)
          index.addIndexOnBucket(subIndex);
      }
      assertThat(drain(index.iteratorForQuery(true))).hasSize(RECORDS);
    }

    // Regression: #14062
    @Test
    void aReadOfADroppedIndexIsRefusedAtOpen() {
      final TypeIndex index = createIndex();
      database.getSchema().dropIndex(index.getName());

      assertThatThrownBy(() -> index.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
      assertThatThrownBy(() -> index.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
          StaleIndexException.class);
    }

    // Regression: #14062
    /**
     * The cursor that spans the sub-indexes of an index has read the first entry of each one when it opens, so a drop that takes a
     * sub-index away afterwards leaves a cursor that goes on, minus the entries of that sub-index: the guard must say so on the very
     * next call, whether or not the consumer is going to stop early.
     */
    @Test
    void aCursorOpenedBeforeASubIndexWasTakenAwayRefusesToGoOn() {
      final TypeIndex index = createIndex();
      final IndexInternal[] snapshot = index.getIndexesOnBuckets();

      final IndexCursor cursor = index.iteratorForQuery(true);
      assertThat(cursor.hasNext()).isTrue();
      cursor.next();

      index.removeIndexOnBucket(snapshot[0]);
      try {
        assertThatThrownBy(cursor::hasNext).isInstanceOf(StaleIndexException.class);
        assertThatThrownBy(cursor::next).isInstanceOf(StaleIndexException.class);
      } finally {
        index.addIndexOnBucket(snapshot[0]);
        cursor.close();
      }
    }

    // Regression: #14062
    @Test
    void aCursorOpenedBeforeASubIndexWasAddedRefusesToGoOn() {
      final TypeIndex index = createIndex();
      final IndexInternal[] snapshot = index.getIndexesOnBuckets();

      final IndexCursor cursor = index.rangeForQuery(true, new Object[] { 10L }, true, new Object[] { 19L }, true);
      assertThat(cursor.hasNext()).isTrue();

      // a sub-index added and one removed: the same number of sub-indexes at the end, which only a counter tells from no change
      index.removeIndexOnBucket(snapshot[0]);
      index.addIndexOnBucket(snapshot[0]);
      try {
        assertThatThrownBy(() -> {
          while (cursor.hasNext())
            cursor.next();
        }).isInstanceOf(StaleIndexException.class);
      } finally {
        cursor.close();
      }
    }

    // Regression: #14062
    @Test
    void aCursorOpenedBeforeTheIndexWasDroppedRefusesToGoOnAndTheEndOfItIsNotTrusted() {
      final TypeIndex index = createIndex();

      final IndexCursor cursor = index.iteratorForQuery(false);
      assertThat(cursor.hasNext()).isTrue();
      cursor.next();

      database.getSchema().dropIndex(index.getName());
      assertThatThrownBy(() -> {
        // a cursor over files a drop deleted may answer "no more" or an error: neither is an answer
        while (cursor.hasNext())
          cursor.next();
      }).isInstanceOf(StaleIndexException.class);
      cursor.close();
    }

    // Regression: #14062
    @Test
    void aCursorThatIsDrainedBeforeAnyChangeAnswersEverything() {
      final TypeIndex index = createIndex();

      final List<Identifiable> entries = drain(index.iteratorForQuery(true));
      assertThat(entries).hasSize(RECORDS);

      // a change after the read does not touch what it answered
      database.getSchema().dropIndex(index.getName());
      assertThat(entries).hasSize(RECORDS);
    }

    // Regression: #14062
    /**
     * An index being created is registered before its sub-indexes are filled: it holds the entries of the buckets built so far only.
     * The raw readers answer from it; the guarded ones refuse until it is built.
     */
    @Test
    void aReadOfAnIndexBeingBuiltIsRefusedUntilItIsBuilt() throws Exception {
      final DocumentType type = createType();
      final CountDownLatch paused = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      final AtomicBoolean pausedOnce = new AtomicBoolean();
      IndexBuildTestHooks.onRecordIndexed = (built, rid) -> {
        if (pausedOnce.compareAndSet(false, true)) {
          paused.countDown();
          try {
            if (!release.await(HANG_DETECT, TimeUnit.SECONDS))
              throw new IllegalStateException("The test never released the build");
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      };

      final Future<?> build = executor.submit(() -> database.command("sql", "CREATE INDEX ON " + TYPE + " (k) NOTUNIQUE").close());
      try {
        assertThat(paused.await(HANG_DETECT, TimeUnit.SECONDS)).as("the build reached its first record").isTrue();

        final TypeIndex building = type.getPolymorphicIndexByProperties("k");
        assertThat(building).as("the index is registered while it is built").isNotNull();
        assertThat(building.isReadyForQueries()).isFalse();
        assertThatThrownBy(() -> building.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
        assertThatThrownBy(() -> building.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
            StaleIndexException.class);
      } finally {
        release.countDown();
      }
      build.get(HANG_DETECT, TimeUnit.SECONDS);
      IndexBuildTestHooks.onRecordIndexed = null;

      final TypeIndex built = type.getPolymorphicIndexByProperties("k");
      assertThat(built.isReadyForQueries()).isTrue();
      assertThat(drain(built.iteratorForQuery(true))).hasSize(RECORDS);
    }

    private TypeIndex createIndex() {
      final DocumentType type = createType();
      return type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    }

    private DocumentType createType() {
      final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(BUCKETS).create();
      type.createProperty("k", Type.LONG);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument(TYPE).set("k", (long) (i % 100)).save();
      });
      return type;
    }

    private static List<Identifiable> drain(final IndexCursor cursor) {
      final List<Identifiable> entries = new ArrayList<>();
      try (cursor) {
        while (cursor.hasNext())
          entries.add(cursor.next().getIdentity());
      }
      return entries;
    }
  }

  /**
   * The repair of a type index that lacks a bucket index ({@code REBUILD INDEX}, {@code CHECK DATABASE FIX}) creates the
   * missing bucket index EMPTY and flags it awaiting fill, so the type index stays not ready for queries until it is filled. The bucket
   * index is attached to the type index before it is flagged, and when it was the last bucket missing the type index read as complete
   * in between: a query read the empty bucket index and answered short with no error. The whole frame is now under construction.
   *
   */
  @Nested
  class RepairOfAnIncompleteTypeIndex extends TestHelper {
    private static final int RECORDS_PER_BUCKET = 20;
    private static final int BUCKETS            = 3;

    // Regression: #14062
    @Test
    void aRepairedIndexIsNotReadyWhileItsNewBucketIndexIsAttachedEmpty() {
      final DocumentType type = database.getSchema().createDocumentType("P", BUCKETS);
      type.setBucketSelectionStrategy(new RoundRobinBucketSelectionStrategy());
      type.createProperty("uid", Type.INTEGER);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS_PER_BUCKET * BUCKETS; i++)
          database.newDocument("P").set("uid", i).save();
      });
      final TypeIndex index = (TypeIndex) type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "uid");
      assertThat(index.isReadyForQueries()).isTrue();

      // the state a rebuild interrupted by an earlier version leaves behind: ONE bucket without its bucket index, so the one the
      // repair attaches is the last one missing
      database.getSchema().dropIndex(index.getIndexesOnBuckets()[1].getName());
      assertThat(index.isReadyForQueries()).as("an index missing a bucket index").isFalse();

      final List<Boolean> readyWhenAttached = new ArrayList<>();
      final List<Long> answeredWhenAttached = new ArrayList<>();
      IndexBuildTestHooks.onBucketIndexAttached = attached -> {
        if (attached.getTypeIndex() != index)
          return;
        readyWhenAttached.add(index.isReadyForQueries());
        // what a query reading the index then answers: refused, never the records of the other buckets only
        long answered = 0L;
        try {
          for (int i = 0; i < RECORDS_PER_BUCKET * BUCKETS; i++)
            try (final IndexCursor cursor = index.getForQuery(new Object[] { i })) {
              if (cursor.hasNext())
                ++answered;
            }
        } catch (final StaleIndexException e) {
          answered = -1L;
        }
        answeredWhenAttached.add(answered);
      };
      try {
        InPlaceIndexRebuild.repairMissingBucketIndexes((DatabaseInternal) database, index, 3);
      } finally {
        IndexBuildTestHooks.onBucketIndexAttached = null;
      }

      assertThat(readyWhenAttached).as("the hook still reaches the bucket index the repair attaches").hasSize(1);
      assertThat(readyWhenAttached.getFirst()).as("ready while its new bucket index is attached, empty and not awaiting fill").isFalse();
      assertThat(answeredWhenAttached.getFirst()).as("a lookup of every key while the new bucket index is empty: refused").isEqualTo(-1L);

      assertThat(index.isReadyForQueries()).as("the repaired index").isTrue();
      for (final IndexInternal onBucket : index.getIndexesOnBuckets())
        assertThat(onBucket.isAwaitingFill()).isFalse();
      assertThat(index.countEntries()).isEqualTo((long) RECORDS_PER_BUCKET * BUCKETS);
    }
  }
}

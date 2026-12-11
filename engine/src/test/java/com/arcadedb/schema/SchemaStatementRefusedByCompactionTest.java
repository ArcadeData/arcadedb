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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Record;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A schema statement that is refused because an index it has to drop is being compacted changes nothing. {@code TypeIndex.drop()}
 * refuses an index whose compaction is scheduled or running with a {@link NeedRetryException}, and that verdict used to come for the
 * indexes one at a time: {@code DROP TYPE} had unlinked the type from its super and sub types, {@code TRUNCATE TYPE} and
 * {@code DROP INDEX *} had dropped the indexes in front of the busy one, and the schema was saved in that state. A compaction is
 * scheduled by the commit of any writer, so the statements cannot know beforehand that none is.
 */
class SchemaStatementRefusedByCompactionTest extends TestHelper {

  private void createHierarchy() {
    database.command("sql", "CREATE VERTEX TYPE Base");
    database.command("sql", "CREATE PROPERTY Base.a INTEGER");
    database.command("sql", "CREATE PROPERTY Base.b INTEGER");
    database.command("sql", "CREATE VERTEX TYPE Mid EXTENDS Base BUCKETS 2");
    database.command("sql", "CREATE PROPERTY Mid.c INTEGER");
    database.command("sql", "CREATE PROPERTY Mid.d STRING");
    database.command("sql", "CREATE VERTEX TYPE Leaf EXTENDS Mid");
    database.command("sql", "CREATE INDEX ON Base (a) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Base (b) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Mid (c) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Mid (d) NOTUNIQUE");
    // a second index on the properties Mid.c and Mid.d: DROP PROPERTY ... FORCE drops two indexes together
    database.command("sql", "CREATE INDEX ON Mid (c, d) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.command("sql", "INSERT INTO Mid SET a = " + i + ", b = " + i + ", c = " + i + ", d = 'x" + i + "'");
    });
  }

  /** The records of the type itself, counted by reading them: countType() answers from the bucket counters when they are known. */
  private long scanCount(final String typeName) {
    long count = 0;
    final Iterator<Record> records = database.iterateType(typeName, false);
    while (records.hasNext()) {
      records.next();
      ++count;
    }
    return count;
  }

  /** The hierarchy, the properties, the indexes with the buckets they cover and the record count of every type, as a list of lines. */
  private List<String> shape() {
    final List<String> lines = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      final List<String> superTypes = new ArrayList<>();
      for (final DocumentType superType : type.getSuperTypes())
        superTypes.add(superType.getName());
      superTypes.sort(null);
      final List<String> buckets = new ArrayList<>();
      for (final var bucket : type.getBuckets(false))
        buckets.add(bucket.getName());
      buckets.sort(null);
      final List<String> properties = new ArrayList<>(type.getPropertyNames());
      properties.sort(null);
      lines.add("type " + type.getName() + " supers=" + superTypes + " buckets=" + buckets + " properties=" + properties + " records="
          + scanCount(type.getName()));
      for (final TypeIndex index : type.getAllIndexes(false))
        lines.add("  index " + index.getName() + " subIndexes=" + index.getIndexesOnBuckets().length);
    }
    lines.sort(null);
    return lines;
  }

  private IndexInternal subIndexOf(final String typeIndexName) {
    return ((TypeIndex) database.getSchema().getIndexByName(typeIndexName)).getIndexesOnBuckets()[0];
  }

  /** The sub-index of a type index that covers one bucket. */
  private IndexInternal subIndexOf(final String typeIndexName, final String bucketName) {
    for (final IndexInternal subIndex : ((TypeIndex) database.getSchema().getIndexByName(typeIndexName)).getIndexesOnBuckets())
      if (database.getSchema().getBucketById(subIndex.getAssociatedBucketId()).getName().equals(bucketName))
        return subIndex;
    throw new AssertionError("no sub-index of " + typeIndexName + " covers " + bucketName);
  }

  private static void startCompaction(final IndexInternal subIndex) {
    assertThat(subIndex.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.AVAILABLE },
        IndexInternal.INDEX_STATUS.COMPACTION_IN_PROGRESS)).isTrue();
  }

  private static void endCompaction(final IndexInternal subIndex) {
    assertThat(subIndex.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_IN_PROGRESS },
        IndexInternal.INDEX_STATUS.AVAILABLE)).isTrue();
  }

  /**
   * Runs {@code statement} while the first sub-index of {@code busyIndex} is compacting: it is refused with a retryable exception
   * and the schema, in memory and as the next open reads it, is what it was. Once the compaction is over the same statement runs.
   */
  private void assertRefusedWhileCompactingThenRuns(final String statement, final String busyIndex) {
    assertRefusedWhileCompactingThenRuns(statement, busyIndex, null);
  }

  private void assertRefusedWhileCompactingThenRuns(final String statement, final String busyIndex, final String busyBucket) {
    createHierarchy();
    final List<String> before = shape();
    final IndexInternal busy = busyBucket == null ? subIndexOf(busyIndex) : subIndexOf(busyIndex, busyBucket);

    startCompaction(busy);
    try {
      assertThatThrownBy(() -> database.command("sql", statement)).isInstanceOf(NeedRetryException.class);
      assertThat(shape()).as("the schema after the refused statement").isEqualTo(before);
    } finally {
      endCompaction(busy);
    }

    reopenDatabase();
    assertThat(shape()).as("the schema the next open reads after the refused statement").isEqualTo(before);

    database.command("sql", statement);
    assertThat(shape()).as("the schema after the statement ran").isNotEqualTo(before);
  }

  @Test
  void dropTypeRefusedByACompactionKeepsItsHierarchy() {
    assertRefusedWhileCompactingThenRuns("DROP TYPE Mid UNSAFE", "Mid[d]");
  }

  @Test
  void dropTypeRefusedByTheCompactionOfAnInheritedIndexKeepsItsIndexes() {
    assertRefusedWhileCompactingThenRuns("DROP TYPE Base UNSAFE", "Base[b]");
  }

  @Test
  void removingASuperTypeRefusedByACompactionKeepsTheLink() {
    // the index of the super type has a sub-index over a bucket of the type, which the removal of the link would drop
    assertRefusedWhileCompactingThenRuns("ALTER TYPE Mid SUPERTYPE -Base", "Base[b]", "Mid_1");
  }

  @Test
  void removingABucketRefusedByACompactionKeepsTheBucketAndItsIndexes() {
    assertRefusedWhileCompactingThenRuns("ALTER TYPE Mid BUCKET -Mid_1", "Mid[d]", "Mid_1");
  }

  @Test
  void truncateTypeRefusedByACompactionKeepsEveryIndex() {
    createHierarchy();
    final List<String> before = shape();
    final IndexInternal busy = subIndexOf("Mid[d]");

    startCompaction(busy);
    try {
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE TYPE Mid UNSAFE")).isInstanceOf(NeedRetryException.class);
      assertThat(shape()).as("the schema and the records after the refused statement").isEqualTo(before);
    } finally {
      endCompaction(busy);
    }

    database.command("sql", "TRUNCATE TYPE Mid UNSAFE");
    final List<String> after = shape();
    assertThat(after).contains("  index Mid[c] subIndexes=" + subIndexCount("Mid[c]"), "  index Mid[d] subIndexes=" + subIndexCount("Mid[d]"));
    assertThat(scanCount("Mid")).isZero();
  }

  @Test
  void dropAllIndexesRefusedByACompactionKeepsEveryIndex() {
    createHierarchy();
    final List<String> before = shape();
    final IndexInternal busy = subIndexOf("Mid[d]");

    startCompaction(busy);
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP INDEX *")).isInstanceOf(NeedRetryException.class);
      assertThat(shape()).as("the indexes after the refused statement").isEqualTo(before);
    } finally {
      endCompaction(busy);
    }

    database.command("sql", "DROP INDEX *");
    assertThat(database.getSchema().getIndexes()).isEmpty();
  }

  @Test
  void dropPropertyForceRefusedByTheCompactionOfTheFirstIndexKeepsThePropertyAndEveryIndex() {
    assertRefusedWhileCompactingThenRuns("DROP PROPERTY Mid.c FORCE", "Mid[c]");
  }

  @Test
  void dropPropertyForceRefusedByTheCompactionOfTheSecondIndexKeepsThePropertyAndEveryIndex() {
    assertRefusedWhileCompactingThenRuns("DROP PROPERTY Mid.c FORCE", "Mid[c,d]");
  }

  @Test
  void aCompactionThatIsOnlyScheduledRefusesTheStatementToo() {
    createHierarchy();
    final List<String> before = shape();
    final IndexInternal busy = subIndexOf("Mid[d]");

    assertThat(busy.scheduleCompaction()).isTrue();
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP TYPE Mid UNSAFE")).isInstanceOf(NeedRetryException.class);
      assertThat(shape()).as("the schema after the refused statement").isEqualTo(before);
    } finally {
      assertThat(busy.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
          IndexInternal.INDEX_STATUS.AVAILABLE)).isTrue();
    }

    database.command("sql", "DROP TYPE Mid UNSAFE");
    assertThat(database.getSchema().existsType("Mid")).isFalse();
  }

  @Test
  void aCompactionThatEndsLeavesTheIndexesAvailableForTheNextCompaction() {
    createHierarchy();
    final IndexInternal busy = subIndexOf("Mid[d]");
    final IndexInternal other = subIndexOf("Mid[c]");

    startCompaction(busy);
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP TYPE Mid UNSAFE")).isInstanceOf(NeedRetryException.class);
      // the indexes the refused statement had taken out of service were given back: a compaction can be scheduled on them
      assertThat(other.scheduleCompaction()).isTrue();
    } finally {
      endCompaction(busy);
      assertThat(other.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
          IndexInternal.INDEX_STATUS.AVAILABLE)).isTrue();
    }
  }

  @Test
  void aStatementThatFailsAfterTheIndexesWereTakenGivesThemBack() {
    createHierarchy();
    final List<IndexInternal> subIndexes = new ArrayList<>(List.of(((TypeIndex) database.getSchema().getIndexByName("Mid[d]")).getIndexesOnBuckets()));
    assertThat(subIndexes).isNotEmpty();
    final List<IndexInternal> compactableInside = new ArrayList<>();

    assertThatThrownBy(() -> database.getSchema().getEmbedded().executeDroppingFiles("do something", List.of(), List.of(), subIndexes, () -> {
      // out of service for the whole mutation: no compaction can take them
      for (final IndexInternal subIndex : subIndexes)
        if (subIndex.scheduleCompaction())
          compactableInside.add(subIndex);
      throw new IllegalStateException("the mutation failed");
    })).isInstanceOf(IllegalStateException.class).hasMessage("the mutation failed");

    assertThat(compactableInside).as("the indexes a compaction could take while the statement ran").isEmpty();
    for (final IndexInternal subIndex : subIndexes) {
      assertThat(subIndex.scheduleCompaction()).as("%s given back after the failure", subIndex.getName()).isTrue();
      assertThat(subIndex.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
          IndexInternal.INDEX_STATUS.AVAILABLE)).isTrue();
    }
  }

  @Test
  void anIndexTheStatementDroppedStaysDroppedAndTheOthersStayInService() {
    createHierarchy();
    final List<IndexInternal> dropped = new ArrayList<>(List.of(((TypeIndex) database.getSchema().getIndexByName("Mid[d]")).getIndexesOnBuckets()));
    final List<IndexInternal> kept = new ArrayList<>(List.of(((TypeIndex) database.getSchema().getIndexByName("Mid[c]")).getIndexesOnBuckets()));

    database.command("sql", "DROP INDEX `Mid[d]`");

    assertThat(database.getSchema().existsIndex("Mid[d]")).isFalse();
    for (final IndexInternal subIndex : dropped)
      assertThat(database.getSchema().existsIndex(subIndex.getName())).as("%s after the drop", subIndex.getName()).isFalse();
    for (final IndexInternal subIndex : kept) {
      assertThat(subIndex.scheduleCompaction()).as("%s was not touched by the drop", subIndex.getName()).isTrue();
      assertThat(subIndex.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
          IndexInternal.INDEX_STATUS.AVAILABLE)).isTrue();
    }
  }

  private int subIndexCount(final String typeIndexName) {
    return ((TypeIndex) database.getSchema().getIndexByName(typeIndexName)).getIndexesOnBuckets().length;
  }
}

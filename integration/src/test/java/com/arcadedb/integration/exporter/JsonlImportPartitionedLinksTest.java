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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16009: the restore of a JSONL export of a type partitioned on a link to records that come later in the file. The bucket of
 * such a record follows from the new identity of its target, so the record is created once that one is known.
 * <p>
 * The handwritten files have the types {@code Target} (documents), {@code Ref} (vertices partitioned on {@code target}),
 * {@code Knows} (edges) and {@code Tied} (edges partitioned on {@code target}).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class JsonlImportPartitionedLinksTest {
  private static final String SOURCE_PATH = "target/databases/jsonl-partitioned-links-source";
  private static final String TARGET_PATH = "target/databases/jsonl-partitioned-links-target";
  private static final String FILE        = "jsonl-partitioned-links.jsonl.tgz";
  private static final File   HANDWRITTEN = new File("target/jsonl-partitioned-links.jsonl");
  private static final String SKIP        = " WITH onRowError = 'skip'";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    HANDWRITTEN.delete();
  }

  @ParameterizedTest(name = "{0} records, commitEvery {1}, partitioned on {2}")
  @CsvSource(delimiter = '|', value = { "1|1000|target", "40|1000|target", "40|1|target", "1500|7|target", "40|1000|kind, target" })
  void anExportIsRestored(final int count, final int commitEvery, final String key) {
    exportSource(count, key);

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, "exports/" + FILE, " WITH commitEvery = " + commitEvery))
          .doesNotContainKeys("errors", "danglingLinks")
          .containsEntry("createdVertices", (long) count).containsEntry("createdDocuments", (long) count);

      assertEveryRecordIsInItsBucket(target, "Ref", count);
      for (final Document ref : recordsOf(target, "Ref")) {
        final int id = ref.getInteger("id");
        final Identifiable link = (Identifiable) ref.get("target");
        assertThat(idOf(link)).isEqualTo(id);
        // THE LOOKUP READS ONE BUCKET ONLY, THE ONE THE KEY MAPS TO
        try (final ResultSet found = target.query("sql", "SELECT id FROM Ref WHERE kind = 'k' AND target = ?", link.getIdentity())) {
          assertThat(found.next().<Integer>getProperty("id")).isEqualTo(id);
          assertThat(found.hasNext()).isFalse();
        }
        final List<Integer> next = new ArrayList<>();
        for (final Vertex v : ref.asVertex().getVertices(Vertex.DIRECTION.OUT, "Knows"))
          next.add(v.getInteger("id"));
        if (id < count - 1)
          assertThat(next).containsExactly(id + 1);
        else
          assertThat(next).isEmpty();
      }

      final Identifiable taken = (Identifiable) recordsOf(target, "Ref").getFirst().get("target");
      assertThatThrownBy(() -> target.transaction(
          () -> target.newVertex("Ref").set("id", -1, "kind", "k", "target", taken.getIdentity()).save()))
          .isInstanceOf(DuplicatedKeyException.class);
    }
  }

  @Test
  void anExportIsRestoredUnderSkipMode() {
    exportSource(40, "target");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, "exports/" + FILE, SKIP)).doesNotContainKeys("errors", "danglingLinks");
      assertEveryRecordIsInItsBucket(target, "Ref", 40);
      assertThat(target.countType("Knows", true)).isEqualTo(39);
    }
  }

  /** The transaction of the caller is neither committed nor rolled back. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void anImportInTheTransactionOfTheCallerLeavesItToTheCaller(final boolean commit) throws IOException {
    writeFile("", ref(0, "#1:0"), ref(1, "#1:1"), target(0), target(1), knows(0, 0, 1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.begin();
      imported(target, HANDWRITTEN.getPath(), " WITH commitEvery = 1");
      assertThat(target.isTransactionActive()).isTrue();
      if (commit)
        target.commit();
      else
        target.rollback();

      assertEveryRecordIsInItsBucket(target, "Ref", commit ? 2 : 0);
      assertThat(target.countType("Knows", true)).isEqualTo(commit ? 1 : 0);
    }
  }

  /** Each record waits for the next one, whose own bucket is known only once the last one has its target. */
  @ParameterizedTest
  @ValueSource(strings = { "", SKIP })
  void aChainOfPartitionedLinksIsRestored(final String with) throws IOException {
    final int count = 50;
    final String[] lines = new String[count + 1];
    for (int i = 0; i < count - 1; i++)
      lines[i] = ref(i, "#2:" + (i + 1));
    lines[count - 1] = ref(count - 1, "#1:0");
    lines[count] = target(0);
    writeFile("", lines);

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), with)).doesNotContainKeys("errors", "danglingLinks")
          .containsEntry("parsedRecords", (long) count + 3);
      assertEveryRecordIsInItsBucket(target, "Ref", count);
      for (final Document ref : recordsOf(target, "Ref"))
        assertThat(idOf(ref.get("target"))).isEqualTo(ref.getInteger("id") == count - 1 ? 100 : ref.getInteger("id") + 1);
    }
  }

  /** A link that is not part of the key, to a record that waits and to one that comes later, is resolved as any forward link is. */
  @Test
  void anOrdinaryLinkToAndFromAWaitingRecordIsResolved() throws IOException {
    writeFile("", vertex("#2:0", "\"id\":0,\"target\":\"#1:0\",\"other\":\"#2:1\""),
        vertex("#2:1", "\"id\":1,\"target\":\"#1:1\",\"other\":\"#1:2\""), target(0), target(1), target(2));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), "")).doesNotContainKeys("errors", "danglingLinks");
      assertEveryRecordIsInItsBucket(target, "Ref", 2);
      assertThat(idOf(refWithId(target, 0).get("other"))).isEqualTo(1);
      assertThat(idOf(refWithId(target, 1).get("other"))).isEqualTo(102);
    }
  }

  /** The vertex waits for an edge, and other edges wait for the vertex. */
  @Test
  void aVertexThatWaitsForAnEdgeGetsItsOwnEdges() throws IOException {
    writeFile("", ref(0, "#1:0"), ref(1, "#1:1"), ref(2, "#3:2"), target(0), target(1), knows(0, 2, 0), knows(1, 1, 2), knows(2, 0, 1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), "")).doesNotContainKeys("errors", "danglingLinks")
          .containsEntry("createdEdges", 3L);
      assertEveryRecordIsInItsBucket(target, "Ref", 3);

      final Vertex waited = refWithId(target, 2).asVertex();
      assertThat(idOf(waited.get("target"))).isEqualTo(2);
      assertThat(waited.getVertices(Vertex.DIRECTION.OUT, "Knows").iterator().next().getInteger("id")).isZero();
      assertThat(waited.getVertices(Vertex.DIRECTION.IN, "Knows").iterator().next().getInteger("id")).isEqualTo(1);
    }
  }

  /** The key of an edge type: the link to an edge that comes later, and to one that is not in the file. */
  @Test
  void anEdgeTypePartitionedOnALinkIsRestored() throws IOException {
    writeFile("", ref(0, "#1:0"), ref(1, "#1:1"), target(0), target(1), tied(0, "#4:1"), tied(1, "#4:2"), tied(2, "#4:99"));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), "")).doesNotContainKey("errors").containsEntry("danglingLinks", 1L);
      assertEveryRecordIsInItsBucket(target, "Tied", 3);
      for (final Document tied : recordsOf(target, "Tied")) {
        final int id = tied.getInteger("id");
        if (id == 2)
          assertThat(tied.get("target")).isNull();
        else
          assertThat(idOf(tied.get("target"))).isEqualTo(id + 1);
        final Edge edge = tied.asEdge();
        assertThat(edge.getOutVertex().getInteger("id")).isZero();
        assertThat(edge.getInVertex().getInteger("id")).isEqualTo(1);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "", SKIP })
  void aLinkToARecordThatIsNotInTheFileIsNull(final String with) throws IOException {
    writeFile("", ref(0, "#1:7"), ref(1, "#1:0"), target(0), knows(0, 0, 1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), with)).doesNotContainKey("errors").containsEntry("danglingLinks", 1L)
          .containsEntry("warnings", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 2);
      assertThat(refWithId(target, 0).get("target")).isNull();
      assertThat(idOf(refWithId(target, 1).get("target"))).isEqualTo(100);
      assertThat(target.countType("Knows", true)).isEqualTo(1);
    }
  }

  /** A property that takes no null refuses the record whose target is missing, and with it the edges of the record. */
  @Test
  void aMissingTargetOfALinkThatIsNotNullIsARowError() throws IOException {
    writeFile(",\"mandatory\":true,\"notNull\":true", ref(0, "#1:7"), ref(1, "#1:0"), target(0), knows(0, 0, 1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> imported(target, HANDWRITTEN.getPath(), "")).hasStackTraceContaining("cannot be null");
      target.drop();
    }
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP)).containsEntry("errors", 2L).containsEntry("createdVertices", 1L)
          .doesNotContainKeys("danglingLinks", "createdEdges");
      assertEveryRecordIsInItsBucket(target, "Ref", 1);
      assertThat(refWithId(target, 1)).isNotNull();
    }
  }

  /** The identity a record gets depends on the bucket, and the bucket on that identity: no bucket is right. */
  @ParameterizedTest
  @CsvSource({ "#2:0,#1:0", "#2:1,#2:0" })
  void aRecordThatWaitsForItselfIsARowError(final String linkOfTheFirst, final String linkOfTheSecond) throws IOException {
    // The last one is not part of the cycle, and waits for it
    writeFile("", ref(0, linkOfTheFirst), ref(1, linkOfTheSecond), target(0), ref(2, "#2:0"));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> imported(target, HANDWRITTEN.getPath(), "")).hasStackTraceContaining("#2:0")
          .hasStackTraceContaining("partition key [target]");
      target.drop();
    }
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP)).containsEntry("errors", 1L).containsEntry("createdVertices", 2L);
      assertEveryRecordIsInItsBucket(target, "Ref", 2);
      assertThat(refWithId(target, 0)).isNull();
      assertThat(refWithId(target, 2).get("target")).isNull();
    }
  }

  /** Two records that wait for the same one break the constraint, whatever the order of the file. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aGenuineDuplicateIsStillRefused(final boolean bothForward) throws IOException {
    if (bothForward)
      writeFile("", ref(0, "#1:0"), ref(1, "#1:0"), target(0));
    else
      writeFile("", ref(0, "#1:0"), target(0), ref(1, "#1:0"));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> imported(target, HANDWRITTEN.getPath(), "")).hasStackTraceContaining("DuplicatedKeyException");
      target.drop();
    }
    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP)).containsEntry("errors", 1L).containsEntry("createdVertices", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 1);
      assertThat(idOf(refWithId(target, 0).get("target"))).isEqualTo(100);
    }
  }

  /** The target is in the file and refused: a link to it is null, as the one to a record that is not in the file. */
  @Test
  void aLinkToASkippedRecordIsNull() throws IOException {
    writeFile("", ref(0, "#1:0"), ref(1, "#1:1"), "{\"t\":\"d\",\"c\":{\"p\":{\"id\":\"no number\"},\"r\":\"#1:0\",\"t\":\"Target\"}}",
        target(1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP)).containsEntry("errors", 1L).containsEntry("danglingLinks", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 2);
      assertThat(refWithId(target, 0).get("target")).isNull();
      assertThat(idOf(refWithId(target, 1).get("target"))).isEqualTo(101);
    }
  }

  /** A record a listener does not let in never arrives, also for the ones that wait for it. */
  @Test
  void aLinkToAVetoedWaitingRecordIsNull() throws IOException {
    writeFile("", ref(0, "#2:1"), ref(1, "#1:0"), target(0));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getEvents().registerListener(
          (BeforeRecordCreateListener) record -> !(record instanceof Vertex vertex && Integer.valueOf(1).equals(vertex.get("id"))));
      assertThat(imported(target, HANDWRITTEN.getPath(), "")).doesNotContainKey("errors").containsEntry("danglingLinks", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 1);
      assertThat(refWithId(target, 0).get("target")).isNull();
    }
  }

  /** A record that waits is one of the records read, so the limit stops where it does without a partitioned type. */
  @Test
  void aWaitingRecordCountsForTheLimitOfTheRecordsToRead() throws IOException {
    // The header and the schema line are entries too
    writeFile("", ref(0, "#1:0"), ref(1, "#1:1"), target(0), target(1));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), " WITH parsingLimitEntries = 5")).containsEntry("parsedRecords", 5L)
          .containsEntry("danglingLinks", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 2);
      assertThat(target.countType("Target", true)).isEqualTo(1);
    }
  }

  /** The records that wait and are refused leave their place to the ones after them, as a record refused at once does. */
  @Test
  void aRefusedWaitingRecordDoesNotCountForTheLimit() throws IOException {
    writeFile("", ref(0, "#2:0"), target(0), target(1), target(2));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP + ", parsingLimitEntries = 4")).containsEntry("parsedRecords", 4L)
          .containsEntry("errors", 1L);
      assertThat(target.countType("Target", true)).isEqualTo(2);
    }
  }

  /** Two records that wait for themselves, both at the end of the same chain of records. */
  @Test
  void aChainThatWaitsForTwoRecordsThatWaitForThemselves() throws IOException {
    writeFile("", ref(2, "#4:0"), ref(0, "#2:0"), ref(1, "#2:1"), tied(0, "#4:1"), tied(1, "#4:2"), tied(2, "#1:0"), target(0));

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      // The two vertices, and the three edges between them
      assertThat(imported(target, HANDWRITTEN.getPath(), SKIP)).containsEntry("errors", 5L).containsEntry("createdVertices", 1L)
          .containsEntry("danglingLinks", 1L);
      assertEveryRecordIsInItsBucket(target, "Ref", 1);
      assertThat(refWithId(target, 2).get("target")).isNull();
      assertThat(target.countType("Tied", true)).isZero();
    }
  }

  private static String target(final int position) {
    return "{\"t\":\"d\",\"c\":{\"p\":{\"id\":" + (100 + position) + "},\"r\":\"#1:" + position + "\",\"t\":\"Target\"}}";
  }

  private static String ref(final int id, final String link) {
    return vertex("#2:" + id, "\"id\":" + id + ",\"target\":\"" + link + "\"");
  }

  private static String vertex(final String rid, final String properties) {
    return "{\"t\":\"v\",\"c\":{\"p\":{" + properties + "},\"r\":\"" + rid + "\",\"t\":\"Ref\"}}";
  }

  private static String knows(final int id, final int out, final int in) {
    return "{\"t\":\"e\",\"c\":{\"p\":{\"id\":" + id + "},\"r\":\"#3:" + id + "\",\"t\":\"Knows\",\"o\":\"#2:" + out + "\",\"i\":\"#2:" + in
        + "\"}}";
  }

  private static String tied(final int id, final String link) {
    return "{\"t\":\"e\",\"c\":{\"p\":{\"id\":" + id + ",\"target\":\"" + link + "\"},\"r\":\"#4:" + id
        + "\",\"t\":\"Tied\",\"o\":\"#2:0\",\"i\":\"#2:1\"}}";
  }

  /** @param constraints what follows the type of {@code Ref.target} in the schema line */
  private static void writeFile(final String constraints, final String... records) throws IOException {
    final String id = "\"id\":{\"type\":\"INTEGER\"}";
    Files.writeString(HANDWRITTEN.toPath(), ""
        + "{\"t\":\"info\",\"c\":{\"description\":\"test\",\"exporterVersion\":2}}\n"
        + "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"UTC\",\"dateFormat\":\"yyyy-MM-dd\",\"dateTimeFormat\":\"yyyy-MM-dd HH:mm:ss\"},\"types\":{"
        + "\"Target\":{\"type\":\"d\",\"parents\":[],\"buckets\":[\"Target_0\"],\"properties\":{" + id + "},\"indexes\":{},\"custom\":{}},"
        + "\"Knows\":{\"type\":\"e\",\"parents\":[],\"buckets\":[\"Knows_0\"],\"properties\":{" + id + "},\"indexes\":{},\"custom\":{}},"
        + "\"Ref\":{\"type\":\"v\",\"parents\":[],\"properties\":{" + id + ",\"other\":{\"type\":\"LINK\"},\"target\":{\"type\":\"LINK\""
        + constraints + "}}," + partitioned("Ref") + "},"
        + "\"Tied\":{\"type\":\"e\",\"parents\":[],\"properties\":{" + id + ",\"target\":{\"type\":\"LINK\"}}," + partitioned("Tied") + "}"
        + "}}}\n"
        + String.join("\n", records) + "\n", StandardCharsets.UTF_8);
  }

  private static String partitioned(final String type) {
    final StringBuilder buckets = new StringBuilder();
    for (int i = 0; i < 4; i++)
      buckets.append(i > 0 ? "," : "").append('"').append(type).append('_').append(i).append('"');
    return "\"buckets\":[" + buckets + "],\"indexes\":{\"" + type + "_0_1\":{\"type\":\"LSM_TREE\",\"properties\":[\"target\"],"
        + "\"unique\":true,\"nullStrategy\":\"SKIP\"}},\"custom\":{},"
        + "\"bucketSelectionStrategy\":{\"name\":\"partitioned\",\"properties\":[\"target\"]}";
  }

  /**
   * Exports {@code count} {@code Ref} vertices, each with a link to a {@code Target} document and an edge to the next one. The first
   * target is deleted, so every target takes another position on import.
   */
  private static void exportSource(final int count, final String key) {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE DOCUMENT TYPE Target BUCKETS 1");
      source.command("sql", "CREATE VERTEX TYPE Ref BUCKETS 4");
      source.command("sql", "CREATE EDGE TYPE Knows");
      source.command("sql", "CREATE PROPERTY Ref.kind STRING");
      source.command("sql", "CREATE PROPERTY Ref.target LINK");
      source.command("sql", "CREATE INDEX ON Ref (" + key + ") UNIQUE");
      source.command("sql", "ALTER TYPE Ref BUCKETSELECTIONSTRATEGY `partitioned('" + key.replace(", ", "','") + "')`");

      source.transaction(() -> {
        final MutableDocument gap = source.newDocument("Target");
        gap.save();
        final List<RID> targets = new ArrayList<>();
        for (int i = 0; i < count; i++) {
          final MutableDocument target = source.newDocument("Target").set("id", i);
          target.save();
          targets.add(target.getIdentity());
        }
        gap.delete();

        MutableVertex previous = null;
        for (int i = 0; i < count; i++) {
          final MutableVertex ref = source.newVertex("Ref").set("id", i, "kind", "k", "target", targets.get(i)).save();
          if (previous != null)
            previous.newEdge("Knows", ref);
          previous = ref;
        }
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }
  }

  private static Map<String, Object> imported(final Database database, final String file, final String with) {
    try (final ResultSet result = database.command("sql", "IMPORT DATABASE file://" + new File(file).getAbsolutePath() + with)) {
      return result.next().toMap();
    }
  }

  private static void assertEveryRecordIsInItsBucket(final Database database, final String typeName, final int count) {
    final DocumentType type = database.getSchema().getType(typeName);
    assertThat(type.getBucketSelectionStrategy()).isInstanceOf(PartitionedBucketSelectionStrategy.class);

    final List<Document> records = recordsOf(database, typeName);
    assertThat(records).hasSize(count);
    for (final Document record : records) {
      assertThat(record.getIdentity().getBucketId()).as("bucket of " + record).isEqualTo(type.getBucketIdByRecord(record, false).getFileId());
      if (record.get("target") != null)
        assertThat(database.existsRecord(((Identifiable) record.get("target")).getIdentity())).isTrue();
    }
  }

  private static List<Document> recordsOf(final Database database, final String type) {
    final List<Document> records = new ArrayList<>();
    final Iterator<Record> iterator = database.iterateType(type, true);
    while (iterator.hasNext())
      records.add(iterator.next().asDocument());
    return records;
  }

  private static Document refWithId(final Database database, final int id) {
    return recordsOf(database, "Ref").stream().filter(ref -> ref.getInteger("id") == id).findFirst().orElse(null);
  }

  private static int idOf(final Object link) {
    return ((Identifiable) link).asDocument().getInteger("id");
  }
}

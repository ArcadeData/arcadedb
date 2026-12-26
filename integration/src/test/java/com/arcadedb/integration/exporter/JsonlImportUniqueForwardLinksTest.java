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
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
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
 * Issue #15981: the restore of a JSONL export with a UNIQUE index over a link to records that come later in the file. A deleted
 * record leaves a gap in the source, so the records take other positions on import, in a bucket with the same id: the new identity
 * of one target is then the source identity of another, and the two must never meet in the index while the links are resolved.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class JsonlImportUniqueForwardLinksTest {
  private static final String SOURCE_PATH = "target/databases/jsonl-unique-links-source";
  private static final String TARGET_PATH = "target/databases/jsonl-unique-links-target";
  private static final String FILE        = "jsonl-unique-links.jsonl.tgz";
  private static final File   HANDWRITTEN = new File("target/jsonl-unique-links.jsonl");

  /** The record the links of a handwritten file point at. */
  private static final String TARGET = "{\"t\":\"d\",\"c\":{\"p\":{\"id\":100},\"r\":\"#1:0\",\"t\":\"Target\"}}";

  private int sourceBucketId;

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
    HANDWRITTEN.delete();
  }

  @ParameterizedTest(name = "{0} records, {1}")
  @CsvSource({ "20,UNIQUE", "1000,UNIQUE", "1001,UNIQUE", "3000,UNIQUE", "20,UNIQUE_HASH", "1001,UNIQUE_HASH" })
  void aUniqueLinkIsRestored(final int count, final String indexType) {
    exportSource(count, "CREATE PROPERTY Ref.target LINK", "CREATE INDEX ON Ref (target) " + indexType,
        (ref, targets, i) -> ref.set("target", targets.get(i)));

    try (final Database target = imported("Target", "")) {
      assertEveryRefPointsToItsTarget(target, count);
    }
  }

  @Test
  void aUniqueLinkThatIsMandatoryAndNotNullIsRestored() {
    exportSource(20, "CREATE PROPERTY Ref.target LINK OF Target (MANDATORY true, NOTNULL true)",
        "CREATE INDEX ON Ref (target) UNIQUE NULL_STRATEGY ERROR", (ref, targets, i) -> ref.set("target", targets.get(i)));

    try (final Database target = imported("Target", "")) {
      assertEveryRefPointsToItsTarget(target, 20);
    }
  }

  /** The pattern describes the identity of a record, which a link has once it is resolved. */
  @Test
  void aUniqueLinkWithARegexpIsRestored() {
    exportSource(20, "CREATE PROPERTY Ref.target LINK (REGEXP '#[0-9]+:[0-9]+')", "CREATE INDEX ON Ref (target) UNIQUE",
        (ref, targets, i) -> ref.set("target", targets.get(i)));

    try (final Database target = imported("Target", "")) {
      assertEveryRefPointsToItsTarget(target, 20);
    }
  }

  @Test
  void aResolvedLinkThatDoesNotMatchItsRegexpIsStillRefused() throws IOException {
    writeFile(",\"regexp\":\"#99:.*\"", ref(0, "#1:0"), TARGET);

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath()))
          .hasStackTraceContaining("does not match the regular expression");
    }
  }

  /** A link the file holds with a negative bucket names no record, and never takes the place of one that waits for its target. */
  @Test
  void aLinkWithANegativeBucketInTheFileIsNotMistakenForAWaitingOne() throws IOException {
    writeFile("", ref(0, "#-3:0"), ref(1, "#1:0"), TARGET);

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      final Map<String, Object> answer = target.command("sql", "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath()).next().toMap();
      assertThat(answer).containsEntry("danglingLinks", 1L);

      final List<Document> refs = refsOf(target);
      assertThat(refs).hasSize(2);
      assertThat(refs.get(0).get("target")).isNull();
      assertThat(idOf(refs.get(1).get("target"))).isEqualTo(100);
    }
  }

  /** A record whose links a listener does not let the import resolve is a failure, not a record imported with a link to nothing. */
  @Test
  void aVetoedResolutionFailsTheImport() throws IOException {
    writeFile("", ref(0, "#1:0"), TARGET);

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      target.getEvents().registerListener((BeforeRecordUpdateListener) record -> false);
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath()))
          .hasStackTraceContaining("a listener vetoed it");
    }
  }

  @Test
  void aUniqueLinkIsRestoredUnderSkipMode() {
    exportSource(20, "CREATE PROPERTY Ref.target LINK", "CREATE INDEX ON Ref (target) UNIQUE",
        (ref, targets, i) -> ref.set("target", targets.get(i)));

    try (final Database target = imported("Target", " WITH onRowError = 'skip'")) {
      assertEveryRefPointsToItsTarget(target, 20);
    }
  }

  @Test
  void aCompositeUniqueKeyWithALinkIsRestored() {
    exportSource(20, "CREATE PROPERTY Ref.target LINK", "CREATE INDEX ON Ref (kind, target) UNIQUE",
        (ref, targets, i) -> ref.set("target", targets.get(i)));

    try (final Database target = imported("Target", "")) {
      assertEveryRefPointsToItsTarget(target, 20);
    }
  }

  /** Declared, and read by the declaration, or not, and read by the type tree of the file. */
  @ParameterizedTest
  @ValueSource(strings = { "LIST OF LINK", "LIST" })
  void aListOfLinksIndexedByItemIsRestored(final String declaration) {
    exportSource(20, "CREATE PROPERTY Ref.targets " + declaration, "CREATE INDEX ON Ref (targets BY ITEM) UNIQUE",
        (ref, targets, i) -> ref.set("targets", new ArrayList<>(List.of(targets.get(2 * i), targets.get(2 * i + 1)))));

    try (final Database target = imported("Target", "")) {
      final List<Document> refs = refsOf(target);
      assertThat(refs).hasSize(20);
      for (final Document ref : refs) {
        final int id = ref.getInteger("id");
        assertThat(ref.getList("targets")).extracting(link -> idOf(link)).containsExactly(2 * id, 2 * id + 1);
      }
    }
  }

  /** An edge that links to an edge exported after it. */
  @Test
  void aUniqueLinkOfAnEdgeIsRestored() {
    final int count = 20;
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE EDGE TYPE Knows BUCKETS 1");
      source.command("sql", "CREATE VERTEX TYPE Node BUCKETS 1");
      source.command("sql", "CREATE PROPERTY Knows.next LINK");
      source.command("sql", "CREATE INDEX ON Knows (next) UNIQUE");
      source.transaction(() -> {
        final MutableVertex a = source.newVertex("Node").save();
        final MutableVertex b = source.newVertex("Node").save();
        final MutableEdge first = a.newEdge("Knows", b);
        final List<MutableEdge> edges = new ArrayList<>();
        for (int i = 0; i < count; i++)
          edges.add(a.newEdge("Knows", b, "id", i));
        for (int i = 0; i < count - 1; i++)
          edges.get(i).set("next", edges.get(i + 1).getIdentity()).save();
        first.delete();
      });
      sourceBucketId = bucketIdOf(source, "Knows");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = imported("Knows", "")) {
      assertThat(target.countType("Knows", true)).isEqualTo(count);
      final Iterator<Record> edges = target.iterateType("Knows", true);
      while (edges.hasNext()) {
        final Document edge = edges.next().asDocument();
        final int id = edge.getInteger("id");
        if (id == count - 1)
          assertThat(edge.get("next")).isNull();
        else
          assertThat(idOf(edge.get("next"))).isEqualTo(id + 1);
      }
    }
  }

  /** The stand-in of a link never outlives the import: the link to a record that is not in the file is null. */
  @Test
  void aUniqueLinkToADeletedRecordIsNull() {
    exportSource(20, "CREATE PROPERTY Ref.target LINK", "CREATE INDEX ON Ref (target) UNIQUE",
        (ref, targets, i) -> ref.set("target", targets.get(i)), "DELETE FROM Target WHERE id = 7");

    try (final Database target = imported("Target", "")) {
      for (final Document ref : refsOf(target))
        if (ref.getInteger("id") == 7)
          assertThat(ref.get("target")).isNull();
        else
          assertThat(idOf(ref.get("target"))).isEqualTo(ref.getInteger("id"));
    }
  }

  /** The two links wait for the same record, or only the first one does: the file breaks the constraint in both cases. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aGenuineDuplicateIsStillRefused(final boolean bothForward) throws IOException {
    writeFileWithADuplicate(bothForward, "");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      assertThatThrownBy(() -> target.command("sql", "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath()))
          .hasStackTraceContaining("DuplicatedKeyException");
    }
  }

  /**
   * A record whose link is refused once it is resolved stays, as a counted error, with no link: neither the source identity of its
   * target, which names another record here, nor the stand-in it waited with.
   */
  @Test
  void aRecordRefusedByTheResolutionUnderSkipModeKeepsNoLink() throws IOException {
    writeFileWithADuplicate(false, "");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      final Map<String, Object> answer = target.command("sql",
          "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath() + " WITH onRowError = 'skip'").next().toMap();
      assertThat(answer).containsEntry("errors", 1L).doesNotContainKey("danglingLinks");

      final List<Document> refs = refsOf(target);
      assertThat(refs).hasSize(2);
      assertThat(refs.get(0).get("target")).isNull();
      assertThat(refs.get(0).getInteger("id")).isZero();
      assertThat(idOf(refs.get(1).get("target"))).isEqualTo(100);
    }
  }

  /** The same for a property that cannot be null: the link then names no record at all, never another one. */
  @Test
  void aRecordRefusedByTheResolutionUnderSkipModeNeverNamesAnotherRecord() throws IOException {
    writeFileWithADuplicate(false, ",\"mandatory\":true,\"notNull\":true");

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      final Map<String, Object> answer = target.command("sql",
          "IMPORT DATABASE file://" + HANDWRITTEN.getAbsolutePath() + " WITH onRowError = 'skip'").next().toMap();
      assertThat(answer).containsEntry("errors", 1L);

      final RID link = ((Identifiable) refsOf(target).get(0).get("target")).getIdentity();
      assertThat(link.isValid()).isFalse();
      assertThat(target.existsRecord(link)).isFalse();
    }
  }

  private static void writeFileWithADuplicate(final boolean bothForward, final String constraints) throws IOException {
    if (bothForward)
      writeFile(constraints, ref(0, "#1:0"), ref(1, "#1:0"), TARGET);
    else
      writeFile(constraints, ref(0, "#1:0"), TARGET, ref(1, "#1:0"));
  }

  private static String ref(final int id, final String link) {
    return "{\"t\":\"v\",\"c\":{\"p\":{\"id\":" + id + ",\"target\":\"" + link + "\"},\"r\":\"#2:" + id + "\",\"t\":\"Ref\"}}";
  }

  private static void writeFile(final String constraints, final String... records) throws IOException {
    Files.writeString(HANDWRITTEN.toPath(), ""
        + "{\"t\":\"info\",\"c\":{\"description\":\"test\",\"exporterVersion\":2}}\n"
        + "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"UTC\",\"dateFormat\":\"yyyy-MM-dd\",\"dateTimeFormat\":\"yyyy-MM-dd HH:mm:ss\"},\"types\":{"
        + "\"Target\":{\"type\":\"d\",\"parents\":[],\"buckets\":[\"Target_0\"],\"properties\":{\"id\":{\"type\":\"INTEGER\"}},\"indexes\":{},\"custom\":{}},"
        + "\"Ref\":{\"type\":\"v\",\"parents\":[],\"buckets\":[\"Ref_0\"],\"properties\":{\"id\":{\"type\":\"INTEGER\"},\"target\":{\"type\":\"LINK\""
        + constraints + "}},\"indexes\":{\"Ref_0_1\":{\"type\":\"LSM_TREE\",\"properties\":[\"target\"],\"unique\":true,\"nullStrategy\":\"SKIP\"}},"
        + "\"custom\":{}}}}}\n"
        + String.join("\n", records) + "\n", StandardCharsets.UTF_8);
  }

  /**
   * Exports {@code count} {@code Ref} vertices with links to {@code Target} documents. The dropped types give the bucket of
   * {@code Target} the id it gets in the imported database, and the first target is deleted, so every target moves by one position.
   */
  private void exportSource(final int count, final String property, final String index, final LinkSetter setter,
      final String... beforeExport) {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      for (int i = 0; i < 3; i++)
        source.command("sql", "CREATE DOCUMENT TYPE Dummy" + i + " BUCKETS 1");
      source.command("sql", "CREATE DOCUMENT TYPE Target BUCKETS 1");
      for (int i = 0; i < 3; i++)
        source.command("sql", "DROP TYPE Dummy" + i);
      source.command("sql", "CREATE VERTEX TYPE Ref BUCKETS 1");
      source.command("sql", "CREATE PROPERTY Ref.kind STRING");
      source.command("sql", property);
      source.command("sql", index);

      final List<RID> targets = new ArrayList<>();
      source.transaction(() -> {
        final MutableDocument gap = source.newDocument("Target");
        gap.save();
        for (int i = 0; i < count * 2; i++) {
          final MutableDocument target = source.newDocument("Target").set("id", i);
          target.save();
          targets.add(target.getIdentity());
        }
        gap.delete();
      });
      source.transaction(() -> {
        for (int i = 0; i < count; i++) {
          final MutableVertex ref = source.newVertex("Ref").set("id", i, "kind", "k");
          setter.set(ref, targets, i);
          ref.save();
        }
      });
      for (final String statement : beforeExport)
        source.transaction(() -> source.command("sql", statement));
      sourceBucketId = bucketIdOf(source, "Target");
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }
  }

  /** @param linkedType the type the links point at, whose identities the test needs to overlap between the two databases */
  private Database imported(final String linkedType, final String with) {
    final Database target = new DatabaseFactory(TARGET_PATH).create();
    try (final ResultSet result = target.command("sql",
        "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath() + with)) {
      assertThat(result.next().toMap()).containsEntry("result", "OK").doesNotContainKey("errors");
    }
    assertThat(bucketIdOf(target, linkedType)).as("bucket id of " + linkedType + ", the same as in the source").isEqualTo(sourceBucketId);
    return target;
  }

  /** Through the link, and through the index: each target is found under its new identity, once. */
  private static void assertEveryRefPointsToItsTarget(final Database target, final int count) {
    final List<Document> refs = refsOf(target);
    assertThat(refs).hasSize(count);
    for (final Document ref : refs) {
      final int id = ref.getInteger("id");
      final RID link = ((Identifiable) ref.get("target")).getIdentity();
      assertThat(idOf(link)).isEqualTo(id);
      try (final ResultSet found = target.query("sql", "SELECT id FROM Ref WHERE kind = 'k' AND target = ?", link)) {
        assertThat(found.next().<Integer>getProperty("id")).isEqualTo(id);
        assertThat(found.hasNext()).isFalse();
      }
    }
  }

  private static int bucketIdOf(final Database database, final String type) {
    return database.getSchema().getType(type).getBuckets(false).getFirst().getFileId();
  }

  private static List<Document> refsOf(final Database database) {
    final List<Document> refs = new ArrayList<>();
    final Iterator<Record> iterator = database.iterateType("Ref", true);
    while (iterator.hasNext())
      refs.add(iterator.next().asDocument());
    return refs;
  }

  private static int idOf(final Object link) {
    return ((Identifiable) link).asDocument().getInteger("id");
  }

  private interface LinkSetter {
    void set(MutableVertex ref, List<RID> targets, int index);
  }
}

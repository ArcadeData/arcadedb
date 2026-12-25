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
package com.arcadedb.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15963: {@link Neo4jAdminCsvImporter#cancel()} stops a running import from another thread, in the node pass and in the
 * relationship pass, and leaves a consistent and usable database.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15963Neo4jAdminCsvCancelTest {
  private static final String DB_PATH     = "target/databases/issue-15963-cancel";
  private static final File   FIXTURES    = new File("target/issue-15963-cancel-fixtures");
  private static final String NODE_HEADER = "id:ID,:LABEL\n";
  private static final String REL_HEADER  = ":START_ID,:END_ID,:TYPE\n";

  private Database              database;
  private Neo4jAdminCsvImporter importer;

  /** A data file cancelling the import, from another thread, when the import opens it with {@code when} holding. */
  private final class CancellingFile extends File {
    private final BooleanSupplier when;

    private CancellingFile(final File file, final BooleanSupplier when) {
      super(file.getPath());
      this.when = when;
    }

    @Override
    public String getName() {
      if (when.getAsBoolean()) {
        final Thread canceller = new Thread(importer::cancel);
        canceller.start();
        try {
          canceller.join();
        } catch (final InterruptedException e) {
          throw new IllegalStateException(e);
        }
      }
      return super.getName();
    }
  }

  @BeforeEach
  void setUp() {
    TestHelper.checkActiveDatabases();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(FIXTURES);
    FIXTURES.mkdirs();
    database = factory.create();
    importer = new Neo4jAdminCsvImporter(database);
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(FIXTURES);
    TestHelper.checkActiveDatabases();
  }

  @Test
  void cancelBeforeRunImportsNothing() throws Exception {
    importer.nodes(text("nodes.csv", NODE_HEADER + "a,N\n"));
    importer.cancel();

    assertThatThrownBy(importer::run).isInstanceOf(ImportCancelledException.class);
    assertThat(database.getSchema().existsType("N")).isFalse();
    assertUsable();
  }

  @Test
  void cancelInTheNodePass() throws Exception {
    final File second = new CancellingFile(text("n2.csv", "c,N\nd,M\n"), () -> database.getSchema().existsType("N"));
    importer.nodes(text("n1.csv", NODE_HEADER + "a,N\nb,N\n"), second)
        .relationships(text("r1.csv", REL_HEADER + "a,b,KNOWS\n"));

    assertThatThrownBy(importer::run).isInstanceOf(ImportCancelledException.class);
    assertThat(database.getSchema().existsType("M")).as("rows after the cancel are not read").isFalse();
    assertThat(database.getSchema().existsType("KNOWS")).as("the relationship pass does not start").isFalse();
    assertUsable();
  }

  @Test
  void cancelInTheRelationshipPass() throws Exception {
    final File second = new CancellingFile(text("r2.csv", "b,a,LIKES\n"), () -> database.getSchema().existsType("KNOWS"));
    importer.nodes(text("n1.csv", NODE_HEADER + "a,N\nb,N\n"))
        .relationships(text("r1.csv", REL_HEADER + "a,b,KNOWS\n"), second);

    assertThatThrownBy(importer::run).isInstanceOf(ImportCancelledException.class);
    assertThat(database.getSchema().existsType("LIKES")).as("rows after the cancel are not read").isFalse();
    assertThat(database.countType("KNOWS", true)).as("the edges still buffered are dropped").isZero();
    assertUsable();
  }

  /** More relationships than one buffer of the batch: the ones already written are linked on both sides, the rest is dropped. */
  @Test
  void cancelAfterAFlushLeavesAConsistentGraph() throws Exception {
    final int nodes = 1_000;
    final StringBuilder nodeRows = new StringBuilder(NODE_HEADER);
    for (int i = 0; i < nodes; i++)
      nodeRows.append(i).append(",N\n");
    final StringBuilder relRows = new StringBuilder(REL_HEADER);
    for (int i = 0; i < 600_000; i++)
      relRows.append(i % nodes).append(',').append((i * 7L + 1) % nodes).append(",KNOWS\n");

    final File second = new CancellingFile(text("r2.csv", "1,2,LIKES\n"), () -> database.getSchema().existsType("KNOWS"));
    importer.nodes(text("n1.csv", nodeRows.toString())).relationships(text("r1.csv", relRows.toString()), second);

    assertThatThrownBy(importer::run).isInstanceOf(ImportCancelledException.class);

    final long out = count("MATCH (:N)-[r:KNOWS]->() RETURN count(r) AS c");
    assertThat(out).as("a part of the relationships was written").isBetween(1L, 599_999L);
    assertThat(count("MATCH (:N)<-[r:KNOWS]-() RETURN count(r) AS c")).isEqualTo(out);
    assertUsable();
  }

  @Test
  void cancelAfterRunHasNoEffect() throws Exception {
    importer.nodes(text("nodes.csv", NODE_HEADER + "a,N\n"));
    assertThat(importer.run().nodes()).isEqualTo(1);
    importer.cancel();
    assertThat(database.countType("N", true)).isEqualTo(1);
  }

  /** No transaction, relaxed setting or batch slot is left behind, another import works, and the graph checks clean. */
  private void assertUsable() throws IOException {
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(((DatabaseInternal) database).isReadYourWrites()).isTrue();
    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
        .nodes(text("again-n.csv", NODE_HEADER + "x,Again\ny,Again\n")).relationships(text("again-r.csv", REL_HEADER + "x,y,AGAIN\n")).run();
    assertThat(stats.relationships()).isEqualTo(1);
    assertThat(count("MATCH (:Again)-[r:AGAIN]->(:Again) RETURN count(r) AS c")).isEqualTo(1);
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Number>getProperty("totalErrors").longValue()).as(check.toJSON().toString()).isZero();
      assertThat(check.<Number>getProperty("invalidLinks").longValue()).as(check.toJSON().toString()).isZero();
    }
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static File text(final String name, final String content) throws IOException {
    final File file = new File(FIXTURES, name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    return file;
  }
}

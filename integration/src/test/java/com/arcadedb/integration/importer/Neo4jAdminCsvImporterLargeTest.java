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
import com.arcadedb.integration.TestHelper;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.logging.Level;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15210: a generated case of a few million nodes in the layout IPED writes (separate headers, gzipped
 * {@code *.csv.gzip} data, string ids, multi-label nodes), to check memory and throughput. Outside the default suite.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("benchmark")
class Neo4jAdminCsvImporterLargeTest {
  private static final String DB_PATH       = "target/databases/neo4j-admin-csv-large";
  private static final File   FIXTURES      = new File("target/neo4j-admin-csv-large-fixtures");
  private static final int    NODES         = 3_000_000;
  private static final int    RELATIONSHIPS = 6_000_000;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    TestHelper.checkActiveDatabases();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(FIXTURES);
  }

  @Test
  void importsMillionsOfNodes() throws Exception {
    FIXTURES.mkdirs();
    final File nodeHeader = new File(FIXTURES, "nodes_headers_1.csv");
    Files.writeString(nodeHeader.toPath(), "nodeId:ID,label:LABEL,path:string,evidenceId:string,name:string\n");
    final File nodeData = new File(FIXTURES, "nodes_1.csv.gzip");
    try (final Writer out = gzipWriter(nodeData)) {
      for (int i = 0; i < NODES; i++)
        out.write("id-" + Long.toHexString(i * 0x9E3779B97F4A7C15L) + "," + (i % 3 == 0 ? "File;Evidence" : "File") + ",\"/case/dir," + i
            + "\",ev" + (i % 10) + ",name " + i + "\n");
    }

    final File relHeader = new File(FIXTURES, "relationships_headers_1.csv");
    Files.writeString(relHeader.toPath(), "start:START_ID,end:END_ID,type:TYPE,source:string,relId:string\n");
    final File relData = new File(FIXTURES, "relationships_1.csv.gzip");
    try (final Writer out = gzipWriter(relData)) {
      for (int i = 0; i < RELATIONSHIPS; i++) {
        final long from = i % NODES;
        final long to = (i * 7919L + 13) % NODES;
        out.write("id-" + Long.toHexString(from * 0x9E3779B97F4A7C15L) + ",id-" + Long.toHexString(to * 0x9E3779B97F4A7C15L) + ","
            + (i % 2 == 0 ? "CONTAINS" : "REFERENCES") + ",src,r" + i + "\n");
      }
    }

    final Runtime runtime = Runtime.getRuntime();
    try (final Database database = new DatabaseFactory(DB_PATH).create()) {
      final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
          .nodes(nodeHeader, nodeData)
          .relationships(relHeader, relData)
          .skipDuplicateNodes(true)
          .ignoreEmptyStrings(true)
          .run();

      LogManager.instance().log(this, Level.INFO, "Imported %,d nodes and %,d relationships in %,d ms (%,d nodes/s), heap used %,d MB",
          stats.nodes(), stats.relationships(), stats.elapsedMillis(), stats.nodes() * 1000 / Math.max(1, stats.elapsedMillis()),
          (runtime.totalMemory() - runtime.freeMemory()) / 1024 / 1024);

      assertThat(stats.nodes()).isEqualTo(NODES);
      assertThat(stats.relationships()).isEqualTo(RELATIONSHIPS);
      assertThat(stats.badRelationshipsSkipped()).isZero();

      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM Evidence")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo((NODES + 2) / 3);
      }
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM CONTAINS")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(RELATIONSHIPS / 2);
      }
      // ONE VERTEX'S EDGES, BOTH DIRECTIONS
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n {nodeId: 'id-0'}) RETURN size([(n)-->() | 1]) AS outs, size([(n)<--() | 1]) AS ins")) {
        final var row = rs.next();
        assertThat(row.<Number>getProperty("outs").longValue()).isEqualTo(RELATIONSHIPS / NODES);
        // TARGETS (i * 7919 + 13) % NODES VISIT EVERY NODE ONCE PER NODES ROWS: TWICE IN 2 * NODES ROWS
        assertThat(row.<Number>getProperty("ins").longValue()).isEqualTo(RELATIONSHIPS / NODES);
      }
    }
  }

  private static Writer gzipWriter(final File file) throws IOException {
    return new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(new FileOutputStream(file), 1 << 16), StandardCharsets.UTF_8), 1 << 16);
  }
}

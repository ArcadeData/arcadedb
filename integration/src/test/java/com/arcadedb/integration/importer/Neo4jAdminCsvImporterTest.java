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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15210: import of the CSV layout {@code neo4j-admin database import full} reads, as IPED writes it - separate header
 * files, gzipped data files named {@code *.csv.gzip}, string ids, multi-label nodes and the awkward rows (a quoted delimiter,
 * a doubled quote, an embedded newline, a duplicate node id, an empty string, a relationship to a missing node).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Neo4jAdminCsvImporterTest {
  private static final String DB_PATH  = "target/databases/neo4j-admin-csv";
  private static final File   FIXTURES = new File("target/neo4j-admin-csv-fixtures");

  private Database database;

  @BeforeEach
  void setUp() {
    TestHelper.checkActiveDatabases();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(FIXTURES);
    FIXTURES.mkdirs();
    database = factory.create();
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(FIXTURES);
    TestHelper.checkActiveDatabases();
  }

  /** The layout IPED's GraphFileWriter produces, with every awkward row of the issue. */
  @Test
  void importsTheIpedLayout() throws Exception {
    final File nodeHeader = text("nodes_headers_1.csv", "nodeId:ID,label:LABEL,path:string,evidenceId:string,name:string\n");
    final File nodeData = gzip("nodes_1.csv.gzip", """
        n1,Person,/a/b,ev1,Alice
        n2,Person;Evidence,"/c,d",ev2,"Bob ""the builder""\"
        n3,Document,"/multi
        line",ev3,Report
        n1,Person,/dup,evX,Duplicate
        n4,Document,/e,"",Empty
        """);
    final File relHeader = text("relationships_headers_1.csv", "start:START_ID,end:END_ID,type:TYPE,source:string,relId:string\n");
    final File relData = gzip("relationships_1.csv.gzip", """
        n1,n2,KNOWS,s1,r1
        n2,n3,OWNS,s2,r2
        n1,n3,OWNS,s3,r3
        n3,missing,OWNS,s4,r4
        n4,n1,MENTIONS,"",r5
        """);

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
        .nodes(nodeHeader, nodeData)
        .relationships(relHeader, relData)
        .skipDuplicateNodes(true)
        .ignoreEmptyStrings(true)
        .run();

    assertThat(stats.nodes()).isEqualTo(4);
    assertThat(stats.relationships()).isEqualTo(4);
    assertThat(stats.duplicateNodesSkipped()).isEqualTo(1);
    assertThat(stats.badRelationshipsSkipped()).isEqualTo(1);
    assertThat(stats.badNodesSkipped()).isZero();

    // LABELS, AS openCypher SEES THEM
    final Map<String, List<String>> labels = new HashMap<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN n.nodeId AS id, labels(n) AS labels")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        labels.put(row.getProperty("id"), row.getProperty("labels"));
      }
    }
    assertThat(labels).containsOnlyKeys("n1", "n2", "n3", "n4");
    assertThat(labels.get("n1")).containsExactly("Person");
    assertThat(labels.get("n2")).containsExactlyInAnyOrder("Evidence", "Person");
    assertThat(labels.get("n3")).containsExactly("Document");

    assertThat(count("MATCH (n:Person) RETURN count(n) AS c")).isEqualTo(2);
    assertThat(count("MATCH (n:Evidence) RETURN count(n) AS c")).isEqualTo(1);

    // THE AWKWARD VALUES: QUOTED DELIMITER, DOUBLED QUOTE, EMBEDDED NEWLINE, AND THE FIRST OF TWO DUPLICATES KEPT
    assertThat(nodeProperty("n2", "path")).isEqualTo("/c,d");
    assertThat(nodeProperty("n2", "name")).isEqualTo("Bob \"the builder\"");
    assertThat(nodeProperty("n3", "path")).isEqualTo("/multi\nline");
    assertThat(nodeProperty("n1", "path")).isEqualTo("/a/b");
    assertThat(nodeProperty("n1", "name")).isEqualTo("Alice");

    // THE EMPTY STRING SETS NO PROPERTY
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {nodeId: 'n4'}) RETURN keys(n) AS keys")) {
      assertThat(rs.next().<List<String>>getProperty("keys")).containsExactlyInAnyOrder("nodeId", "path", "name");
    }

    // ENDPOINTS AS IN THE INPUT
    final List<String> edges = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a)-[r]->(b) RETURN a.nodeId + '-' + type(r) + '->' + b.nodeId + ':' + r.relId AS e")) {
      while (rs.hasNext())
        edges.add(rs.next().getProperty("e"));
    }
    assertThat(edges).containsExactlyInAnyOrder("n1-KNOWS->n2:r1", "n2-OWNS->n3:r2", "n1-OWNS->n3:r3", "n4-MENTIONS->n1:r5");

    // THE EMPTY STRING ON A RELATIONSHIP SETS NO PROPERTY EITHER
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:MENTIONS]->() RETURN r.source AS s")) {
      assertThat(rs.next().<Object>getProperty("s")).isNull();
    }

    // BOTH DIRECTIONS ARE CONNECTED
    assertThat(count("MATCH (n {nodeId: 'n3'})<-[:OWNS]-(m) RETURN count(m) AS c")).isEqualTo(2);
  }

  /** Without ignoreEmptyStrings a quoted empty value is the empty string; an unquoted empty value is no value at all. */
  @Test
  void emptyStringsAreKeptUnlessIgnored() throws Exception {
    final File nodes = text("nodes.csv", """
        id:ID,a,b
        1,"",
        """);

    new Neo4jAdminCsvImporter(database).nodes(nodes).run();

    try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: '1'}) RETURN n.a AS a, keys(n) AS keys")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("a")).isEqualTo("");
      assertThat(row.<List<String>>getProperty("keys")).containsExactlyInAnyOrder("id", "a");
    }
  }

  @Test
  void aDuplicateNodeFailsTheImportUnlessSkipped() throws Exception {
    final File nodes = text("nodes.csv", """
        id:ID,name
        1,a
        1,b
        """);

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("Duplicate node id '1'");
  }

  @Test
  void aBadRelationshipFailsTheImportWhenNotSkipped() throws Exception {
    final File nodes = text("nodes.csv", "id:ID\n1\n");
    final File rels = text("rels.csv", ":START_ID,:END_ID,:TYPE\n1,2,R\n");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).relationships(rels).skipBadRelationships(false).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("end node '2' not found");
  }

  /** Typed columns, arrays and the normalisation neo4j-admin applies by default. */
  @Test
  void convertsTypedColumns() throws Exception {
    final File nodes = text("nodes.csv", """
        id:ID,i:int,l:long,f:float,d:double,b:boolean,s:short,y:byte,c:char,tags:string[],scores:int[],empty:int
        1,42,9000000000,1.5,2.25,true,7,3,x,a;b;c,1;2;3,
        2, 43 ,1,0,0,FALSE,0,0,y,single,,""
        """);

    new Neo4jAdminCsvImporter(database).nodes(nodes).run();

    try (final ResultSet rs = database.query("sql", "SELECT FROM `~NO_LABEL~` WHERE id = '1'")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("i")).isEqualTo(42L);
      assertThat(row.<Object>getProperty("l")).isEqualTo(9_000_000_000L);
      assertThat(row.<Object>getProperty("f")).isEqualTo(1.5d);
      assertThat(row.<Object>getProperty("d")).isEqualTo(2.25d);
      assertThat(row.<Object>getProperty("b")).isEqualTo(true);
      assertThat(row.<Object>getProperty("s")).isEqualTo(7L);
      assertThat(row.<Object>getProperty("y")).isEqualTo(3L);
      assertThat(row.<Object>getProperty("c")).isEqualTo("x");
      assertThat(row.<List<Object>>getProperty("tags")).containsExactly("a", "b", "c");
      // ARRAYS KEEP THEIR DECLARED WIDTH: --normalize-types APPLIES TO SCALARS ONLY
      assertThat(row.<List<Object>>getProperty("scores")).containsExactly(1, 2, 3);
      assertThat(row.hasProperty("empty")).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM `~NO_LABEL~` WHERE id = '2'")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("i")).isEqualTo(43L);
      assertThat(row.<Object>getProperty("b")).isEqualTo(false);
      assertThat(row.<List<Object>>getProperty("tags")).containsExactly("single");
      assertThat(row.hasProperty("scores")).isFalse();
      assertThat(row.hasProperty("empty")).isFalse();
    }
  }

  /** As neo4j-admin, only the exact "true" is true. */
  @Test
  void booleansAreTrueOnlyWhenExactlyTrue() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,b:boolean,flags:boolean[]\n1,true,true;TRUE;false\n2,TRUE,\n3,yes,\n");

    new Neo4jAdminCsvImporter(database).nodes(nodes).run();

    assertThat(nodePropertyById("1", "b")).isEqualTo(true);
    assertThat(nodePropertyById("2", "b")).isEqualTo(false);
    assertThat(nodePropertyById("3", "b")).isEqualTo(false);
    assertThat(nodePropertyById("1", "flags")).isEqualTo(List.of(true, false, false));
  }

  /** Long.MIN_VALUE is the empty marker of the primitive id map, and still a valid INTEGER id. */
  @Test
  void theSmallestLongIsAnIntegerId() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n-9223372036854775808,min\n1,one\n");
    final File rels = text("rels.csv", ":START_ID,:END_ID,:TYPE\n-9223372036854775808,1,R\n1,-9223372036854775808,R\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).idType(Neo4jAdminCsvImporter.IdType.INTEGER)
        .nodes(nodes).relationships(rels).run();
    assertThat(stats.nodes()).isEqualTo(2);
    assertThat(stats.relationships()).isEqualTo(2);
    assertThat(count("MATCH ({name: 'min'})-[:R]->({name: 'one'})-[:R]->({name: 'min'}) RETURN count(*) AS c")).isEqualTo(1);

    database.drop();
    database = new DatabaseFactory(DB_PATH).create();

    final File duplicate = text("dup.csv", "id:ID\n-9223372036854775808\n-9223372036854775808\n");
    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).idType(Neo4jAdminCsvImporter.IdType.INTEGER).nodes(duplicate).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("Duplicate node id");
  }

  /** A zipped input holds one file, as neo4j-admin requires: a second one fails the import instead of being left out. */
  @Test
  void aZipWithMoreThanOneFileFails() throws Exception {
    final File nodes = new File(FIXTURES, "nodes.zip");
    try (final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(nodes))) {
      out.putNextEntry(new ZipEntry("dir/"));
      out.closeEntry();
      out.putNextEntry(new ZipEntry("dir/a.csv"));
      out.write("id:ID\n1\n".getBytes(StandardCharsets.UTF_8));
      out.closeEntry();
      out.putNextEntry(new ZipEntry("dir/b.csv"));
      out.write("2\n".getBytes(StandardCharsets.UTF_8));
      out.closeEntry();
    }

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("holds more than one file ('dir/b.csv')");
  }

  /** ignoreExtraColumns also covers a row wider than the default parser limit of 512 columns. */
  @Test
  void ignoreExtraColumnsCoversVeryWideRows() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1,one" + ",x".repeat(2_000) + "\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).nodes(nodes).ignoreExtraColumns(true).run();
    assertThat(stats.nodes()).isEqualTo(1);
    assertThat(nodePropertyById("1", "name")).isEqualTo("one");
  }

  @Test
  void keepsTheDeclaredWidthWithoutNormalization() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,i:int,f:float,s:short,y:byte\n1,42,1.5,7,3\n");

    new Neo4jAdminCsvImporter(database).nodes(nodes).normalizeTypes(false).run();

    try (final ResultSet rs = database.query("sql", "SELECT FROM `~NO_LABEL~`")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("i")).isEqualTo(42);
      assertThat(row.<Object>getProperty("f")).isEqualTo(1.5f);
      assertThat(row.<Object>getProperty("s")).isEqualTo((short) 7);
      assertThat(row.<Object>getProperty("y")).isEqualTo((byte) 3);
    }
  }

  @Test
  void aValueThatDoesNotParseFailsTheImport() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,i:int\n1,abc\n");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("'abc'")
        .hasMessageContaining("nodes.csv:2");
  }

  /** The same id in two id groups names two nodes, and relationships resolve their endpoints in the group they name. */
  @Test
  void honoursIdGroups() throws Exception {
    final File people = text("people.csv", "personId:ID(Person),name\n1,Alice\n2,Bob\n");
    final File movies = text("movies.csv", "movieId:ID(Movie),title\n1,Matrix\n");
    final File rels = text("rels.csv", ":START_ID(Person),:END_ID(Movie),:TYPE,role\n1,1,ACTED_IN,Neo\n2,1,ACTED_IN,Smith\n2,2,ACTED_IN,None\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
        .nodes(List.of("Person"), people)
        .nodes(List.of("Movie"), movies)
        .relationships(rels)
        .run();

    assertThat(stats.nodes()).isEqualTo(3);
    assertThat(stats.relationships()).isEqualTo(2);
    assertThat(stats.badRelationshipsSkipped()).isEqualTo(1);

    final TreeSet<String> pairs = new TreeSet<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (p:Person)-[r:ACTED_IN]->(m:Movie) RETURN p.name + '/' + r.role + '/' + m.title AS x")) {
      while (rs.hasNext())
        pairs.add(rs.next().getProperty("x"));
    }
    assertThat(pairs).containsExactly("Alice/Neo/Matrix", "Bob/Smith/Matrix");
  }

  /**
   * A group without a separate header file: the first line of its first data file is the header, and the next files have no
   * header line. The file-level labels and relationship type apply to every row.
   */
  @Test
  void readsTheHeaderFromTheFirstFileAndFileLevelLabelsAndType() throws Exception {
    final File nodes1 = text("nodes1.csv", ":ID,name,:LABEL\na,A,Extra\n");
    final File nodes2 = gzip("nodes2.csv.whatever", "b,B,\nc,C,\n");
    final File rels1 = text("rels1.csv", ":START_ID,:END_ID\na,b\n");
    final File rels2 = zip("rels2.csv", "b,c\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database)
        .nodes(List.of("Item", "Thing"), nodes1, nodes2)
        .relationships("NEXT", rels1, rels2)
        .run();

    assertThat(stats.nodes()).isEqualTo(3);
    assertThat(stats.relationships()).isEqualTo(2);

    try (final ResultSet rs = database.query("opencypher", "MATCH (n {name: 'A'}) RETURN labels(n) AS labels")) {
      assertThat(rs.next().<List<String>>getProperty("labels")).containsExactlyInAnyOrder("Extra", "Item", "Thing");
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {name: 'C'}) RETURN labels(n) AS labels")) {
      assertThat(rs.next().<List<String>>getProperty("labels")).containsExactlyInAnyOrder("Item", "Thing");
    }
    // AN UNNAMED :ID COLUMN IS NOT KEPT AS A PROPERTY
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {name: 'A'}) RETURN keys(n) AS keys")) {
      assertThat(rs.next().<List<String>>getProperty("keys")).containsExactly("name");
    }
    assertThat(count("MATCH ({name: 'A'})-[:NEXT]->({name: 'B'})-[:NEXT]->({name: 'C'}) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void aNodeWithoutLabelsHasNone() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,:LABEL\n1,\n2,A\n");

    new Neo4jAdminCsvImporter(database).nodes(nodes).run();

    try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: '1'}) RETURN labels(n) AS labels")) {
      assertThat(rs.next().<List<String>>getProperty("labels")).isEmpty();
    }
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(2);
  }

  /** "1" and "01" are two nodes with string ids, also after a non-numeric id moved the id map to strings. */
  @Test
  void stringIdsKeepTheirSpelling() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1,one\n01,zero-one\n2,two\nx,ex\n");
    final File rels = text("rels.csv", ":START_ID,:END_ID,:TYPE,w:int\n1,2,R,1\n01,2,R,2\nx,1,R,3\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).nodes(nodes).relationships(rels).run();
    assertThat(stats.relationships()).isEqualTo(3);

    final Map<Long, String> startByWeight = new HashMap<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (a)-[r:R]->() RETURN r.w AS w, a.name AS name")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        startByWeight.put(row.getProperty("w"), row.getProperty("name"));
      }
    }
    assertThat(startByWeight).containsOnly(Map.entry(1L, "one"), Map.entry(2L, "zero-one"), Map.entry(3L, "ex"));
  }

  /** With the INTEGER id type "01" and "1" are the same node, and the id is stored as a number. */
  @Test
  void integerIdsAreNumbers() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1,one\n2,two\n");
    final File rels = text("rels.csv", ":START_ID,:END_ID,:TYPE\n01,2,R\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).idType(Neo4jAdminCsvImporter.IdType.INTEGER)
        .nodes(nodes).relationships(rels).run();
    assertThat(stats.relationships()).isEqualTo(1);

    try (final ResultSet rs = database.query("opencypher", "MATCH (a)-[:R]->(b) RETURN a.id AS a, b.name AS b")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("a")).isEqualTo(1L);
      assertThat(row.<String>getProperty("b")).isEqualTo("two");
    }
  }

  /** A row over the parser's own column limit failed with the parser's message: the dump of its settings, about 40 lines. */
  @Test
  void aRowOverTheColumnLimitIsReportedOnOneLine() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1" + ",x".repeat(600) + "\n");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("nodes.csv")
        .hasMessageContaining("a row can have at most 512 columns")
        .hasMessageNotContaining("Parser Configuration")
        .hasMessageNotContaining("\n");
  }

  @Test
  void extraColumnsFailUnlessIgnored() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1,one,surprise\n");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("has 3 columns, but its header has 2");

    database.drop();
    database = new DatabaseFactory(DB_PATH).create();

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).nodes(nodes).ignoreExtraColumns(true).run();
    assertThat(stats.nodes()).isEqualTo(1);
    assertThat(nodePropertyById("1", "name")).isEqualTo("one");
  }

  @Test
  void stringsAreKeptAsWrittenUnlessTrimmed() throws Exception {
    final File nodes = text("nodes.csv", "id:ID,name\n1,  padded  \n");

    new Neo4jAdminCsvImporter(database).nodes(nodes).run();
    assertThat(nodePropertyById("1", "name")).isEqualTo("  padded  ");

    database.drop();
    database = new DatabaseFactory(DB_PATH).create();

    new Neo4jAdminCsvImporter(database).nodes(nodes).trimStrings(true).run();
    assertThat(nodePropertyById("1", "name")).isEqualTo("padded");
  }

  @Test
  void readsOtherDelimitersAndAValueStartingWithHash() throws Exception {
    final File nodes = text("nodes.csv", "id:ID\tname\ttags:string[]\n1\t#not a comment\ta|b\n");

    new Neo4jAdminCsvImporter(database).nodes(nodes).delimiter('\t').arrayDelimiter('|').run();

    assertThat(nodePropertyById("1", "name")).isEqualTo("#not a comment");
    try (final ResultSet rs = database.query("sql", "SELECT tags FROM `~NO_LABEL~`")) {
      assertThat(rs.next().<List<Object>>getProperty("tags")).containsExactly("a", "b");
    }
  }

  @Test
  void refusesMalformedHeaders() throws Exception {
    assertHeaderRefused("rels.csv", false, ":START_ID,:TYPE\n", "needs a START_ID and an END_ID column");
    assertHeaderRefused("rels.csv", false, ":START_ID,:END_ID\n", "has no TYPE column");
    assertHeaderRefused("nodes.csv", true, "id:ID,location:point\n", "'point' is not supported");
    assertHeaderRefused("nodes.csv", true, "id:ID,x:bogus\n", "unknown type 'bogus'");
    assertHeaderRefused("nodes.csv", true, "id:ID,name,name:int\n", "'name' is declared twice");
    assertHeaderRefused("nodes.csv", true, "a:ID,b:ID\n", "more than one ID column");
    assertHeaderRefused("nodes.csv", true, "id:ID,:TYPE\n", "cannot have a TYPE column");
    assertHeaderRefused("nodes.csv", true, "id:ID,x:string(G)\n", "only ID, START_ID and END_ID columns take an id group");
  }

  @Test
  void aMissingFileIsAnIOExceptionAndWritesNothing() throws Exception {
    final File nodes = text("nodes.csv", "id:ID\n1\n");
    final File missing = new File(FIXTURES, "missing.csv");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).relationships(missing).run())
        .isInstanceOf(FileNotFoundException.class)
        .hasMessageContaining("missing.csv");
    assertThat(database.getSchema().getTypes()).isEmpty();
  }

  @Test
  void refusesToRunInsideACallerTransaction() throws Exception {
    final File nodes = text("nodes.csv", "id:ID\n1\n");
    database.begin();
    try {
      assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).run())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("transaction");
    } finally {
      database.rollback();
    }
  }

  /** The command line takes the options of neo4j-admin database import full. */
  @Test
  void commandLine() throws Exception {
    final File nodeHeader = text("nodes_headers.csv", "nodeId:ID,name\n");
    final File nodeData = gzip("nodes.csv.gzip", "1,a\n1,dup\n2,b\n");
    final File relHeader = text("rels_headers.csv", ":START_ID,:END_ID,note\n");
    final File relData = gzip("rels.csv.gzip", "1,2,\"\"\n");

    database.drop();
    database = null;

    final Neo4jAdminCsvImporter.Stats stats = Neo4jAdminCsvImporter.runCommandLine(new String[] {
        "--database=" + DB_PATH,
        "--nodes=Item=" + nodeHeader.getPath() + "," + nodeData.getPath(),
        "--relationships=LINKS=" + relHeader.getPath() + "," + relData.getPath(),
        "--skip-duplicate-nodes",
        "--ignore-empty-strings=true" });
    assertThat(stats.nodes()).isEqualTo(2);
    assertThat(stats.duplicateNodesSkipped()).isEqualTo(1);
    assertThat(stats.relationships()).isEqualTo(1);

    assertThatThrownBy(() -> Neo4jAdminCsvImporter.runCommandLine(new String[] { "--database=" + DB_PATH, "--nodes=" + nodeHeader.getPath() }))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("already exists");

    database = new DatabaseFactory(DB_PATH).open();
    assertThat(count("MATCH (:Item)-[:LINKS]->(:Item) RETURN count(*) AS c")).isEqualTo(1);
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:LINKS]->() RETURN keys(r) AS keys")) {
      assertThat(rs.next().<List<String>>getProperty("keys")).isEmpty();
    }
  }

  /**
   * The command line IPED's GraphImportRunner builds for neo4j-admin 4, with its args file of groups: values passed as
   * separate arguments, a resource-only option, every value quoted (a null property written as {@code ""}) and the rows
   * written before a new property showed up having fewer columns than the header written at the end.
   */
  @Test
  void ipedCommandLineAndArgsFile() throws Exception {
    final File nodeHeader = text("nodes_File_headers_1.csv", "nodeId:ID,label:LABEL,path:string,hash:string");
    final File nodeData = gzip("nodes_File_1.csv.gzip", "\"f1\",\"File;Evidence\",\"C:\\dir\\a.txt\"\r\n\"f2\",\"File\",\"\",\"abc\"\r\n");
    final File relHeader = text("relationships_CONTAINS_headers_1.csv", "start:START_ID,end:END_ID,type:TYPE,source:string,relId:string");
    final File relData = gzip("relationships_CONTAINS_1.csv.gzip", "\"f1\",\"f2\",\"CONTAINS\",\"\",\"r1\"\r\n");
    final File argsFile = text("import-args.txt",
        "--nodes=" + nodeHeader.getPath() + "," + nodeData.getPath() + "\r\n--relationships=" + relHeader.getPath() + "," + relData.getPath()
            + "\r\n");

    database.drop();
    database = null;

    final Neo4jAdminCsvImporter.Stats stats = Neo4jAdminCsvImporter.runCommandLine(new String[] {
        "--input-encoding", "utf-8", "--bad-tolerance", "0", "--database", DB_PATH, "--high-io", "true", "--ignore-empty-strings", "true",
        "--skip-duplicate-nodes", "true", "@" + argsFile.getPath() });
    assertThat(stats.nodes()).isEqualTo(2);
    assertThat(stats.relationships()).isEqualTo(1);

    database = new DatabaseFactory(DB_PATH).open();
    assertThat(nodeProperty("f1", "path")).isEqualTo("C:\\dir\\a.txt");
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {nodeId: 'f1'}) RETURN labels(n) AS labels, keys(n) AS keys")) {
      final Result row = rs.next();
      assertThat(row.<List<String>>getProperty("labels")).containsExactlyInAnyOrder("Evidence", "File");
      assertThat(row.<List<String>>getProperty("keys")).containsExactlyInAnyOrder("nodeId", "path");
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {nodeId: 'f2'}) RETURN keys(n) AS keys")) {
      assertThat(rs.next().<List<String>>getProperty("keys")).containsExactlyInAnyOrder("nodeId", "hash");
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (a)-[r:CONTAINS]->(b) RETURN a.nodeId AS a, b.nodeId AS b, keys(r) AS keys")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("a")).isEqualTo("f1");
      assertThat(row.<String>getProperty("b")).isEqualTo("f2");
      assertThat(row.<List<String>>getProperty("keys")).containsExactly("relId");
    }
  }

  /**
   * With --overwrite-destination the existing database is dropped only once every option, file and header checked out: an
   * unknown option, a missing file or a malformed header leave it as it was.
   */
  @Test
  void commandLineKeepsTheDestinationWhenTheInputIsInvalid() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE Existing");
    database.close();
    database = null;

    final File nodes = text("nodes.csv", "id:ID\n1\n");
    final File badHeader = text("bad.csv", "id:ID,x:bogus\n1,2\n");

    assertThatThrownBy(() -> Neo4jAdminCsvImporter.runCommandLine(
        new String[] { "--database=" + DB_PATH, "--overwrite-destination", "--nodes=" + nodes.getPath(), "--delimeter=," }))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("--delimeter");
    assertThatThrownBy(() -> Neo4jAdminCsvImporter.runCommandLine(
        new String[] { "--database=" + DB_PATH, "--force", "--nodes=" + nodes.getPath() + "," + new File(FIXTURES, "missing.csv").getPath() }))
        .isInstanceOf(FileNotFoundException.class);
    assertThatThrownBy(() -> Neo4jAdminCsvImporter.runCommandLine(
        new String[] { "--database=" + DB_PATH, "--overwrite-destination", "--nodes=" + badHeader.getPath() }))
        .isInstanceOf(ImportException.class).hasMessageContaining("bogus");

    database = new DatabaseFactory(DB_PATH).open();
    assertThat(database.getSchema().existsType("Existing")).isTrue();
  }

  /** In an args file, "--nodes Person=nodes.csv" is the same group as "--nodes=Person=nodes.csv". */
  @Test
  void argsFileValueWithAnEqualsSign() throws Exception {
    final File people = text("people.csv", "id:ID,name\n1,Alice\n");
    final File movies = text("movies.csv", "id:ID(M),title\n1,Matrix\n");
    final File argsFile = text("args.txt", "--nodes Person=" + people.getPath() + "\n--nodes=Movie=" + movies.getPath() + "\n");

    assertThat(Neo4jAdminCsvImporter.expandArgumentFiles(new String[] { "@" + argsFile.getPath() })).containsExactly("--nodes",
        "Person=" + people.getPath(), "--nodes=Movie=" + movies.getPath());

    database.drop();
    database = null;
    final Neo4jAdminCsvImporter.Stats stats = Neo4jAdminCsvImporter.runCommandLine(
        new String[] { "--database=" + DB_PATH, "@" + argsFile.getPath() });
    assertThat(stats.nodes()).isEqualTo(2);

    database = new DatabaseFactory(DB_PATH).open();
    assertThat(count("MATCH (n:Person {name: 'Alice'}) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:Movie {title: 'Matrix'}) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void badToleranceBoundsTheSkippedRelationships() throws Exception {
    final File nodes = text("nodes.csv", "id:ID\n1\n");
    final File rels = text("rels.csv", ":START_ID,:END_ID,:TYPE\n1,2,R\n1,3,R\n1,1,R\n");

    assertThatThrownBy(() -> new Neo4jAdminCsvImporter(database).nodes(nodes).relationships(rels).badTolerance(1).run())
        .isInstanceOf(ImportException.class)
        .hasMessageContaining("More than 1 bad relationships");

    database.drop();
    database = new DatabaseFactory(DB_PATH).create();

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).nodes(nodes).relationships(rels).badTolerance(2).run();
    assertThat(stats.badRelationshipsSkipped()).isEqualTo(2);
    assertThat(stats.relationships()).isEqualTo(1);
  }

  @Test
  void autoSkipSubsequentHeaders() throws Exception {
    final File nodes1 = text("nodes1.csv", "id:ID,name\n1,a\n");
    final File nodes2 = text("nodes2.csv", "id:ID,name\n2,b\n");

    final Neo4jAdminCsvImporter.Stats stats = new Neo4jAdminCsvImporter(database).nodes(nodes1, nodes2).autoSkipSubsequentHeaders(true).run();
    assertThat(stats.nodes()).isEqualTo(2);
    assertThat(count("MATCH (n {id: 'id:ID'}) RETURN count(n) AS c")).isZero();

    database.drop();
    database = new DatabaseFactory(DB_PATH).create();

    // WITHOUT THE OPTION THE REPEATED HEADER IS A ROW, AS IN neo4j-admin
    assertThat(new Neo4jAdminCsvImporter(database).nodes(nodes1, nodes2).run().nodes()).isEqualTo(3);
  }

  private void assertHeaderRefused(final String fileName, final boolean nodes, final String header, final String message) throws IOException {
    final File file = text(fileName, header);
    final Neo4jAdminCsvImporter importer = new Neo4jAdminCsvImporter(database);
    if (nodes)
      importer.nodes(file);
    else
      importer.relationships(file);
    assertThatThrownBy(importer::run).isInstanceOf(ImportException.class).hasMessageContaining(message);
    // NOTHING WAS WRITTEN: THE HEADERS ARE CHECKED BEFORE THE FIRST ROW
    assertThat(database.getSchema().getTypes()).isEmpty();
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private Object nodeProperty(final String nodeId, final String property) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {nodeId: $id}) RETURN n[$p] AS v", Map.of("id", nodeId, "p", property))) {
      return rs.next().getProperty("v");
    }
  }

  private Object nodePropertyById(final String id, final String property) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: $id}) RETURN n[$p] AS v", Map.of("id", id, "p", property))) {
      return rs.next().getProperty("v");
    }
  }

  private static File text(final String name, final String content) throws IOException {
    final File file = new File(FIXTURES, name);
    Files.writeString(file.toPath(), content, StandardCharsets.UTF_8);
    return file;
  }

  private static File gzip(final String name, final String content) throws IOException {
    final File file = new File(FIXTURES, name);
    try (final OutputStream out = new GZIPOutputStream(new FileOutputStream(file))) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    }
    return file;
  }

  private static File zip(final String name, final String content) throws IOException {
    final File file = new File(FIXTURES, name);
    try (final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(file))) {
      out.putNextEntry(new ZipEntry("data.csv"));
      out.write(content.getBytes(StandardCharsets.UTF_8));
      out.closeEntry();
    }
    return file;
  }
}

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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for openCypher LOAD CSV: the row context of file() and linenumber(), a MATCH after LOAD CSV and
 * LOAD CSV inside a CALL with UNION.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherLoadCsvRegressionTest {
  /**
   * Issue #8908: the engine and HTTP always ran this query correctly; the reported failure was the Bolt executor
   * answering it itself. This guards the engine side of that parity (the Bolt fix is covered in the bolt module).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CallUnionLoadCsvScope {
    private Database database;
    private String   url;

    @BeforeEach
    void setUp() throws IOException {
      final File csv = new File("./target/databases/cypher-8908/arcade-load.csv");
      csv.getParentFile().mkdirs();
      try (final PrintWriter writer = new PrintWriter(csv, StandardCharsets.UTF_8)) {
        writer.println("value");
        writer.println("a");
        writer.println("b");
      }
      url = csv.getAbsolutePath();

      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-8908/db");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #8908
    @Test
    void scopedCallUnionThenWhereThenLoadCsvThenWith() {
      assertThat(run("""
          CALL (*) {
            RETURN null AS x
            UNION
            CALL db.propertyKeys() YIELD propertyKey
            RETURN null AS x
          }
          WITH x
          WHERE x IS NULL
          LOAD CSV FROM '%s' AS row
          WITH x, row
          RETURN x
          """.formatted(url))).hasSize(3).containsOnlyNulls();
    }

    // Regression: #8908
    @Test
    void simplerShapesKeepWorking() {
      assertThat(run("""
          CALL (*) { RETURN null AS x }
          WITH x
          LOAD CSV FROM '%s' AS row
          WITH x, row
          RETURN x
          """.formatted(url))).hasSize(3).containsOnlyNulls();
      assertThat(run("""
          CALL (*) { RETURN null AS x UNION RETURN null AS x }
          LOAD CSV FROM '%s' AS row
          WITH x, row
          RETURN x
          """.formatted(url))).hasSize(3).containsOnlyNulls();
    }

    // Regression: #8908
    @Test
    void sameQueryThroughCommandAnswersTheSameRows() {
      assertThat(runCommand("""
          CALL (*) {
            RETURN null AS x
            UNION
            CALL db.propertyKeys() YIELD propertyKey
            RETURN null AS x
          }
          WITH x
          WHERE x IS NULL
          LOAD CSV FROM '%s' AS row
          WITH x, row
          RETURN x
          """.formatted(url))).hasSize(3).containsOnlyNulls();
    }

    private List<Object> runCommand(final String cypher) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty("x"));
      }
      return values;
    }

    private List<Object> run(final String cypher) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", cypher)) {
        while (resultSet.hasNext()) {
          final Result result = resultSet.next();
          values.add(result.getProperty("x"));
        }
      }
      return values;
    }
  }

  /**
   * Regression tests for #11771: in {@code LOAD CSV ... AS row MATCH (n {id: row.id})} the cost-based optimizer ran the MATCH
   * before LOAD CSV bound {@code row}, so a read returned no rows and a CREATE / SET / MERGE wrote nothing, with no error.
   * Every clause that precedes a MATCH now keeps the statement on the ordered plan, not only WITH and UNWIND (#11586): a write
   * before a later MATCH included ({@code MATCH ... CREATE ... MATCH}, which missed the node it had just created). The first
   * read is checked against the same statement with a neutral {@code WITH row}, which always kept the clauses in order.
   */
  @Nested
  class LoadCsvMatch extends TestHelper {

    private String ids;
    private String rels;

    @Override
    protected void beginTest() {
      try {
        final Path dir = Files.createDirectories(Path.of("./target/test-data/cypher-loadcsv-11771"));
        final Path idsFile = dir.resolve("ids.csv");
        final Path relsFile = dir.resolve("rels.csv");
        Files.writeString(idsFile, "id\n2\n3\n");
        Files.writeString(relsFile, "src,dst\n1,2\n2,3\n");
        ids = idsFile.toAbsolutePath().toUri().toString();
        rels = relsFile.toAbsolutePath().toUri().toString();
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2}), (:P {id: 3})"));
    }

    // Regression: #11771
    @Test
    void aMatchAfterLoadCsvReadsTheRowInWhere() {
      final String q = "LOAD CSV WITH HEADERS FROM '" + ids + "' AS row MATCH (b:P) WHERE b.id = toInteger(row.id) RETURN b.id AS v ORDER BY v";
      assertThat(values(q)).isEqualTo(List.of(2L, 3L));
      assertThat(values(q.replace(" AS row ", " AS row WITH row "))).isEqualTo(List.of(2L, 3L));
    }

    // Regression: #11771
    @Test
    void aMatchAfterLoadCsvReadsTheRowInAnInlineMap() {
      final String q = "LOAD CSV WITH HEADERS FROM '" + ids + "' AS row MATCH (b:P {id: toInteger(row.id)}) RETURN b.id AS v ORDER BY v";
      assertThat(values(q)).isEqualTo(List.of(2L, 3L));
    }

    // Regression: #11771
    @Test
    void aMatchBeforeAndAfterLoadCsv() {
      final String q = "MATCH (a:P {id: 1}) LOAD CSV WITH HEADERS FROM '" + ids
          + "' AS row MATCH (b:P) WHERE b.id = toInteger(row.id) RETURN a.id * 10 + b.id AS v ORDER BY v";
      assertThat(values(q)).isEqualTo(List.of(12L, 13L));
    }

    // Regression: #11771
    @Test
    void createAfterLoadCsvMatchWritesEveryRow() {
      database.transaction(() -> database.command("opencypher", "LOAD CSV WITH HEADERS FROM '" + rels
          + "' AS row MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) CREATE (a)-[:R]->(b)"));
      assertThat(values("MATCH (a:P)-[:R]->(b:P) RETURN a.id * 10 + b.id AS v ORDER BY v")).isEqualTo(List.of(12L, 23L));
    }

    // Regression: #11771
    @Test
    void setAfterLoadCsvMatchWritesEveryRow() {
      database.transaction(() -> database.command("opencypher",
          "LOAD CSV WITH HEADERS FROM '" + rels + "' AS row MATCH (a:P) WHERE a.id = toInteger(row.src) SET a.seen = true"));
      assertThat(values("MATCH (a:P) WHERE a.seen RETURN a.id AS v ORDER BY v")).isEqualTo(List.of(1L, 2L));
    }

    // Regression: #11771
    @Test
    void mergeAfterLoadCsvMatchWritesEveryRow() {
      database.transaction(() -> database.command("opencypher", "LOAD CSV WITH HEADERS FROM '" + rels
          + "' AS row MATCH (a:P {id: toInteger(row.src)}) MERGE (a)-[:M]->(:Q {id: toInteger(row.dst)})"));
      assertThat(values("MATCH (a:P)-[:M]->(q:Q) RETURN a.id * 10 + q.id AS v ORDER BY v")).isEqualTo(List.of(12L, 23L));
    }

    // Regression: #11771
    @Test
    void aWriteAfterMatchThenLoadCsvReadsTheRow() {
      // MATCH, then LOAD CSV, then a write: the optimizer chained the CREATE before LOAD CSV bound row
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P {id: 1}) LOAD CSV WITH HEADERS FROM '" + ids + "' AS row CREATE (a)-[:R]->(:Q {id: toInteger(row.id)})"));
      assertThat(values("MATCH (a:P)-[:R]->(q:Q) RETURN a.id * 10 + q.id AS v ORDER BY v")).isEqualTo(List.of(12L, 13L));
    }

    // Regression: #11771
    @Test
    void aMatchAfterAWriteSeesTheWrite() {
      // Every non-MATCH clause before a MATCH keeps the statement in order, a write included
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P {id: 1}) CREATE (:Q {id: 7}) WITH a MATCH (q:Q) CREATE (a)-[:R]->(q)"));
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P {id: 2}) CREATE (:Q {id: 8}) MATCH (q:Q {id: 8}) CREATE (a)-[:R]->(q)"));
      assertThat(values("MATCH (a:P)-[:R]->(q:Q) RETURN a.id * 10 + q.id AS v ORDER BY v")).isEqualTo(List.of(17L, 28L));
    }

    // Regression: #11771
    @Test
    void aCountAfterLoadCsvMatchCountsEveryRow() {
      database.transaction(() -> database.command("opencypher", "MATCH (a:P {id: 1}), (b:P {id: 2}) CREATE (a)-[:R]->(b)"));
      final String load = "LOAD CSV WITH HEADERS FROM '" + ids + "' AS row ";
      // two CSV rows, so every count is twice the graph's
      assertThat(values(load + "MATCH (n:P) RETURN count(n) AS v")).isEqualTo(List.of(6L));
      assertThat(values(load + "MATCH (n:P) RETURN count(*) AS v")).isEqualTo(List.of(6L));
      assertThat(values(load + "MATCH (a:P)-[:R]->(b) RETURN count(b) AS v")).isEqualTo(List.of(2L));
      assertThat(values(load + "MATCH (a:P)-[:R]->(b) RETURN a.id AS k, count(b) AS v")).isEqualTo(List.of(2L));
      assertThat(values(load + "MATCH (n:P) WHERE n.id = toInteger(row.id) RETURN count(n) AS v")).isEqualTo(List.of(2L));
    }

    // Regression: #11771
    @Test
    void aMatchAfterLoadCsvIsPlannedInOrder() {
      // The rows of the LOAD CSV are the input of the MATCH, which looks each node up by the value of its row (#15778)
      assertThat(explain("LOAD CSV WITH HEADERS FROM '" + ids + "' AS row MATCH (b:P) WHERE b.id = toInteger(row.id) RETURN b.id"))
          .contains("Cost-Based Query Optimizer for runs of MATCH clauses").contains("InputRows");
    }

    // Regression: #11771
    @Test
    void aWriteAfterAMatchStaysOnTheOptimizer() {
      // Control: the gate must not push plain MATCH ... CREATE ... SET shapes off the optimizer.
      assertThat(explain("MATCH (a:P) WHERE a.id = 1 CREATE (a)-[:R]->(:Q {id: 9}) SET a.seen = true")).contains("Cost-Based");
      assertThat(explain("MATCH (a:P) WHERE a.id = 1 RETURN a.id")).contains("Cost-Based");
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private List<Long> values(final String query) {
      final List<Long> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().<Number>getProperty("v").longValue());
      }
      return out;
    }
  }

  /**
   * Issue #6402: {@code file()} and {@code linenumber()} answered correctly in a projection and {@code null} in a
   * {@code WHERE} predicate, because the LOAD CSV row context was lifted onto the {@link
   * com.arcadedb.query.sql.executor.CommandContext} by {@code ExpressionEvaluator} - the path a projection takes -
   * and by nothing on the AST path a predicate takes.
   * <p>
   * The shape of the test is the one {@code CypherArithmeticEvaluatorParityTest} uses: the same expression in a
   * projection and in a predicate, asserted to answer identically. What made it worth a test rather than a fix is
   * that two predicate forms disagreed with <i>each other</i> in the same clause position - {@code linenumber()}
   * was null enough for {@code IS NOT NULL} to reject every row and non-null enough for {@code > 1} to keep two -
   * so no reading of Cypher makes both answers right, and asserting one form would not have caught the other.
   * <p>
   * Neo4j, the openCypher reference implementation, documents both functions as usable anywhere in the query
   * following {@code LOAD CSV}, predicates included.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LoadCsvRowContextInPredicate {
    private Database database;
    private String   url;

    @BeforeEach
    void setUp() throws IOException {
      final File csv = new File("./target/databases/cypher-loadcsv-6402/people.csv");
      csv.getParentFile().mkdirs();
      try (final PrintWriter writer = new PrintWriter(csv, "UTF-8")) {
        writer.println("name,age");
        writer.println("alice,30");
        writer.println("bob,40");
      }
      url = csv.getAbsolutePath();

      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-loadcsv-6402/db");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The matrix: the same call, in a projection and in each predicate form
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6402
    @Test
    void fileAnswersTheSameInAProjectionAndInEveryPredicateForm() {
      assertThat(rows("RETURN file() AS r")).hasSize(3).allMatch(url::equals);

      // Every row of the file has a file(), so every predicate form must keep all three.
      assertThat(rows("WITH row WHERE file() IS NOT NULL RETURN 1 AS r")).hasSize(3);
      assertThat(rows("WITH row WHERE file() = '" + url + "' RETURN 1 AS r")).hasSize(3);
      assertThat(rows("WITH row WHERE file() IS NOT NULL AND linenumber() > 0 RETURN 1 AS r")).hasSize(3);
      assertThat(rows("WITH row WHERE NOT file() IS NULL RETURN 1 AS r")).hasSize(3);
      assertThat(rows("WITH row WHERE file() IS NULL RETURN 1 AS r")).isEmpty();
    }

    /** The condition reads no variable, and yet each row has its own answer. */
    @Test
    void lineNumberAnswersInTheConditionOfAMatch() {
      database.getSchema().createVertexType("LineNode").createProperty("k", Type.INTEGER);
      database.getSchema().createEdgeType("LineEdge").createProperty("k", Type.INTEGER);
      database.getSchema().getType("LineNode").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
      database.getSchema().getType("LineEdge").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
      database.transaction(() -> database.command("opencypher",
          "UNWIND [1, 2, 3, 4] AS k CREATE (:LineNode {k: k})-[:LineEdge {k: k}]->(:LineNode {k: k + 10})").close());

      final SoftAssertions softly = new SoftAssertions();
      softly.assertThat(rows("MATCH (n:LineNode {k: 1}) WHERE linenumber() = 2 RETURN linenumber() AS r")).containsExactly(2);
      softly.assertThat(rows("MATCH (n:LineNode {k: 1}) WHERE linenumber() > 1 AND n.k > 0 RETURN linenumber() AS r")).containsExactly(2, 3);
      softly.assertThat(rows("MATCH (n:LineNode {k: 1}) WHERE file() IS NULL RETURN linenumber() AS r")).isEmpty();
      softly.assertThat(rows("WITH row MATCH (n:LineNode {k: 1}) WHERE linenumber() <> 2 RETURN linenumber() AS r")).containsExactly(1, 3);
      softly.assertThat(rows("MATCH (n:LineNode {k: linenumber()}) RETURN n.k AS r")).containsExactly(1, 2, 3);
      softly.assertThat(rows("MATCH (n:LineNode) WHERE n.k = linenumber() RETURN n.k AS r")).containsExactly(1, 2, 3);
      softly.assertThat(rows("MATCH (n:LineNode) WHERE n.k IN [linenumber()] RETURN n.k AS r")).containsExactly(1, 2, 3);
      softly.assertThat(rows("MATCH (n:LineNode) WHERE n.k > linenumber() AND n.k < 5 RETURN n.k AS r")).containsExactlyInAnyOrder(2, 3, 4, 3, 4, 4);
      softly.assertThat(rows("MATCH ()-[e:LineEdge {k: linenumber()}]->() RETURN e.k AS r")).containsExactly(1, 2, 3);
      softly.assertThat(rows("MATCH ()-[e:LineEdge]->() WHERE e.k = linenumber() RETURN e.k AS r")).containsExactly(1, 2, 3);
      softly.assertThat(rows("OPTIONAL MATCH (n:LineNode {k: 1}) WHERE linenumber() = 2 RETURN n.k AS r")).containsExactly(null, 1, null);
      // Read by a later clause, off the rows of a planned MATCH
      softly.assertThat(rows("MATCH (n:LineNode {k: 1})-[:LineEdge]->(m) RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      softly.assertAll();
    }

    // Regression: #6402
    @Test
    void lineNumberAnswersTheSameInAProjectionAndInEveryPredicateForm() {
      assertThat(rows("RETURN linenumber() AS r")).containsExactly(1, 2, 3);

      assertThat(rows("WITH row WHERE linenumber() IS NOT NULL RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      // Skipping the header this way is the single most common LOAD CSV idiom.
      assertThat(rows("WITH row WHERE linenumber() > 1 RETURN linenumber() AS r")).containsExactly(2, 3);
      assertThat(rows("WITH row WHERE linenumber() > 1 AND linenumber() IS NOT NULL RETURN linenumber() AS r"))
          .containsExactly(2, 3);
      assertThat(rows("WITH row WHERE linenumber() >= 1 RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      assertThat(rows("WITH row WHERE linenumber() > 5 RETURN linenumber() AS r")).isEmpty();
    }

    // Regression: #6402
    @Test
    void theRowContextSurvivesAProjectionThatDoesNotNameIt() {
      // A projection keeps only what it names, so after `WITH row` the context used to be gone - and, because the
      // two functions read a context variable no later row reset, every row answered with the line number of
      // whichever row happened to be evaluated last.
      assertThat(rows("WITH row RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      assertThat(rows("WITH row AS renamed RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      assertThat(rows("WITH row RETURN file() AS r")).hasSize(3).allMatch(url::equals);
      assertThat(rows("WITH row, linenumber() AS ln WITH ln RETURN ln AS r")).containsExactly(1, 2, 3);
    }

    // Regression: #6402
    @Test
    void theRowContextSurvivesAProjectionThatDropsRowEntirely() {
      // The deliberate reading, pinned per code review: file()/linenumber() are a property of the query's
      // position relative to LOAD CSV, not of row still being in scope - the same way count(*) needs no variable
      // bound. "WITH 1 AS x" drops row from scope entirely and must not turn the functions off.
      assertThat(rows("WITH 1 AS x RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      assertThat(rows("WITH 1 AS x RETURN file() AS r")).hasSize(3).allMatch(url::equals);
    }

    // ---------------------------------------------------------------------------------------------------------
    // The context is execution state, so it does not become a column of its own
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6402
    @Test
    void theRowContextIsNotProjectedByReturnStar() {
      for (final String query : new String[] { "RETURN *", "WITH * RETURN *", "WITH row RETURN *" })
        try (final ResultSet resultSet = database.query("opencypher", load(query))) {
          while (resultSet.hasNext()) {
            final Result result = resultSet.next();
            assertThat(result.getPropertyNames())
                .as("%s must project the query's own variables and nothing else", query)
                .containsExactly("row");
          }
        }
    }

    // ---------------------------------------------------------------------------------------------------------

    private String load(final String tail) {
      return "LOAD CSV FROM '" + url + "' AS row " + tail;
    }

    private List<Object> rows(final String tail) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", load(tail))) {
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty("r"));
      }
      return values;
    }
  }

  /**
   * Issue #7182: a query that rebuilt each LOAD CSV row through a map, {@code collect} and {@code UNWIND} got
   * {@code null} from {@code file()}, where the same query without the round trip got the CSV URL.
   * <p>
   * <b>That much is not a bug, and this test pins it as the answer.</b> {@code file()} and {@code linenumber()} are
   * functions of the row, and an aggregating clause does not carry a row through - it folds many into one. Neo4j,
   * the openCypher reference implementation, reads both functions off a {@code ResourceLinenumber} stamped on the
   * row by {@code LoadCSVPipe}, and its aggregation tables build their output row with {@code QueryState.newRow},
   * which starts from the query's initial row and so carries no stamp. {@code file()} is therefore {@code null}
   * after {@code WITH collect(...)} in Neo4j too, and {@code null} for the rest of the query, because the
   * {@code UNWIND} that expands the list back out copies a row that never had the context. Preserving it would also
   * have to answer what {@code linenumber()} means for one row folded out of three, and there is no answer.
   * <p>
   * <b>What the report did surface is one clause where the context was lost and Neo4j keeps it:</b> {@code WITH}
   * with an {@code ORDER BY}. That form defers SKIP/LIMIT and emits a merged scope for the sort to read, which a
   * {@code VariableProjectionStep} then strips back to the projected variables - and the strip took the row context
   * with it. So {@code WITH row ORDER BY row RETURN file()} answered {@code null} while {@code WITH row RETURN
   * file()} answered the file, and {@code RETURN file() ORDER BY ...} answered the file as well: three spellings of
   * the same thing, one of them disagreeing. Neo4j sorts the rows it was handed rather than building new ones, so
   * nothing is lost across its sort.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LoadCsvRowContextThroughCollect {
    private Database database;
    private String   url;

    @BeforeEach
    void setUp() throws IOException {
      final File csv = new File("./target/databases/cypher-loadcsv-7182/arcade-load.csv");
      csv.getParentFile().mkdirs();
      try (final PrintWriter writer = new PrintWriter(csv, "UTF-8")) {
        writer.println("id,name");
        writer.println("load_1,Loaded Alice");
        writer.println("load_2,Loaded Bob");
      }
      url = csv.getAbsolutePath();

      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-loadcsv-7182/db");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The bug the report uncovered: ORDER BY on a WITH was the one projection form that lost the context
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #7182
    @Test
    void theRowContextSurvivesAWithThatCarriesAnOrderBy() {
      // The control: the same projection without the ORDER BY has answered correctly since issue #6402.
      assertThat(rows("WITH row RETURN file() AS r")).hasSize(3).allMatch(url::equals);

      assertThat(rows("WITH row ORDER BY linenumber() RETURN file() AS r")).hasSize(3).allMatch(url::equals);
      assertThat(rows("WITH row ORDER BY row RETURN file() AS r")).hasSize(3).allMatch(url::equals);
      // A second WITH after the sorted one must still see it: the context has to be on the row, not merely
      // left behind on the command context by whatever was evaluated last.
      assertThat(rows("WITH row ORDER BY row WITH row RETURN file() AS r")).hasSize(3).allMatch(url::equals);
    }

    // Regression: #7182
    @Test
    void theLineNumberFollowsTheRowAcrossTheSort() {
      // Not just "non-null": the value has to travel with its own row, so a descending sort has to hand back the
      // line numbers in descending order rather than three copies of whichever row was evaluated last.
      assertThat(rows("WITH row ORDER BY linenumber() DESC RETURN linenumber() AS r")).containsExactly(3, 2, 1);
      assertThat(rows("WITH row ORDER BY linenumber() RETURN linenumber() AS r")).containsExactly(1, 2, 3);
      assertThat(rows("WITH row ORDER BY linenumber() DESC LIMIT 2 RETURN linenumber() AS r")).containsExactly(3, 2);
      assertThat(rows("WITH row ORDER BY linenumber() DESC SKIP 1 RETURN linenumber() AS r")).containsExactly(2, 1);
    }

    // Regression: #7182
    @Test
    void theRowContextIsStillNotProjectedByReturnStarAfterASort() {
      // It rides through the strip as execution state, so it must not surface as a column of its own (issue #5444).
      try (final ResultSet resultSet = database.query("opencypher", load("WITH row ORDER BY row RETURN *"))) {
        while (resultSet.hasNext()) {
          final Result result = resultSet.next();
          assertThat(result.getPropertyNames()).containsExactly("row");
        }
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The report's own two queries: the difference between them is Neo4j's, and stays
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #7182
    @Test
    void theReportedLeftQueryAnswersTheFile() {
      // The report's own query, quoted as it was filed.
      assertThat(query("""
          CALL () { RETURN ['x'] AS carrier }
          WITH carrier LIMIT 1
          LOAD CSV FROM '%s' AS row FIELDTERMINATOR ','
          RETURN row, file() AS r, carrier
          """.formatted(url))).hasSize(3).allMatch(url::equals);
    }

    // Regression: #7182
    @Test
    void theReportedRightQueryAnswersNullBecauseAggregationEndsTheRowContext() {
      // The report's second query, quoted as it was filed. Neo4j answers null here too: its aggregation table
      // builds the output row with QueryState.newRow, which carries no ResourceLinenumber, and the UNWIND
      // downstream copies that contextless row. Asserted rather than fixed, so that a later change to the
      // carry-over has to come past this test on purpose.
      assertThat(query("""
          CALL () { RETURN ['x'] AS carrier }
          WITH carrier LIMIT 1
          LOAD CSV FROM '%s' AS row FIELDTERMINATOR ','
          WITH {carrier: carrier, row: row} AS row1
          WITH collect(row1) AS rows1
          UNWIND rows1 AS row1
          WITH row1.carrier AS carrier, row1.row AS row
          RETURN row, file() AS r, carrier
          """.formatted(url))).hasSize(3).containsOnlyNulls();
    }

    // Regression: #7182
    @Test
    void everyAggregatingClauseEndsTheRowContextTheSameWay() {
      assertThat(rows("WITH collect(row) AS rows UNWIND rows AS row RETURN file() AS r")).containsOnlyNulls();
      assertThat(rows("WITH collect(row) AS rows UNWIND rows AS row RETURN linenumber() AS r")).containsOnlyNulls();
      assertThat(rows("WITH count(*) AS c RETURN file() AS r")).containsOnlyNulls();
      assertThat(rows("WITH row, count(*) AS c RETURN file() AS r")).containsOnlyNulls();
    }

    // ---------------------------------------------------------------------------------------------------------

    private String load(final String tail) {
      return "LOAD CSV FROM '" + url + "' AS row " + tail;
    }

    private List<Object> rows(final String tail) {
      return query(load(tail));
    }

    /** Collects the {@code r} column of a whole query, for the two cases quoted from the report verbatim. */
    private List<Object> query(final String cypher) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", cypher)) {
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty("r"));
      }
      return values;
    }
  }
}

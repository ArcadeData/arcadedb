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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.CreatePropertyAttributeStatement;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.RecordAttribute;
import com.arcadedb.query.sql.parser.SuffixIdentifier;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Property;
import com.arcadedb.serializer.JsonGraphSerializer;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for SQL statements that are the caller's mistake: each is refused with an exception of the family every
 * protocol answers as a client error (HTTP 400) and a message that names the mistake, never as a server fault.
 */
class SqlCallerMistakesTest extends TestHelper {
  /*
   * Issue #11850: statements with a user error answered HTTP 500. The engine side of it: {@code @rid} read while an INSERT builds
   * the record threw a {@code NullPointerException}, a record holding itself overflowed the stack when its JSON was written (and
   * an INSERT stored a link to a position that does not exist), and the refusals of a statement's text were raised as plain
   * {@code CommandExecutionException}s, which every protocol reports as a server fault. Each is now null, a link, or a client
   * error of the family the HTTP layer answers with a 400.
   */
  private void createStatementErrorsSchema() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.i INTEGER");
    database.command("sql", "CREATE PROPERTY V.s STRING");
    database.command("sql", "CREATE INDEX ON V (i) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON V (s) FULL_TEXT");
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE EDGE TYPE K");
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO V SET i = ?, s = ?", i, "s " + i + " word");
      database.command("sql", "INSERT INTO D SET x = 1");
      database.command("opencypher", "CREATE (a:P {i: 1})-[:K]->(b:P {i: 2})");
    });
  }

  // Regression: #11850
  @Test
  void ridReadWhileAnInsertBuildsTheRecordIsNull() {
    createStatementErrorsSchema();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "INSERT INTO D SET m = @rid")) {
        final Result row = rs.next();
        assertThat(row.getIdentity()).isPresent();
        assertThat(row.<Object>getProperty("m")).isNull();
        assertThat(row.hasProperty("m")).isTrue();
      }
      try (final ResultSet rs = database.command("sql", "INSERT INTO V SET z = @rid")) {
        assertThat(rs.next().<Object>getProperty("z")).isNull();
      }
    });
  }

  // Regression: #11850
  @Test
  void aRecordCannotLinkItselfBeforeItIsSaved() {
    createStatementErrorsSchema();
    final long before = countD();
    // the link was stored as #<bucket>:-1, a position that is no record
    for (final String insert : new String[] { "INSERT INTO D SET s = @this", "INSERT INTO D SET s = [1, @this]",
        "INSERT INTO D SET s = {'k': @this}" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", insert).close())).as(insert)
          .isInstanceOf(ValidationException.class).hasMessageContaining("cannot hold a link to itself before it is saved");

    // the same through the Java API
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = database.newDocument("D");
      doc.set("me", doc);
      doc.save();
    })).isInstanceOf(ValidationException.class);

    assertThat(countD()).isEqualTo(before);
  }

  // Regression: #11850
  /**
   * The refusal of a provisional link is only for a record object holding itself while it is created: every legitimate way of
   * linking records created in the same transaction still writes real RIDs (the review of #12412 asked for the evidence).
   */
  @Test
  void linksBetweenRecordsCreatedInOneTransactionAreStillStored() {
    createStatementErrorsSchema();
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      // vertices and an edge through the Java API, all new in this transaction
      final MutableVertex a = database.newVertex("P").set("i", 100).save();
      final MutableVertex b = database.newVertex("P").set("i", 101).save();
      final MutableEdge edge = a.newEdge("K", b);
      // a document linking records saved earlier in the transaction, and holding an embedded document
      final MutableDocument doc = database.newDocument("D");
      doc.set("vertex", a).set("edge", edge).set("list", List.of(a, b));
      doc.newEmbeddedDocument("D", "embedded").set("x", 1);
      doc.save();
      // a record saved first, then linked to itself by an update in the same transaction
      final MutableDocument self = database.newDocument("D").save();
      self.set("me", self).save();
      rids.add(doc.getIdentity());
      rids.add(a.getIdentity());
      rids.add(edge.getIdentity());
      rids.add(self.getIdentity());
    });

    database.transaction(() -> {
      final Document doc = rids.get(0).asDocument();
      assertThat(doc.get("vertex")).isEqualTo(rids.get(1));
      assertThat(doc.get("edge")).isEqualTo(rids.get(2));
      assertThat(doc.getEmbedded("embedded").getInteger("x")).isEqualTo(1);
      assertThat(rids.get(3).asDocument().get("me")).isEqualTo(rids.get(3));
      assertThat(rids.get(1).asVertex().countEdges(Vertex.DIRECTION.OUT, "K")).isEqualTo(1);
    });
  }

  // Regression: #11850
  /** A record held inside a map of its own, written through every JSON writer (review of #12412). */
  @Test
  void aRecordHeldInAMapOfItselfIsWrittenAsItsRid() {
    createStatementErrorsSchema();
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("D").save();
      doc.set("m", Map.of("back", doc)).save();
      final String rid = doc.getIdentity().toString();
      assertThat(JsonGraphSerializer.createJsonGraphSerializer().serializeGraphElement(doc).getJSONObject("p").getJSONObject("m")
          .getString("back")).isEqualTo(rid);
      assertThat(JsonSerializer.createJsonSerializer().serializeDocument(doc).getJSONObject("m").getString("back")).isEqualTo(rid);
      assertThat(doc.toJSON(true).toString()).contains(rid);
      assertThat(new JSONObject().put("d", doc).toString()).contains(rid);
    });
  }

  // Regression: #11850
  @Test
  void aSavedRecordHoldingItselfIsStoredAsALinkAndItsJsonEnds() {
    createStatementErrorsSchema();
    final List<RID> updated = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE D SET self = @this RETURN AFTER")) {
        final Result row = rs.next();
        final RID rid = row.getIdentity().orElseThrow();
        updated.add(rid);

        // the result row serializes: the record met again inside itself is written as its RID
        final JSONObject json = JsonSerializer.createJsonSerializer().serializeResult(database, row);
        assertThat(json.getString("@rid")).isEqualTo(rid.toString());
        final Object self = json.get("self");
        final String selfText = self instanceof JSONObject nested ? nested.getString("self") : self.toString();
        assertThat(selfText).isEqualTo(rid.toString());

        // and so does the record itself, through every JSON writer
        final Document record = row.getElement().orElseThrow();
        assertThat(record.toJSON(true).toString()).contains(rid.toString());
        assertThat(JsonSerializer.createJsonSerializer().serializeDocument(record).toString()).contains(rid.toString());
        assertThat(JsonGraphSerializer.createJsonGraphSerializer().serializeGraphElement(record).toString()).contains(rid.toString());
      }
    });

    // stored as a link to itself
    database.transaction(() -> {
      final Document reloaded = updated.getFirst().asDocument();
      assertThat(reloaded.get("self")).isEqualTo(updated.getFirst());
    });
  }

  // Regression: #11850
  @Test
  void cypherNodeHoldingItselfIsReturned() {
    createStatementErrorsSchema();
    // stored as links already; the statement that wrote the link also returns it, and writing its JSON never ended
    for (final String cypher : new String[] { "MATCH (n:P {i: 1}) SET n.z = n RETURN n.z AS z, n",
        "MATCH (n:P {i: 1}) SET n.z = [1, n] RETURN n.z AS z, n", "MATCH (n:P {i: 1}) SET n += {z: n} RETURN n.z AS z, n" })
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          final Result row = rs.next();
          final JSONObject json = JsonSerializer.createJsonSerializer().serializeResult(database, row);
          assertThat(json.has("z")).as(cypher).isTrue();
          final Document node = row.getProperty("n");
          assertThat(JsonGraphSerializer.createJsonGraphSerializer().serializeGraphElement(node).toString()).as(cypher)
              .contains(node.getIdentity().toString());
        }
      });

    // a path holding the node is no property value at all: refused as a type error, as in Neo4j (issue #15012)
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "MATCH p = (n:P {i: 1})-[:K]->() SET n.z = p RETURN n.z AS z, n").close()))
        .isInstanceOf(InvalidPropertyTypeException.class).hasMessageContaining("Encountered a path");
  }

  // Regression: #11850
  @Test
  void refusalsOfTheStatementTextAreClientErrors() {
    createStatementErrorsSchema();
    assertClientError("SELECT FROM index:`V[i]` WHERE asSet()", CommandParsingException.class, "asSet()");
    assertClientError("SELECT expand(true, 1)", CommandParsingException.class, "expand() takes exactly one argument");
    assertClientError("SELECT concat(list(mode(i))) FROM V", CommandParsingException.class,
        "Cannot calculate an aggregate function of another aggregate function");
    assertClientError("SELECT percentile(i, null) FROM V", InvalidArgumentException.class, "must not be null");
    assertClientError("SELECT search_index('V[s]', null) FROM V", InvalidArgumentException.class, "cannot be null");
  }

  // Regression: #11850
  @Test
  void cypherRefusalsAreClientErrors() {
    createStatementErrorsSchema();
    for (final String cypher : new String[] { "RETURN duration(1) AS d", "RETURN duration(true) AS d" })
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher", cypher)) {
          rs.next();
        }
      }).as(cypher).isInstanceOf(TypeMismatchException.class);
    // a MERGE property that is null at run time: nothing can match it (Neo4j: SemanticError)
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "WITH null AS x MERGE (n:P {i: x}) RETURN n")
        .close())).isInstanceOf(CommandSemanticException.class).hasMessageContaining("MergeReadOwnWrites");
    // a relationship endpoint bound to null
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", "OPTIONAL MATCH (x:P {i: 99}) CREATE (x)-[:K]->(:P {i: 3})").close())).isInstanceOf(
        TypeMismatchException.class);
  }

  private void assertClientError(final String sql, final Class<? extends Throwable> expected, final String message) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext())
          rs.next();
      }
    }).as(sql).isInstanceOf(expected).hasMessageContaining(message);
  }

  private long countD() {
    try (final ResultSet rs = database.query("sql", "SELECT count() AS c FROM D")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  /*
   * Issue #12795: eight statement shapes that are caller mistakes, or forms the engine refuses on purpose, answered HTTP 500. Each
   * is now refused with an exception of the family the HTTP layer answers with a 400, and a message that names the mistake.
   */
  private void createStatementShapesSchema() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.name STRING");
    database.command("sql", "CREATE INDEX ON P (name) FULL_TEXT");
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.transaction(
        () -> database.command("sql", "INSERT INTO P CONTENT {\"id\": 1, \"name\": \"a b\", \"tags\": [\"a\"], \"m\": {\"k\": 1}, \"n\": 1}"));
  }

  // Regression: #12795
  @Test
  void updateAddPutIncrementAreRefusedNamingTheSetAlternative() {
    createStatementShapesSchema();
    assertRefused("UPDATE P ADD tags = 'x' WHERE id = 1", "tags = tags || 'x'");
    assertRefused("UPDATE P PUT m = 'k2', 2 WHERE id = 1", "SET m.k2 = 2");
    assertRefused("UPDATE P INCREMENT n = 1 WHERE id = 1", "SET n = n + 1");
    assertRefused("MOVE VERTEX (SELECT FROM P) TO TYPE:Q ADD tags = 'x'", "tags = tags || 'x'");

    // the alternatives the messages name do what the refused forms meant
    database.transaction(() -> database.command("sql", "UPDATE P SET tags = tags || 'x', m.k2 = 2, n = n + 1 WHERE id = 1"));
    try (final ResultSet rs = database.query("sql", "SELECT tags, m, n FROM P WHERE id = 1")) {
      final Result row = rs.next();
      assertThat(row.<List<Object>>getProperty("tags")).containsExactly("a", "x");
      assertThat(row.<Map<String, Object>>getProperty("m")).containsEntry("k", 1).containsEntry("k2", 2);
      assertThat(row.<Integer>getProperty("n")).isEqualTo(2);
    }
  }

  // Regression: #12795
  @Test
  void nestedDistinctIsASemanticRefusal() {
    createStatementShapesSchema();
    assertThatThrownBy(() -> drain("SELECT FROM P WHERE distinct(n) = 1")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("'distinct' is supported only as the whole SELECT projection");
  }

  // Regression: #12795
  @Test
  void anEmptyRidArrayTargetAnswersNoRows() {
    createStatementShapesSchema();
    // the grammar accepts `FROM []` as the empty target, as `FROM :p` with an empty list bound already answers
    assertThat(drain("SELECT FROM []")).isEmpty();
    assertThat(drain("TRAVERSE out() FROM []")).isEmpty();
    assertThat(drain("SELECT FROM :p", Map.of("p", List.of()))).isEmpty();
  }

  // Regression: #12795
  @Test
  void parameterTargetOfTheWrongKindIsATypeMismatch() {
    createStatementShapesSchema();
    assertThatThrownBy(() -> drain("SELECT FROM :p", Map.of("p", 1))).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("1").hasMessageContaining("Integer");
    assertThatThrownBy(() -> drain("SELECT FROM :p", Map.of("p", List.of(1)))).isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> drain("TRAVERSE out() FROM :p", Map.of("p", 1))).isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Integer");
  }

  // Regression: #12795
  @Test
  void contentParameterOfTheWrongKindIsATypeMismatchNamingTheStatement() {
    createStatementShapesSchema();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO P CONTENT :p", Map.of("p", 1)).close()))
        .isInstanceOf(TypeMismatchException.class).hasMessageContaining("INSERT").hasMessageNotContaining("UPDATE");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P CONTENT :p", Map.of("p", 1)).close()))
        .isInstanceOf(TypeMismatchException.class).hasMessageContaining("UPDATE");
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "INSERT INTO P CONTENT :p", Map.of("p", List.of(1))).close()))
        .isInstanceOf(TypeMismatchException.class).hasMessageContaining("INSERT");
  }

  // Regression: #12795
  @Test
  void expandOfAWholeRecordNamesItInsteadOfDumpingIt() {
    createStatementShapesSchema();
    final String rid;
    try (final ResultSet rs = database.query("sql", "SELECT FROM P")) {
      rid = rs.next().getIdentity().orElseThrow().toString();
    }
    for (final String sql : new String[] { "SELECT expand(@this) FROM P", "SELECT expand(*) FROM P" })
      assertThatThrownBy(() -> drain(sql)).as(sql).isInstanceOf(TypeMismatchException.class).hasMessageContaining(rid)
          .hasMessageContaining("P").hasMessageNotContaining("a b");
  }

  // Regression: #12795
  @Test
  void searchIndexNamedByARecordExpressionIsEvaluatedPerRecord() {
    createStatementShapesSchema();
    // @type cannot be resolved while the plan is built: the call is evaluated per record, where it names an index that is not there
    assertThatThrownBy(() -> drain("SELECT FROM P WHERE SEARCH_INDEX(@type, 'a') = true")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("Index with name 'P' was not found");
    // SEARCH_FIELDS shares the plan-time resolution: its field list is read per record the same way
    assertThatThrownBy(() -> drain("SELECT FROM P WHERE SEARCH_FIELDS(@type, 'a') = true")).isInstanceOf(
        InvalidArgumentException.class).hasMessageContaining("No full-text index found for fields: [P]");

    // a name that resolves per record to a full-text index finds the record
    try (final ResultSet rs = database.query("sql", "SELECT FROM P WHERE SEARCH_INDEX(@type + '[name]', 'a') = true")) {
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("a b");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #12795
  @Test
  void aNameBuiltFromARecordAttributeNeverSelectsTheIndexItsMissingRecordResolvesTo() {
    createStatementShapesSchema();
    // with no record @type is null, and ifnull() turns it into the name of an index that exists: the plan must not search it
    database.command("sql", "CREATE VERTEX TYPE Fallback");
    database.command("sql", "CREATE PROPERTY Fallback.name STRING");
    database.command("sql", "CREATE INDEX ON Fallback (name) FULL_TEXT");
    database.transaction(() -> database.command("sql", "INSERT INTO Fallback SET name = 'a z'"));

    final List<Result> rows = drain("SELECT FROM P WHERE SEARCH_INDEX(ifnull(@type, 'Fallback') + '[name]', 'a') = true");
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).<String>getProperty("name")).isEqualTo("a b");

    // the field list of SEARCH_FIELDS, the same way: per record it names the field `P`, which has no index
    assertThatThrownBy(() -> drain("SELECT FROM P WHERE SEARCH_FIELDS(ifnull(@type, 'name'), 'a') = true")).isInstanceOf(
        InvalidArgumentException.class).hasMessageContaining("No full-text index found for fields: [P]");
  }

  // Regression: #12795
  @Test
  void searchArgumentsReadFromTheParentRowOfASubQueryStillSearchTheIndex() {
    createStatementShapesSchema();
    // $parent.$current is known only when the sub-query runs, and is not a function of the record being searched: the call is
    // still answered by the index, with the value of the parent row
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Q SET term = 'a', idx = 'P[name]', field = 'name'");
      database.command("sql", "INSERT INTO Q SET term = 'zzz', idx = 'P[name]', field = 'name'");
    });
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', $parent.$current.term)",
        "SEARCH_INDEX($parent.$current.idx, $parent.$current.term)", "SEARCH_FIELDS(['name'], $parent.$current.term)",
        "SEARCH_FIELDS($parent.$current.field, $parent.$current.term)" }) {
      final String sql = "SELECT term, (SELECT name FROM P WHERE " + call + " = true) AS hits FROM Q ORDER BY term";
      final List<Result> rows = drain(sql);
      assertThat(rows).as(sql).hasSize(2);
      assertThat(rows.get(0).<List<Object>>getProperty("hits")).as(sql).hasSize(1);
      assertThat(rows.get(1).<List<Object>>getProperty("hits")).as(sql).isEmpty();
    }
  }

  // Regression: #12795
  @Test
  void aRecordAttributeEvaluatedWithNoRecordIsNull() {
    createStatementShapesSchema();
    // the root of the SEARCH_INDEX(@type, ...) failure: every record attribute dereferenced the record the planner does not have
    final String[] attributes = { "@type", "@rid", "@cat", "@in", "@out", "@this", "@props" };
    final CommandContext context = new BasicCommandContext();
    for (final String attribute : attributes) {
      final RecordAttribute recordAttribute = new RecordAttribute();
      recordAttribute.setName(attribute);
      // the value itself, not only the absence of an NPE: null, as a property of no record is
      assertThat(new SuffixIdentifier(recordAttribute).execute((Identifiable) null, context)).as(attribute).isNull();
    }
    for (final String attribute : new String[] { "@type", "@rid", "@cat", "@in", "@out" })
      assertThatThrownBy(() -> drain("SELECT FROM P WHERE SEARCH_INDEX(" + attribute + ", 'a') = true")).as(attribute)
          .isNotInstanceOf(NullPointerException.class);
    // as the query, on the indexed path: no record, no text to search
    assertThat(drain("SELECT FROM P WHERE SEARCH_INDEX('P[name]', @type) = true")).isEmpty();
  }

  // Regression: #12795
  @Test
  void loadCsvFromNullIsAnInvalidArgument() {
    createStatementShapesSchema();
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher", "LOAD CSV FROM null AS row RETURN row")) {
        rs.next();
      }
    }).isInstanceOf(InvalidArgumentException.class).hasMessageContaining("LOAD CSV");
  }

  private void assertRefused(final String sql, final String alternative) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", sql).close())).as(sql)
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining(alternative);
  }

  private List<Result> drain(final String sql) {
    return drain(sql, Map.of());
  }

  private List<Result> drain(final String sql, final Map<String, Object> params) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  /*
   * Issue #12809: property-attribute values, index definitions, script statements and procedure arguments that the statement alone
   * decides are wrong are refused with a type every protocol answers as the caller's mistake (HTTP 400, a constraint the
   * stored records violate included), not as a server fault. A value a schema statement takes that needs a record ({@code @rid}) is
   * refused as not being a constant, where it used to clear the attribute or store nothing without a word.
   */
  private void createClientMistakesSchema() {
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE PROPERTY Q.s STRING");
    database.command("sql", "CREATE PROPERTY Q.m MAP");
    database.command("sql", "CREATE INDEX ON Q (s) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Q SET k = 1, s = 'a'");
      database.command("sql", "INSERT INTO Q SET k = 2, s = null");
      database.command("sql", "INSERT INTO Q SET k = 3, s = 'c'");
    });
  }

  // Regression: #12809
  @Test
  void aFlagThatIsNotABooleanIsAnInvalidArgument() {
    createClientMistakesSchema();
    for (final String flag : new String[] { "MANDATORY", "NOTNULL", "HIDDEN", "READONLY" })
      assertRefusedClient("sql", "ALTER PROPERTY Q.k " + flag + " 'x'", InvalidArgumentException.class,
          flag + " takes true or false, not `x`");
    assertRefusedClient("sql", "ALTER PROPERTY Q.k NOTNULL null", InvalidArgumentException.class, "NOTNULL takes true or false, not null");
  }

  // Regression: #12809
  @Test
  void anUnreadableBoundIsAnInvalidArgument() {
    createClientMistakesSchema();
    assertRefusedClient("sql", "ALTER PROPERTY Q.k MIN 1.5", InvalidArgumentException.class,
        "The MIN '1.5' of property 'Q.k' cannot be read as INTEGER");
    assertRefusedClient("sql", "ALTER PROPERTY Q.k MIN true", InvalidArgumentException.class,
        "The MIN 'true' of property 'Q.k' cannot be read as INTEGER");
    assertRefusedClient("sql", "ALTER PROPERTY Q.s MAX -1", InvalidArgumentException.class,
        "The MAX '-1' of property 'Q.s' cannot be a negative number of characters");
    assertRefusedClient("sql", "ALTER PROPERTY Q.s MIN ''", InvalidArgumentException.class,
        "The MIN '' of property 'Q.s' cannot be read as a number of characters");
    assertRefusedClient("sql", "ALTER PROPERTY Q.k MAX nine", InvalidArgumentException.class, "The value `nine` of MAX is a field reference");
  }

  // Regression: #12809
  @Test
  void anUnusableRegexpIsAnInvalidArgument() {
    createClientMistakesSchema();
    assertRefusedClient("sql", "ALTER PROPERTY Q.k REGEXP '[a-z]+'", InvalidArgumentException.class,
        "The REGEXP '[a-z]+' of property 'Q.k' matches no text a value of INTEGER can be written as");
    assertRefusedClient("sql", "ALTER PROPERTY Q.s REGEXP '[a-'", InvalidArgumentException.class, "Invalid regular expression '[a-'");
  }

  // Regression: #12809
  @Test
  void anUnknownCreatePropertyAttributeIsRefusedAsTheAlterSiblingIs() {
    createClientMistakesSchema();
    for (final String attribute : new String[] { "custom", "name", "type", "bogus" })
      assertRefusedClient("sql", "CREATE PROPERTY Q.p1 STRING (" + attribute + " 'x')", CommandSQLParsingException.class,
          "Invalid attribute definition: '" + attribute + "'");
    assertThat(database.getSchema().getType("Q").existsProperty("p1")).isFalse();
  }

  // Regression: #12809
  @Test
  void aCreatePropertyAttributeRefusalIsNotRepeated() {
    createClientMistakesSchema();
    final Throwable e = assertRefusedClient("sql", "CREATE PROPERTY Q.p4 BYTE (mandatory -1)", InvalidArgumentException.class,
        "MANDATORY takes true or false, not `-1`");
    assertThat(e).hasMessage("MANDATORY takes true or false, not `-1`").hasNoCause();
    assertThat(database.getSchema().getType("Q").existsProperty("p4")).isFalse();
  }

  // Regression: #12809
  /**
   * The other half of the rule above: a fault of the server raised by a setter is not a refusal of the value, so it stays wrapped,
   * with its message in the wrapper's text (what a client reads over HTTP) and itself as the cause.
   */
  @Test
  void aServerFaultOfACreatePropertyAttributeStaysWrappedWithItsMessage() {
    createClientMistakesSchema();
    final IllegalStateException fault = new IllegalStateException("the schema file could not be written");
    assertThat(ErrorCategory.of(fault)).isEqualTo(ErrorCategory.SERVER);
    final Property failing = (Property) Proxy.newProxyInstance(Property.class.getClassLoader(), new Class<?>[] { Property.class },
        (proxy, method, args) -> {
          throw fault;
        });
    final CreatePropertyAttributeStatement attribute = new CreatePropertyAttributeStatement();
    attribute.settingName = new Identifier("mandatory");

    final Throwable e = catchThrowable(() -> attribute.setOnProperty(failing, null));
    assertThat(e).isExactlyInstanceOf(CommandExecutionException.class)
        .hasMessage("Cannot set attribute on property mandatory true: the schema file could not be written").hasCause(fault);
    assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.SERVER);
  }

  // Regression: #12809
  @Test
  void aColumnarDefinitionItCannotTakeIsAnIllegalArgument() {
    createClientMistakesSchema();
    assertRefusedClient("sql", "CREATE INDEX ON Q (m BY KEY) COLUMNAR", IllegalArgumentException.class,
        "A COLUMNAR index does not support BY KEY or BY VALUE, got 'm by key'");
    assertRefusedClient("sql", "CREATE INDEX ON Q (s, k) COLUMNAR", IllegalArgumentException.class,
        "A COLUMNAR index is defined on exactly one property (one index per property), got [s, k]");
  }

  // Regression: #12809
  @Test
  void aFullTextOrGeospatialIndexOnANonStringPropertyIsAnIllegalArgument() {
    createClientMistakesSchema();
    assertRefusedClient("sql", "CREATE INDEX ON Q (k) FULL_TEXT", IllegalArgumentException.class,
        "Full text index can only be defined on STRING properties, found: INTEGER");
    assertRefusedClient("sql", "CREATE INDEX ON Q (k) GEOSPATIAL", IllegalArgumentException.class,
        "Geospatial index can only be defined on STRING properties, found: INTEGER");
    assertThat(database.getSchema().getType("Q").getAllIndexes(false)).hasSize(1);
  }

  // Regression: #12809
  @Test
  void aCommitRetryOfZeroIsRefusedAsAScriptMistake() {
    createClientMistakesSchema();
    assertRefusedClient("sqlscript", "BEGIN; INSERT INTO Q SET k = 1; COMMIT RETRY 0;", CommandSQLParsingException.class,
        "Invalid retry number 0");
  }

  // Regression: #12809
  /**
   * A value that reads the record ({@code @rid}, {@code @type}) is evaluated where there is none, and the SQL statements that take a
   * constant answered null there: a 500 for a flag, and for the other attributes a silent "no value", which CLEARS the attribute or
   * stores nothing. Each is refused as the statement's mistake, with the message that says the value must be a constant.
   */
  @Test
  void aValueThatNeedsARecordIsRefusedAsNotAConstant() {
    createClientMistakesSchema();
    final String[] statements = { "ALTER PROPERTY Q.k mandatory @rid", "ALTER PROPERTY Q.k max @rid", "ALTER PROPERTY Q.k min @rid",
        "ALTER PROPERTY Q.k readonly @rid", "ALTER PROPERTY Q.k hidden @rid", "ALTER PROPERTY Q.k notnull @rid",
        "ALTER PROPERTY Q.s regexp @rid", "ALTER PROPERTY Q.s compression @rid", "ALTER PROPERTY Q.k max @type",
        "ALTER PROPERTY Q.k CUSTOM x = @rid", "CREATE PROPERTY Q.p1 LONG (max @rid)", "CREATE PROPERTY Q.p1 LONG (mandatory @rid)",
        "CREATE PROPERTY Q.p1 LONG CUSTOM x = @rid", "ALTER TYPE Q CUSTOM x = @rid", "ALTER TYPE Q CUSTOM x = @type",
        "CREATE VERTEX TYPE Q2 CUSTOM x = @rid", "ALTER DATABASE `arcadedb.txRetries` @rid" };
    for (final String statement : statements)
      assertRefusedClient("sql", statement, CommandSemanticException.class, "the value must be a constant");
    assertThat(database.getSchema().getType("Q").existsProperty("p1")).isFalse();
    assertThat(database.getSchema().existsType("Q2")).isFalse();
  }

  // Regression: #12809
  /** The refusal comes before the change: a value that could only read as null does not clear what the attribute holds. */
  @Test
  void aValueThatNeedsARecordDoesNotClearWhatTheAttributeHolds() {
    createClientMistakesSchema();
    database.command("sql", "ALTER PROPERTY Q.k MAX 10").close();
    database.command("sql", "ALTER PROPERTY Q.k MIN 1").close();
    database.command("sql", "ALTER PROPERTY Q.s REGEXP '[a-z]+'").close();
    database.command("sql", "ALTER PROPERTY Q.k CUSTOM x = 'y'").close();
    database.command("sql", "ALTER TYPE Q CUSTOM x = 'y'").close();

    for (final String statement : new String[] { "ALTER PROPERTY Q.k MAX @rid", "ALTER PROPERTY Q.k MIN @rid",
        "ALTER PROPERTY Q.s REGEXP @rid", "ALTER PROPERTY Q.k CUSTOM x = @rid", "ALTER TYPE Q CUSTOM x = @rid" })
      assertRefusedClient("sql", statement, CommandSemanticException.class, "the value must be a constant");

    final Property k = database.getSchema().getType("Q").getProperty("k");
    assertThat(k.getMax()).isEqualTo("10");
    assertThat(k.getMin()).isEqualTo("1");
    assertThat(k.getCustomValue("x")).isEqualTo("y");
    assertThat(database.getSchema().getType("Q").getProperty("s").getRegexp()).isEqualTo("[a-z]+");
    assertThat(database.getSchema().getType("Q").getCustomValue("x")).isEqualTo("y");

    // the literal null is still how a bound is taken back: only a value that has to be read from a record is refused
    database.command("sql", "ALTER PROPERTY Q.k MAX null").close();
    assertThat(k.getMax()).isNull();
  }

  // Regression: #12809
  @Test
  void aNullDateFormatIsAnIllegalArgument() {
    createClientMistakesSchema();
    assertRefusedClient("sql", "ALTER DATABASE `arcadedb.dateFormat` null", IllegalArgumentException.class, "arcadedb.dateFormat");
    assertRefusedClient("sql", "ALTER DATABASE `arcadedb.dateTimeFormat` null", IllegalArgumentException.class, "arcadedb.dateTimeFormat");
    assertThat(database.getSchema().getDateFormat()).isNotNull();
    assertThat(database.getSchema().getDateTimeFormat()).isNotNull();
  }

  // Regression: #12809
  @Test
  void aConstraintTheStoredRecordsViolateIsAValidationRefusalWithItsKind() {
    createClientMistakesSchema();
    // the SQL spellings name the kind of the constraint the record violates (issue #12436)
    assertViolates("sql", "CREATE PROPERTY Q.p2 BOOLEAN (MANDATORY true)", ValidationException.Kind.MANDATORY,
        "Cannot create property 'Q.p2': record #");
    assertThat(database.getSchema().getType("Q").existsProperty("p2")).isFalse();
    assertViolates("sql", "ALTER PROPERTY Q.s notnull true", ValidationException.Kind.NOT_NULL, "Cannot set NOTNULL: record #");
    // m is set on no record
    assertViolates("sql", "ALTER PROPERTY Q.m mandatory true", ValidationException.Kind.MANDATORY, "Cannot set MANDATORY: record #");
    assertThat(database.getSchema().getType("Q").getProperty("s").isNotNull()).isFalse();
    // the openCypher spelling of the same refusal: a type constraint that a stored value of an undeclared property does not satisfy
    // was a plain CommandExecutionException, a server fault to every protocol
    database.transaction(() -> database.command("sql", "UPDATE Q SET loose = 'x' WHERE k = 1"));
    assertViolates("opencypher", "CREATE CONSTRAINT q_loose_int FOR (n:Q) REQUIRE n.loose IS :: INTEGER", ValidationException.Kind.TYPE,
        "Cannot require Q.loose IS :: INTEGER: record #");
    assertThat(database.getSchema().getType("Q").existsProperty("loose")).isFalse();
  }

  // Regression: #12809
  @Test
  void aFullTextProcedureOverAnotherIndexIsAnInvalidArgument() {
    createClientMistakesSchema();
    assertRefusedInProcedure("CALL db.index.fulltext.queryNodes('Q[s]', 'abc')", "Index 'Q[s]' is not a full-text index");
  }

  // Regression: #12809
  @Test
  void aProcedureRefusesANullArgumentByName() {
    createClientMistakesSchema();
    assertRefusedInProcedure("CALL db.index.fulltext.queryNodes('Q[s]', null)",
        "db.index.fulltext.queryNodes(): queryString cannot be null");
    assertRefusedInProcedure("CALL db.index.fulltext.queryNodes(null, 'x')", "db.index.fulltext.queryNodes(): indexName cannot be null");
    assertRefusedInProcedure("CALL db.index.fulltext.queryRelationships(null, 'x')",
        "db.index.fulltext.queryRelationships(): indexName cannot be null");
    assertRefusedInProcedure("CALL db.index.fulltext.queryRelationships('Q[s]', null)",
        "db.index.fulltext.queryRelationships(): queryString cannot be null");
    assertRefusedInProcedure("CALL db.index.vector.queryNodes(null, 3, [1.0])", "db.index.vector.queryNodes(): indexName cannot be null");
  }

  // Regression: #12809
  /** The counter-case: the same statements written as they are meant to be still run. */
  @Test
  void theWellFormedStatementsStillRun() {
    createClientMistakesSchema();
    database.command("sql", "ALTER PROPERTY Q.k MANDATORY true");
    database.command("sql", "ALTER PROPERTY Q.k MIN 0");
    database.command("sql", "ALTER PROPERTY Q.s REGEXP '[a-z]+'");
    database.command("sql", "CREATE PROPERTY Q.p4 BYTE (mandatory false)");
    database.command("sql", "ALTER TYPE Q CUSTOM x = 'y'");
    // a sub-query in a value reads @rid from the records IT iterates: only a read with no record at all is refused
    database.command("sql", "ALTER TYPE Q CUSTOM n = (SELECT count(*) AS c FROM Q WHERE @rid IS NOT NULL)").close();
    assertThat(database.getSchema().getType("Q").getCustomValue("n")).isNotNull();
    database.command("sqlscript", "LET $x = 1; CONSOLE.log $x; BEGIN; INSERT INTO Q SET k = 4, s = 'd'; COMMIT RETRY 1; RETURN 1;").close();
    assertThat(database.getSchema().getType("Q").getProperty("k").isMandatory()).isTrue();
    assertThat(database.getSchema().getType("Q").getCustomValue("x")).isEqualTo("y");
    // a record attribute read where there IS a record is untouched by the refusal: projected, filtered on, and as a script variable
    assertThat(database.query("sql", "SELECT @rid AS r, @type AS t FROM Q WHERE @rid IS NOT NULL").stream()
        .filter(row -> row.getProperty("r") != null && "Q".equals(row.getProperty("t"))).count()).isEqualTo(4);
    assertThat(database.command("sqlscript", "LET $r = SELECT @rid AS r FROM Q LIMIT 1; RETURN $r;").hasNext()).isTrue();
  }

  private Throwable assertRefusedClient(final String language, final String statement, final Class<? extends Throwable> expectedType,
      final String expectedMessage) {
    final Throwable e = catchThrowable(() -> database.command(language, statement).close());
    assertThat(e).as(statement).isInstanceOf(expectedType).hasMessageContaining(expectedMessage);
    assertThat(ErrorCategory.of(e)).as(statement).isNotEqualTo(ErrorCategory.SERVER);
    return e;
  }

  /** The refusal, wherever it sits in the chain (openCypher wraps it), is a ValidationException of that kind. */
  private void assertViolates(final String language, final String statement, final ValidationException.Kind expectedKind,
      final String expectedMessage) {
    final Throwable e = catchThrowable(() -> database.command(language, statement).close());
    assertThat(e).as(statement).isNotNull();
    assertThat(ErrorCategory.of(e)).as(statement).isEqualTo(ErrorCategory.VALIDATION);
    assertThat(ErrorCategory.classifiedCause(e)).as(statement).isInstanceOf(ValidationException.class)
        .hasMessageContaining(expectedMessage);
    assertThat(((ValidationException) ErrorCategory.classifiedCause(e)).getKind()).as(statement).isEqualTo(expectedKind);
  }

  private void assertRefusedInProcedure(final String statement, final String expectedMessage) {
    assertThatThrownBy(() -> database.command("opencypher", statement).close()).as(statement)
        .hasCauseInstanceOf(InvalidArgumentException.class).cause().hasMessage(expectedMessage);
  }

  /*
   * Issue #12904: caller mistakes that the HTTP layer answered 500, because the engine raised them as a type no arm of the
   * error classifier names as the caller's. A function used as a FROM target that returns no record, a polyglot statement sent
   * as a read-only query, and a CREATE TRIGGER whose body does not parse - which was accepted, and then failed every write on the
   * type.
   */
  private void createTargetMistakesSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE AuditLog");
  }

  // Regression: #12904
  @Test
  void aFunctionReturningNoRecordUsedAsTargetIsASemanticError() {
    createTargetMistakesSchema();
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM date('2024-01-01', 'yyyy-MM-dd')")) {
        rs.hasNext();
      }
    }).isInstanceOf(CommandSemanticException.class).hasMessageContaining("did not return a record or RID");
  }

  // Regression: #12904
  @Test
  void aPolyglotStatementSentAsAQueryIsRefusedAsNotIdempotent() {
    createTargetMistakesSchema();
    assertThatThrownBy(() -> database.query("js", "1 + 1")).isInstanceOf(QueryNotIdempotentException.class)
        .hasMessageContaining("Use command instead");
  }

  // Regression: #12904
  @Test
  void createTriggerRefusesAnSqlBodyThatDoesNotParse() {
    createTargetMistakesSchema();
    assertThatThrownBy(() -> database.command("sql", "CREATE TRIGGER badt BEFORE CREATE ON TYPE P EXECUTE SQL 'THIS IS NOT SQL'"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("badt");

    assertThat(database.getSchema().existsTrigger("badt")).isFalse();

    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1"));
    assertThat(database.countType("P", false)).isEqualTo(1);
  }

  // Regression: #12904
  @Test
  void createTriggerStillAcceptsAnSqlBodyThatParses() {
    createTargetMistakesSchema();
    database.command("sql", "CREATE TRIGGER audit AFTER CREATE ON TYPE P EXECUTE SQL \"INSERT INTO AuditLog SET what = 'created'\"");
    assertThat(database.getSchema().existsTrigger("audit")).isTrue();

    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1"));
    assertThat(database.countType("AuditLog", false)).isEqualTo(1);
  }

  // Regression: #12904
  @Test
  void createTriggerRefusesAJavaScriptBodyThatDoesNotParse() {
    createTargetMistakesSchema();
    assertThatThrownBy(() -> database.command("sql", "CREATE TRIGGER badjs BEFORE CREATE ON TYPE P EXECUTE JAVASCRIPT 'var = ;'"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("badjs");

    assertThat(database.getSchema().existsTrigger("badjs")).isFalse();

    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1"));
    assertThat(database.countType("P", false)).isEqualTo(1);
  }

  // Regression: #12904
  @Test
  void createTriggerDoesNotRunTheJavaScriptBodyItChecks() {
    createTargetMistakesSchema();
    database.command("sql", "CREATE TRIGGER okjs BEFORE CREATE ON TYPE P EXECUTE JAVASCRIPT 'throw new Error(\"ran\");'");
    assertThat(database.getSchema().existsTrigger("okjs")).isTrue();
  }

  // Regression: #12904
  /**
   * A body that does not parse and is already stored - written before the check existed - must not keep the database from
   * opening: the check is made where a trigger is created, not where one is loaded.
   */
  @Test
  void aStoredSqlBodyThatDoesNotParseStillLetsTheDatabaseOpen() throws Exception {
    createTargetMistakesSchema();
    database.command("sql", "CREATE TRIGGER audit AFTER CREATE ON TYPE P EXECUTE SQL 'INSERT INTO AuditLog SET what = 1'");
    database.close();

    final File schemaFile = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject root = new JSONObject(Files.readString(schemaFile.toPath(), StandardCharsets.UTF_8));
    root.getJSONObject("triggers").getJSONObject("audit").put("actionCode", "THIS IS NOT SQL");
    Files.writeString(schemaFile.toPath(), root.toString(), StandardCharsets.UTF_8);

    database = factory.open();
    assertThat(database.getSchema().existsTrigger("audit")).isTrue();
    assertThat(database.getSchema().getTrigger("audit").getActionCode()).isEqualTo("THIS IS NOT SQL");
  }

  /*
   * Issue #13401: {@code Set.of(null)} answered a bare {@code NullPointerException}, with no message, in two SQL statements. A
   * {@code CREATE EDGE} whose FROM or TO evaluates to null (a variable that is not set, a LET that holds null, a LET of an earlier
   * command) is now refused with a {@link TypeMismatchException} that names the side, as a null element of a list already was.
   * {@code <collection> CONTAINS <null>} no longer throws: the loop that compares the operands already treats two nulls as equal,
   * so a collection without a null element does not contain it and the row does not match.
   */
  private RID a;

  private RID b;

  private void createNullOperandSchema() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.n INTEGER");
    database.command("sql", "CREATE EDGE TYPE E");
    database.transaction(() -> {
      a = database.command("sql", "CREATE VERTEX V SET n = 1").next().getIdentity().get();
      b = database.command("sql", "CREATE VERTEX V SET n = 2").next().getIdentity().get();
      database.command("sql", "CREATE EDGE E FROM " + a + " TO " + b);
    });
  }

  // Regression: #13401
  @Test
  void createEdgeFromAVariableThatIsNotSetIsRefusedWithAMessage() {
    createNullOperandSchema();
    database.begin();
    try {
      assertThatThrownBy(() -> database.command("sql", "CREATE EDGE E FROM $nothing TO (SELECT FROM V)")) //
          .isInstanceOf(TypeMismatchException.class) //
          .hasMessageContaining("FROM expression evaluated to null");
    } finally {
      database.rollback();
    }
    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #13401
  @Test
  void createEdgeToAVariableThatIsNotSetIsRefusedWithAMessage() {
    createNullOperandSchema();
    database.begin();
    try {
      assertThatThrownBy(() -> database.command("sql", "CREATE EDGE E FROM (SELECT FROM V) TO $nothing")) //
          .isInstanceOf(TypeMismatchException.class) //
          .hasMessageContaining("TO expression evaluated to null");
    } finally {
      database.rollback();
    }
    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #13401
  @Test
  void aLetOfAnEarlierCommandIsNullInTheNextOne() {
    createNullOperandSchema();
    // the benchmark's tool ran a script one statement per command: a LET does not outlive its own command
    database.begin();
    try {
      database.command("sql", "LET m = CREATE VERTEX V SET n = 3");
      assertThatThrownBy(() -> database.command("sql", "CREATE EDGE E FROM $m TO (SELECT FROM V WHERE n = 1)")) //
          .isInstanceOf(TypeMismatchException.class) //
          .hasMessageContaining("FROM expression evaluated to null");
    } finally {
      database.rollback();
    }
  }

  // Regression: #13401
  @Test
  void aScriptLetThatHoldsNullIsRefusedAndNothingIsCommitted() {
    createNullOperandSchema();
    assertThatThrownBy(() -> database.command("sqlscript",
        "BEGIN; LET x = (SELECT FROM V WHERE n = 99)[0]; CREATE EDGE E FROM $x TO (SELECT FROM V); COMMIT")) //
        .isInstanceOf(TypeMismatchException.class) //
        .hasMessageContaining("FROM expression evaluated to null");
    if (database.isTransactionActive())
      database.rollback();
    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #13401
  @Test
  void anEmptySubqueryStillCreatesNoEdgeAndIsNotAnError() {
    createNullOperandSchema();
    database.begin();
    try {
      try (final ResultSet rs = database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE n = 99) TO (SELECT FROM V)")) {
        assertThat(rs.hasNext()).isFalse();
      }
    } finally {
      database.rollback();
    }
    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #13401
  @Test
  void aCollectionContainsNullOnlyWhenItHoldsANull() {
    createNullOperandSchema();
    for (final String operand : new String[] { "$nothing", "null" }) {
      try (final ResultSet rs = database.query("sql", "SELECT n FROM V WHERE out('E') CONTAINS " + operand)) {
        assertThat(rs.hasNext()).as("out('E') CONTAINS %s", operand).isFalse();
      }
    }
  }

  // Regression: #13401
  @Test
  void aCollectionStillContainsARecordItHolds() {
    createNullOperandSchema();
    try (final ResultSet rs = database.query("sql", "SELECT n FROM V WHERE out('E') CONTAINS :b", Map.of("b", b))) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Integer>getProperty("n")).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  private long edgeCount() {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM E")) {
      return rs.next().<Long>getProperty("c");
    }
  }
}

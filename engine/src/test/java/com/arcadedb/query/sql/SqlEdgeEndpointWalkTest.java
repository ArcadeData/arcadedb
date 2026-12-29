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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests, one nested class per reported case.
 */
class SqlEdgeEndpointWalkTest {
  /**
   * Regression for #15036.
   * <p>
   * Issue #15036: {@code @in.id}, {@code in.id} and the same in a WHERE read the endpoint by its RID, so a concurrent DELETE VERTEX
   * that removed it after the edge was read answered a RecordNotFoundException that no client retries, where {@code inV()} and
   * every other read through the graph answer the retryable ConcurrentModificationException (#11713). A bare {@code @in} still
   * answers the RID without a lookup.
   */
  @Nested
  @Timeout(120) // A HANG DETECTOR FOR THE JOIN OF THE CONCURRENT WRITER
  class EdgeEndpointDeletedConcurrently extends TestHelper {

    @Test
    void memberReadOfAnEndpointDeletedConcurrentlyIsARetryableConflict() throws Exception {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.command("sql", "CREATE VERTEX TYPE B");
      database.command("sql", "CREATE EDGE TYPE E");
      final RID[] rids = new RID[2];
      database.transaction(() -> {
        rids[0] = database.command("sql", "INSERT INTO A SET id = 1").next().getIdentity().orElseThrow();
        rids[1] = database.command("sql", "INSERT INTO B SET name = 'x'").next().getIdentity().orElseThrow();
        database.command("sql", "CREATE EDGE E FROM " + rids[0] + " TO " + rids[1]);
      });

      database.begin();
      try {
        final Edge edge;
        try (final ResultSet rs = database.query("sql", "SELECT FROM E")) {
          edge = rs.next().getEdge().orElseThrow();
        }
        assertThat(edge.getIn()).isEqualTo(rids[1]);

        deleteInAnotherTransaction(rids[1]);

        final CommandContext context = new BasicCommandContext().setDatabase(database);
        final SQLAntlrParser parser = new SQLAntlrParser(database);
        assertThatThrownBy(() -> parser.parseExpression("@in.name").execute((Identifiable) edge, context))
            .isInstanceOf(ConcurrentModificationException.class);
        assertThatThrownBy(() -> parser.parseExpression("in.name").execute((Result) new ResultInternal(edge), context))
            .isInstanceOf(ConcurrentModificationException.class);
        assertThatThrownBy(() -> parser.parseCondition("@in.name = 'x'").matchesFilters((Identifiable) edge, context))
            .isInstanceOf(ConcurrentModificationException.class);

        // THE BARE ENDPOINT IS STILL THE RID, NOT LOOKED UP; THE ENDPOINT THAT IS STILL THERE READS AS BEFORE
        assertThat(parser.parseExpression("@in").execute((Identifiable) edge, context)).isEqualTo(rids[1]);
        assertThat(parser.parseExpression("@out.id").execute((Identifiable) edge, context)).isEqualTo(1);
        assertThat(parser.parseExpression("out.id").execute((Result) new ResultInternal(edge), context)).isEqualTo(1);
      } finally {
        database.rollback();
      }
    }

    private void deleteInAnotherTransaction(final RID vertex) throws Exception {
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          database.transaction(() -> vertex.asVertex(true).delete());
        } catch (final Throwable e) {
          failure.set(e);
        }
      }, "concurrent-deleter");
      writer.start();
      writer.join();
      assertThat(failure.get()).isNull();
    }
  }

  /**
   * Regression for #15036, through whole statements: every form that reads the vertex an edge endpoint names answers the retryable
   * conflict, wherever in the expression the endpoint is, and every form that needs only its RID keeps answering it with no lookup.
   * The vertex record alone is deleted, by another transaction, after the one of the statement began: the statement still finds the
   * edge, as one that read it before the delete of a whole vertex does, with no race to win.
   */
  @Nested
  @Timeout(120) // A HANG DETECTOR FOR THE JOIN OF THE CONCURRENT WRITER
  class StatementsReadingAnEndpointDeletedConcurrently extends TestHelper {
    private RID a;
    private RID b;

    /** The fixture leaves edges that name a missing vertex on purpose. */
    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      return false;
    }

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.command("sql", "CREATE VERTEX TYPE B");
      database.command("sql", "CREATE EDGE TYPE E");
      database.transaction(() -> {
        a = database.command("sql", "INSERT INTO A SET id = 1").next().getIdentity().orElseThrow();
        b = database.command("sql", "INSERT INTO B SET name = 'x'").next().getIdentity().orElseThrow();
        database.command("sql", "CREATE EDGE E FROM " + a + " TO " + b);
      });
    }

    @Test
    void everyReadOfTheVertexIsARetryableConflict() throws Exception {
      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        for (final String sql : new String[] { //
            "SELECT @in.name AS v FROM E", //
            "SELECT in.name AS v FROM E", //
            "SELECT FROM E WHERE @in.name = 'x'", //
            "SELECT count(*) AS v FROM E WHERE in.name = 'x'", //
            "SELECT FROM E ORDER BY in.name", //
            "SELECT FROM E ORDER BY @in.name", //
            "SELECT outE().in.name AS v FROM A", //
            "SELECT outE('E')[0].in.name AS v FROM A", //
            "SELECT outE().in[0].name AS v FROM A", //
            "SELECT outE().in[name = 'x'] AS v FROM A", //
            "SELECT outE().in[name = 'x'].name AS v FROM A", //
            "SELECT @in[name = 'x'] AS v FROM E", //
            "SELECT @in:{name} AS v FROM E", //
            "SELECT in:{*} AS v FROM E", //
            "SELECT outE().in:{name} AS v FROM A", //
            "SELECT outE().in[0]:{name} AS v FROM A", //
            "SELECT outE().in[name = 'x']:{name} AS v FROM A", //
            "SELECT @in.@this:{name} AS v FROM E", //
            "SELECT @in.@rid.name AS v FROM E", //
            "SELECT in.@this.name AS v FROM E", //
            "SELECT outE().in.@rid.name AS v FROM A", //
            "SELECT FROM E ORDER BY in.@rid.name", //
            "SELECT @in.in() AS v FROM E", //
            "SELECT in.inE() AS v FROM E", //
            "TRAVERSE in.in() FROM (SELECT FROM E)", //
            "MATCH {type: A, as: a}.outE('E'){as: e} RETURN e.in.name AS v" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(ConcurrentModificationException.class);
      } finally {
        database.rollback();
      }
    }

    @Test
    void theOutEndpointIsARetryableConflictToo() throws Exception {
      database.begin();
      try {
        deleteRecordInAnotherTransaction(a);
        for (final String sql : new String[] { "SELECT @out.id AS v FROM E", "SELECT out.id AS v FROM E", "SELECT inE().out.id AS v FROM B",
            "SELECT @OUT.id AS v FROM E" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(ConcurrentModificationException.class);
        assertThat(value("SELECT in.name AS v FROM E")).isEqualTo("x");
      } finally {
        database.rollback();
      }
    }

    @Test
    void whatNeedsOnlyTheRidStillAnswersItWithNoLookup() throws Exception {
      for (final Database.TRANSACTION_ISOLATION_LEVEL isolation : Database.TRANSACTION_ISOLATION_LEVEL.values()) {
        final RID[] target = new RID[1];
        database.transaction(() -> {
          database.command("sql", "DELETE FROM E UNSAFE");
          target[0] = database.command("sql", "INSERT INTO B SET name = 'y'").next().getIdentity().orElseThrow();
          database.command("sql", "CREATE EDGE E FROM " + a + " TO " + target[0]);
        });
        database.begin(isolation);
        try {
          deleteRecordInAnotherTransaction(target[0]);
          for (final String read : new String[] { "@in", "in", "@in.@rid", "in.@rid", "@in.@this" })
            assertThat(value("SELECT " + read + " AS v FROM E")).as(read).isInstanceOf(RID.class).isEqualTo(target[0]);
          assertThat(value("SELECT @in.asString() AS v FROM E")).isEqualTo(target[0].toString());
        } finally {
          database.rollback();
        }
      }
    }

    /**
     * Regression for #15596: a method that reads the record it is applied to ({@code field()}, {@code include()}, {@code exclude()},
     * {@code asRecord()}) and a function that answers the endpoint to a member read ({@code coalesce(@in).name}) read the vertex the
     * endpoint names, as the member read of #15036 does: a concurrent DELETE VERTEX is the retryable conflict, not a record not found.
     */
    @Test
    void aMethodOrAFunctionReadingTheVertexIsARetryableConflict() throws Exception {
      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        for (final String sql : new String[] { //
            "SELECT @in.field('name') AS v FROM E", //
            "SELECT in.field('name') AS v FROM E", //
            "SELECT @in.include('name') AS v FROM E", //
            "SELECT in.exclude('name') AS v FROM E", //
            "SELECT @in.asRecord().name AS v FROM E", //
            "SELECT @in.field('name').toUpperCase() AS v FROM E", //
            "SELECT outE().in.include('name') AS v FROM A", //
            "SELECT outE()[0].in.field('name') AS v FROM A", //
            "SELECT coalesce(@in).name AS v FROM E", //
            "SELECT coalesce(in).name AS v FROM E", //
            "SELECT if(true, @in, null).name AS v FROM E", //
            "SELECT coalesce(@in).field('name') AS v FROM E", //
            "SELECT coalesce(@in):{name} AS v FROM E", //
            "SELECT FROM E WHERE @in.field('name') = 'x'", //
            "SELECT FROM E WHERE coalesce(@in).name = 'x'", //
            "SELECT FROM E ORDER BY in.field('name')", //
            "SELECT FROM E ORDER BY coalesce(@in).name" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(ConcurrentModificationException.class);
      } finally {
        database.rollback();
      }
    }

    @Test
    void aMethodOrAFunctionReadingTheOutVertexIsARetryableConflictToo() throws Exception {
      database.begin();
      try {
        deleteRecordInAnotherTransaction(a);
        for (final String sql : new String[] { //
            "SELECT @out.field('id') AS v FROM E", //
            "SELECT out.include('id') AS v FROM E", //
            "SELECT coalesce(@out).id AS v FROM E", //
            "SELECT if(true, out, null).id AS v FROM E" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(ConcurrentModificationException.class);
        assertThat(value("SELECT coalesce(@in).name AS v FROM E")).isEqualTo("x");
        assertThat(value("SELECT @in.field('name') AS v FROM E")).isEqualTo("x");
      } finally {
        database.rollback();
      }
    }

    /** #15596: what reads only the RID, or nothing of the record, keeps answering it with no lookup. */
    @Test
    void aMethodOrAFunctionNotReadingTheVertexStillAnswersTheRid() throws Exception {
      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        assertThat(value("SELECT @in.asString() AS v FROM E")).isEqualTo(b.toString());
        assertThat(value("SELECT in.asRID() AS v FROM E")).isEqualTo(b);
        assertThat(value("SELECT @in.type() AS v FROM E")).isEqualTo("LINK");
        assertThat(value("SELECT coalesce(@in) AS v FROM E")).isInstanceOf(RID.class).isEqualTo(b);
        assertThat(value("SELECT coalesce(@in).@rid AS v FROM E")).isInstanceOf(RID.class).isEqualTo(b);
        assertThat(value("SELECT coalesce(@in).asString() AS v FROM E")).isEqualTo(b.toString());
        assertThat(value("SELECT outE().in.size() AS v FROM A")).isEqualTo(1);
      } finally {
        database.rollback();
      }
    }

    @Test
    void aMethodOrAFunctionOverAnEndpointThatIsThereAnswersAsBefore() {
      assertThat(value("SELECT @in.field('name') AS v FROM E")).isEqualTo("x");
      assertThat(value("SELECT in.field('name') AS v FROM E")).isEqualTo("x");
      assertThat((Map<?, ?>) value("SELECT @in.include('name') AS v FROM E")).isEqualTo(Map.of("name", "x"));
      assertThat(value("SELECT coalesce(@in).name AS v FROM E")).isEqualTo("x");
      assertThat(value("SELECT if(true, @in, null).name AS v FROM E")).isEqualTo("x");
      assertThat(value("SELECT coalesce(@out).id AS v FROM E")).isEqualTo(1);
      assertThat(value("SELECT @in.asString() AS v FROM E")).isEqualTo(b.toString());
      assertThat(value("SELECT coalesce(@in) AS v FROM E")).isInstanceOf(RID.class).isEqualTo(b);
      assertThat(rows("SELECT FROM E WHERE coalesce(@in).name = 'x'")).hasSize(1);
      assertThat(rows("SELECT FROM E WHERE @in.field('name') = 'y'")).isEmpty();
    }

    /** #15596: a function answering a link of a document, which is no endpoint, reads it by its RID, as before. */
    @Test
    void aFunctionOverALinkOfADocumentIsReadAsBefore() throws Exception {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.transaction(() -> database.command("sql", "INSERT INTO D SET link = " + b));
      assertThat(value("SELECT coalesce(link).name AS v FROM D")).isEqualTo("x");
      assertThat(value("SELECT link.field('name') AS v FROM D")).isEqualTo("x");

      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        for (final String sql : new String[] { "SELECT coalesce(link).name AS v FROM D", "SELECT link.field('name') AS v FROM D" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(RecordNotFoundException.class);
      } finally {
        database.rollback();
      }
    }

    /** No commit since the transaction began: the endpoint was missing already, and no retry brings it back. */
    @Test
    void anEndpointThatWasAlreadyMissingIsStillNotFound() throws Exception {
      deleteRecordInAnotherTransaction(b);
      database.begin();
      try {
        for (final String sql : new String[] { "SELECT @in.name AS v FROM E", "SELECT outE().in.name AS v FROM A" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(RecordNotFoundException.class);
      } finally {
        database.rollback();
      }
    }

    @Test
    void anEndpointThatIsThereAnswersAsBefore() {
      assertThat(value("SELECT outE().in.name AS v FROM A")).isEqualTo(List.of("x"));
      assertThat(value("SELECT outE().in[0].name AS v FROM A")).isEqualTo("x");
      assertThat(value("SELECT outE().in[name = 'x'].name AS v FROM A")).isEqualTo(List.of("x"));
      assertThat(value("SELECT outE().in[name = 'y'] AS v FROM A")).isEqualTo(List.of());
      assertThat(value("SELECT @in.@type AS v FROM E")).isEqualTo("B");
      assertThat(((Result) value("SELECT @in:{name} AS v FROM E")).<String>getProperty("name")).isEqualTo("x");
      assertThat(value("SELECT @in.in().id AS v FROM E")).isEqualTo(List.of(1));
      assertThat(value("SELECT @in.@rid.name AS v FROM E")).isEqualTo("x");
      assertThat(value("SELECT @in.@this.name AS v FROM E")).isEqualTo("x");
      assertThat(value("SELECT outE().in.@rid.name AS v FROM A")).isEqualTo(List.of("x"));
      assertThat((List<?>) value("SELECT outE().in:{name} AS v FROM A")).singleElement()
          .satisfies(item -> assertThat(((Result) item).<String>getProperty("name")).isEqualTo("x"));

      // A FILTER ANSWERS THE ENDPOINTS IT KEPT, WHICH ARE RIDS; ONE OVER THE VERTICES OF A STEP ANSWERS THOSE VERTICES
      for (final String sql : new String[] { "SELECT @in[name = 'x'] AS v FROM E", "SELECT outE().in[name = 'x'] AS v FROM A" })
        assertThat((List<?>) value(sql)).as(sql).singleElement().isInstanceOf(RID.class).isEqualTo(b);
      assertThat((List<?>) value("SELECT @in.in()[id = 1] AS v FROM E")).singleElement().isInstanceOf(Vertex.class);
    }

    /** {@code @in} / {@code @out} are matched in any case; the bare {@code in} / {@code out} are property names, which are not. */
    @Test
    void anEndpointNameIsReadInTheCaseItIsMatchedIn() throws Exception {
      for (final String read : new String[] { "@In.name", "@iN.name" })
        assertThat(value("SELECT " + read + " AS v FROM E")).as(read).isEqualTo("x");
      assertThat(value("SELECT @Out.id AS v FROM E")).isEqualTo(1);
      for (final String read : new String[] { "IN.name", "In.name", "OUT.id", "Out.id" })
        assertThat(value("SELECT " + read + " AS v FROM E")).as(read).isNull();

      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        for (final String sql : new String[] { "SELECT @In.name AS v FROM E", "SELECT @iN.name AS v FROM E" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(ConcurrentModificationException.class);
      } finally {
        database.rollback();
      }
    }

    @Test
    void anEndpointThatIsThereIsReadUnderEveryIsolationLevel() {
      for (final Database.TRANSACTION_ISOLATION_LEVEL isolation : Database.TRANSACTION_ISOLATION_LEVEL.values()) {
        database.begin(isolation);
        try {
          for (final String read : new String[] { "@in.name", "in.name", "@IN.name", "@in.@rid.name" })
            assertThat(value("SELECT " + read + " AS v FROM E")).as(read + " " + isolation).isEqualTo("x");
          assertThat(rows("SELECT FROM E WHERE @in.name = 'x'")).hasSize(1);
        } finally {
          database.rollback();
        }
      }
    }

    /** A link of a document is no endpoint, whatever its name: it is read by its RID, and its target going away is a record not found. */
    @Test
    void aLinkOfADocumentIsReadAsBefore() throws Exception {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.transaction(() -> database.command("sql", "INSERT INTO D SET link = " + b + ", in = " + b));
      assertThat(value("SELECT link.name AS v FROM D")).isEqualTo("x");
      assertThat(value("SELECT in.name AS v FROM D")).isEqualTo("x");
      assertThat(value("SELECT link.@rid.name AS v FROM D")).isEqualTo("x");

      database.begin();
      try {
        deleteRecordInAnotherTransaction(b);
        for (final String sql : new String[] { "SELECT link.name AS v FROM D", "SELECT in.name AS v FROM D" })
          assertThatThrownBy(() -> rows(sql)).as(sql).isInstanceOf(RecordNotFoundException.class);
      } finally {
        database.rollback();
      }
    }

    /** A filter that ends the sort key answers RIDs there too: they sort by position, where vertices would sort as text (10 before 2). */
    @Test
    void aFilteredEndpointIsSortedByItsRid() {
      database.command("sql", "CREATE VERTEX TYPE C BUCKETS 1");
      database.command("sql", "CREATE EDGE TYPE F");
      final List<RID> targets = new ArrayList<>();
      database.transaction(() -> {
        for (int i = 0; i < 12; i++)
          targets.add(database.command("sql", "INSERT INTO C SET name = 'x'").next().getIdentity().orElseThrow());
        for (int i = targets.size() - 1; i >= 0; i--)
          database.command("sql", "CREATE EDGE F FROM " + a + " TO " + targets.get(i));
      });
      assertThat(rows("SELECT FROM F ORDER BY in[name = 'x']").stream().map(row -> row.getEdge().orElseThrow().getIn()).toList())
          .isEqualTo(targets);
    }

    @Test
    void aPropertyNamedLikeAnEndpointKeepsItsOwnLink() throws Exception {
      final RID[] other = new RID[1];
      database.transaction(() -> {
        other[0] = database.command("sql", "INSERT INTO B SET name = 'linked'").next().getIdentity().orElseThrow();
        database.command("sql", "UPDATE E SET in = " + other[0]);
      });
      assertThat(value("SELECT in.name AS v FROM E")).isEqualTo("linked");
      assertThat(value("SELECT outE().in.name AS v FROM A")).isEqualTo(List.of("linked"));
      assertThat(value("SELECT @in.name AS v FROM E")).isEqualTo("x");

      // A LINK IS NOT A REFERENCE OF THE GRAPH: ITS TARGET GOING AWAY IS A RECORD NOT FOUND, AS FOR ANY OTHER LINK
      database.begin();
      try {
        deleteRecordInAnotherTransaction(other[0]);
        assertThatThrownBy(() -> rows("SELECT in.name AS v FROM E")).isInstanceOf(RecordNotFoundException.class);
      } finally {
        database.rollback();
      }
    }

    private List<Result> rows(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.stream().toList();
      }
    }

    private Object value(final String sql) {
      final List<Result> rows = rows(sql);
      assertThat(rows).as(sql).hasSize(1);
      return rows.getFirst().getProperty("v");
    }

    private void deleteRecordInAnotherTransaction(final RID rid) throws Exception {
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          database.transaction(() -> database.getSchema().getBucketById(rid.getBucketId()).deleteRecord(rid));
        } catch (final Throwable e) {
          failure.set(e);
        }
      }, "concurrent-deleter");
      writer.start();
      writer.join();
      assertThat(failure.get()).isNull();
    }
  }

  /**
   * Regression for #10684.
   * <p>
   * Issue #10684: on an edge, SQL reads the endpoints as {@code @out} / {@code @in}. Reading the plain names {@code out} and
   * {@code in} - the OrientDB spelling, or a guess - silently answered null for every path through them. On an edge that has
   * no property of that name they now resolve to the edge's endpoints; a property of that name still wins, and nothing
   * changes on a vertex or a document.
   */
  @Nested
  class EdgeOutInEndpoints extends TestHelper {

    private RID aRid;
    private RID bRid;

    @BeforeEach
    void setUpGraph() {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.command("sql", "CREATE VERTEX TYPE B");
      database.command("sql", "CREATE EDGE TYPE E");
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.transaction(() -> {
        aRid = database.command("sql", "INSERT INTO A SET id = 1").next().getIdentity().orElseThrow();
        bRid = database.command("sql", "INSERT INTO B SET name = 'x'").next().getIdentity().orElseThrow();
        database.command("sql", "CREATE EDGE E FROM (SELECT FROM A) TO (SELECT FROM B) SET qty = 7");
        database.command("sql", "INSERT INTO D SET name = 'doc'");
      });
    }

    @Test
    void propertyPathThroughOutAndInReachesTheEndpoints() {
      final Result row = single("SELECT out.id AS oid, in.name AS iname, @out.id AS aoid, outV().id AS voi FROM E");
      assertThat(row.<Object>getProperty("oid")).isEqualTo(1);
      assertThat(row.<Object>getProperty("iname")).isEqualTo("x");
      assertThat(row.<Object>getProperty("aoid")).isEqualTo(1);
      assertThat(row.<Object>getProperty("voi")).isEqualTo(1);
    }

    @Test
    void bareOutAndInProjectTheEndpointRids() {
      final Result row = single("SELECT out, in FROM E");
      assertThat(row.<Object>getProperty("out")).isEqualTo(aRid);
      assertThat(row.<Object>getProperty("in")).isEqualTo(bRid);
    }

    @Test
    void whereOnOutAndInFiltersByTheEndpoints() {
      assertThat(count("SELECT FROM E WHERE out = " + aRid)).isEqualTo(1);
      assertThat(count("SELECT FROM E WHERE in = " + bRid)).isEqualTo(1);
      assertThat(count("SELECT FROM E WHERE out = " + bRid)).isZero();
      assertThat(count("SELECT FROM E WHERE out.id = 1 AND in.name = 'x'")).isEqualTo(1);
    }

    @Test
    void edgesReachedThroughATraversalResolveTheirEndpointsToo() {
      final Result row = single("SELECT outE().in.name AS names, outE('E')[0].out.id AS firstOut FROM A");
      assertThat(row.<List<Object>>getProperty("names")).containsExactly("x");
      assertThat(row.<Object>getProperty("firstOut")).isEqualTo(1);
    }

    @Test
    void orderByAndGroupByOnOutUseTheEndpoints() {
      database.transaction(() -> {
        database.command("sql", "INSERT INTO A SET id = 2");
        database.command("sql", "CREATE EDGE E FROM (SELECT FROM A WHERE id = 2) TO (SELECT FROM B) SET qty = 8");
      });

      try (final ResultSet rs = database.query("sql", "SELECT FROM E ORDER BY out DESC")) {
        assertThat(rs.stream().map(r -> r.<Integer>getProperty("qty")).toList()).containsExactly(8, 7);
      }
      try (final ResultSet rs = database.query("sql", "SELECT FROM E ORDER BY out ASC")) {
        assertThat(rs.stream().map(r -> r.<Integer>getProperty("qty")).toList()).containsExactly(7, 8);
      }
      try (final ResultSet rs = database.query("sql", "SELECT qty FROM E ORDER BY out DESC")) {
        assertThat(rs.stream().map(r -> r.<Integer>getProperty("qty")).toList()).containsExactly(8, 7);
      }
      try (final ResultSet rs = database.query("sql", "SELECT in.name AS n, count(*) AS c FROM E GROUP BY in.name")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("n")).isEqualTo("x");
        assertThat(row.<Long>getProperty("c")).isEqualTo(2L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void matchWhereOnAnEdgeAliasReadsTheEndpoints() {
      final Result row = single("MATCH {type: A, as: a}.outE('E'){as: e, where: (out.id = 1 AND in.name = 'x')} RETURN e.qty AS qty");
      assertThat(row.<Object>getProperty("qty")).isEqualTo(7);
    }

    @Test
    void aRealPropertyNamedOutStillWins() {
      database.transaction(() -> database.command("sql", "UPDATE E SET out = 'mine'"));
      final Result row = single("SELECT out, in.name AS iname, @out AS endpoint FROM E");
      assertThat(row.<Object>getProperty("out")).isEqualTo("mine");
      assertThat(row.<Object>getProperty("iname")).isEqualTo("x");
      assertThat(row.<Object>getProperty("endpoint")).isEqualTo(aRid);
    }

    @Test
    void anExplicitNullPropertyNamedOutStillWins() {
      database.transaction(() -> database.command("sql", "UPDATE E SET out = null"));
      final Result row = single("SELECT out AS o, in.name AS iname FROM E");
      assertThat(row.<Object>getProperty("o")).isNull();
      assertThat(row.<Object>getProperty("iname")).isEqualTo("x");
      assertThat(count("SELECT FROM E WHERE out IS NULL")).isEqualTo(1);
    }

    @Test
    void aProjectedColumnNamedOutIsNotReplacedByTheEndpoint() {
      final Result row = single("SELECT out FROM (SELECT qty AS out FROM E)");
      assertThat(row.<Object>getProperty("out")).isEqualTo(7);

      final Result nullRow = single("SELECT out FROM (SELECT null AS out FROM E)");
      assertThat(nullRow.<Object>getProperty("out")).isNull();
    }

    @Test
    void orderByAProjectedNullColumnNamedOutOnAnEdgeRowKeepsTheNull() {
      database.transaction(() -> {
        database.command("sql", "INSERT INTO A SET id = 2");
        database.command("sql", "CREATE EDGE E FROM (SELECT FROM A WHERE id = 2) TO (SELECT FROM B) SET qty = 8");
      });
      try (final ResultSet rs = database.query("sql", "SELECT *, null AS out FROM E ORDER BY out DESC, qty ASC")) {
        final List<Result> rows = rs.stream().toList();
        assertThat(rows).hasSize(2);
        assertThat(rows.stream().map(r -> r.<Object>getProperty("out")).toList()).containsOnlyNulls();
        assertThat(rows.stream().map(r -> r.<Integer>getProperty("qty")).toList()).containsExactly(7, 8);
      }
    }

    @Test
    void lightweightEdgesResolveTheirEndpointsToo() {
      database.command("sql", "CREATE EDGE TYPE L");
      database.transaction(() -> {
        final Vertex a = database.lookupByRID(aRid, true).asVertex();
        a.newLightEdge("L", bRid);
      });
      final Result row = single("SELECT outE('L').in.name AS names, outE('L').out.id AS ids FROM A");
      assertThat(row.<List<Object>>getProperty("names")).containsExactly("x");
      assertThat(row.<List<Object>>getProperty("ids")).containsExactly(1);
    }

    @Test
    void aPropertyNamedInDeclaredOnTheEdgeTypeWinsEvenWhenUnset() {
      database.command("sql", "CREATE PROPERTY E.in STRING");
      final Result row = single("SELECT in AS i, out.id AS oid FROM E");
      assertThat(row.<Object>getProperty("i")).isNull();
      assertThat(row.<Object>getProperty("oid")).isEqualTo(1);
    }

    @Test
    void verticesAndDocumentsAreUnchanged() {
      final Result vertex = single("SELECT out AS o, in AS i FROM A");
      assertThat(vertex.<Object>getProperty("o")).isNull();
      assertThat(vertex.<Object>getProperty("i")).isNull();

      final Result doc = single("SELECT out AS o, in AS i FROM D");
      assertThat(doc.<Object>getProperty("o")).isNull();
      assertThat(doc.<Object>getProperty("i")).isNull();
    }

    private Result single(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        assertThat(rs.hasNext()).as(sql).isTrue();
        final Result row = rs.next();
        assertThat(rs.hasNext()).as(sql).isFalse();
        return row;
      }
    }

    private long count(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.stream().count();
      }
    }
  }

  /**
   * Regression for #10807.
   * <p>
   * Issue #10807: since #10684 a bare {@code out} / {@code in} on an edge with no property of that name reads its endpoint, exactly
   * as {@code @out} / {@code @in} do, but only {@code WHERE @out = #rid} was rewritten into a walk of the vertex's adjacency list;
   * {@code WHERE out = #rid} scanned the whole edge type. The planner now rewrites the bare name too, while the dictionary does not
   * know it: a name no record stores and no type declares reads the endpoint on every edge. Once a record or a type uses it, the scan
   * stays and the stored property wins.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class BareEndpointNameAdjacencyWalk extends TestHelper {
    private static final String WALK = "FETCH EDGES FROM VERTEX";

    private RID a;
    private RID b;
    private RID c;

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V1");
      database.getSchema().createEdgeType("E");
      database.getSchema().createEdgeType("E2").addSuperType("E");
      database.transaction(() -> {
        final MutableVertex va = database.newVertex("V1").set("name", "a").save();
        final MutableVertex vb = database.newVertex("V1").set("name", "b").save();
        final MutableVertex vc = database.newVertex("V1").set("name", "c").save();
        va.newEdge("E", vb).set("qty", 1).save();
        va.newEdge("E2", vc).set("qty", 2).save();
        vb.newEdge("E", vc).set("qty", 3).save();
        a = va.getIdentity();
        b = vb.getIdentity();
        c = vc.getIdentity();
      });
    }

    @Test
    void aBareEndpointNameWalksTheAdjacencyListLikeTheAttribute() {
      assertThat(database.getSchema().getDictionary().getIdByName("out", false)).as("the fixture stores no property named out")
          .isNegative();

      for (final String endpoint : new String[] { "out", "in" }) {
        final boolean out = "out".equals(endpoint);
        final RID vertex = out ? a : c;
        final String bare = "SELECT FROM E WHERE " + endpoint + " = " + vertex;
        final String attribute = "SELECT FROM E WHERE @" + endpoint + " = " + vertex;

        assertThat(plan(bare)).as(bare).contains(WALK);
        assertThat(qtys(bare)).as(bare).isEqualTo(qtys(attribute)).containsExactly(out ? new Integer[] { 1, 2 } : new Integer[] { 2, 3 });
      }

      // the remaining conditions stay as a filter, and a parameter is resolved like a literal
      final String filtered = "SELECT FROM E WHERE out = " + a + " AND qty > 1";
      assertThat(plan(filtered)).contains(WALK);
      assertThat(qtys(filtered)).containsExactly(2);
      try (final ResultSet rs = database.query("sql", "SELECT FROM E WHERE in = ?", c)) {
        assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains(WALK);
        final Set<Integer> qtys = new TreeSet<>();
        rs.forEachRemaining(r -> qtys.add(r.getProperty("qty")));
        assertThat(qtys).containsExactly(2, 3);
      }
    }

    /**
     * A record that stores a property named {@code out} makes the name ambiguous: the scan comes back, and the stored value wins on
     * that record. Asked of the same statement text that was rewritten before the write, which pins that the rewrite is never
     * served from the plan cache.
     */
    @Test
    void aStoredPropertyNamedLikeTheEndpointKeepsTheScan() {
      final String query = "SELECT FROM E WHERE out = " + a;
      assertThat(plan(query)).contains(WALK);
      assertThat(qtys(query)).containsExactly(1, 2);

      // b -> c, with a stored property out that names a: by its endpoints it is not an edge out of a, by its property it is
      database.transaction(
          () -> b.asVertex().modify().newEdge("E", c.asVertex()).set("qty", 4).set("out", a).save());

      assertThat(database.getSchema().getDictionary().getIdByName("out", false)).isNotNegative();
      assertThat(plan(query)).doesNotContain(WALK);
      assertThat(qtys(query)).as("the stored property wins on the record that has it").containsExactly(1, 2, 4);
      assertThat(qtys("SELECT FROM E WHERE @out = " + a)).as("the attribute is still the endpoint").containsExactly(1, 2);
      // the other name is still unused, so it keeps the walk
      assertThat(plan("SELECT FROM E WHERE in = " + c)).contains(WALK);
    }

    /** A property of that name declared by any type, here a subtype, keeps the scan too: on its edges the name reads the property. */
    @Test
    void aDeclaredPropertyNamedLikeTheEndpointKeepsTheScan() {
      database.getSchema().getType("E2").createProperty("in", Type.STRING);

      final String query = "SELECT FROM E WHERE in = " + c;
      assertThat(plan(query)).doesNotContain(WALK);
      assertThat(qtys(query)).as("on E2 the declared, unset, property reads null").containsExactly(3);
    }

    /** A RID that names no vertex answers no row, as the scan does, rather than failing: a deleted vertex, and a document. */
    @Test
    void aRidThatNamesNoVertexAnswersNoRow() {
      database.getSchema().createDocumentType("D");
      final RID[] created = new RID[2];
      database.transaction(() -> {
        created[0] = database.newDocument("D").set("name", "d").save().getIdentity();
        final MutableVertex gone = database.newVertex("V1").set("name", "gone").save();
        gone.newEdge("E", a.asVertex()).set("qty", 9).save();
        created[1] = gone.getIdentity();
      });
      final RID document = created[0];
      final RID deleted = created[1];
      database.transaction(() -> deleted.asVertex().delete());

      for (final String endpoint : new String[] { "out", "@out", "in", "@in" }) {
        final String walked = "SELECT FROM E WHERE " + endpoint + " = " + deleted;
        assertThat(plan(walked)).as(walked).contains(WALK);
        assertThat(qtys(walked)).as(walked).isEmpty();

        final String scanned = "SELECT FROM E WHERE " + endpoint + " = " + document;
        assertThat(plan(scanned)).as(scanned).doesNotContain(WALK);
        assertThat(qtys(scanned)).as(scanned).isEmpty();
      }
    }

    /** A unidirectional edge type keeps no incoming lists: an incoming endpoint is answered by the scan, the outgoing one walks. */
    @Test
    void anIncomingEndpointOfAUnidirectionalTypeKeepsTheScan() {
      database.getSchema().buildEdgeType().withName("U").withBidirectional(false).create();
      database.getSchema().buildEdgeType().withName("U2").withBidirectional(false).create().addSuperType("E");
      database.transaction(() -> {
        a.asVertex().modify().newEdge("U", c.asVertex()).set("qty", 5).save();
        a.asVertex().modify().newEdge("U2", c.asVertex()).set("qty", 6).save();
      });

      for (final String endpoint : new String[] { "in", "@in" }) {
        final String unidirectional = "SELECT FROM U WHERE " + endpoint + " = " + c;
        assertThat(plan(unidirectional)).as(unidirectional).doesNotContain(WALK);
        assertThat(qtys(unidirectional)).as(unidirectional).containsExactly(5);

        // a unidirectional subtype keeps the scan of its super type too, or its edges would be missed
        final String polymorphic = "SELECT FROM E WHERE " + endpoint + " = " + c;
        assertThat(plan(polymorphic)).as(polymorphic).doesNotContain(WALK);
        assertThat(qtys(polymorphic)).as(polymorphic).containsExactly(2, 3, 6);
      }
      assertThat(plan("SELECT FROM U WHERE out = " + a)).contains(WALK);
      assertThat(qtys("SELECT FROM U WHERE out = " + a)).containsExactly(5);
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("sql", query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private Set<Integer> qtys(final String query) {
      final Set<Integer> qtys = new TreeSet<>();
      try (final ResultSet rs = database.query("sql", query)) {
        rs.forEachRemaining(r -> qtys.add(r.getProperty("qty")));
      }
      return qtys;
    }
  }

  /**
   * Regression for #10807.
   * <p>
   * Issue #10807: walking a vertex's adjacency instead of scanning the edge type loads the vertex, which a user may read the edges of
   * without being allowed to read. For that user the planner keeps the scan, which answers from the edges alone, rather than turning
   * a query the user may run into a refusal.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EndpointWalkNeedsVertexGrant {
    private static final String PATH = "target/databases/Issue10807EndpointWalkNeedsVertexGrantTest";
    private static final String WALK = "FETCH EDGES FROM VERTEX";

    private DatabaseFactory factory;
    private Database        database;
    private RID             start;

    @BeforeEach
    void setUp() {
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();

      database = factory.create();
      database.getSchema().createVertexType("V1");
      database.getSchema().createEdgeType("E");
      database.getSchema().buildEdgeType().withName("L").withLightweight(true).create();
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("V1").set("name", "a").save();
        final MutableVertex b = database.newVertex("V1").set("name", "b").save();
        a.newEdge("E", b).set("qty", 1).save();
        a.newLightEdge("L", b);
        start = a.getIdentity();
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen()) {
        DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
        database.drop();
      }
      factory.close();
    }

    @Test
    void aUserWhoCannotReadTheVertexIsAnsweredByTheScan() {
      for (final String endpoint : new String[] { "out", "@out" })
        assertThat(plan("SELECT FROM E WHERE " + endpoint + " = " + start)).as("a user who may read both walks").contains(WALK);

      bindUserWithoutReadOnVertices();

      for (final String endpoint : new String[] { "out", "@out" }) {
        final String query = "SELECT FROM E WHERE " + endpoint + " = " + start;
        try (final ResultSet rs = database.query("sql", query)) {
          assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(query).doesNotContain(WALK);
          assertThat(rs.next().<Integer>getProperty("qty")).as(query).isEqualTo(1);
          assertThat(rs.hasNext()).isFalse();
        }
      }
    }

    /**
     * A lightweight edge has no record, so the walk would hand it out without asking the edge type's grant: for a user who may not read
     * the edge type the planner keeps the scan, which applies the grant, and the edge is never answered.
     */
    @Test
    void aUserWhoCannotReadTheEdgeTypeIsNeverAnsweredItsLightweightEdges() {
      for (final String endpoint : new String[] { "out", "@out" })
        assertThat(plan("SELECT FROM L WHERE " + endpoint + " = " + start)).as("a user who may read both walks").contains(WALK);

      bindUser(fileIdsOf("L"));

      for (final String endpoint : new String[] { "out", "@out" }) {
        final String query = "SELECT FROM L WHERE " + endpoint + " = " + start;
        try (final ResultSet rs = database.query("sql", query)) {
          assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(query).doesNotContain(WALK);
          assertThat(rs.hasNext()).as(query).isFalse();
        } catch (final SecurityException e) {
          // the scan refuses the type outright: refused, not answered
        }
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("sql", query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private void bindUserWithoutReadOnVertices() {
      bindUser(fileIdsOf("V1"));
    }

    private Set<Integer> fileIdsOf(final String type) {
      final Set<Integer> files = new HashSet<>();
      for (final Bucket bucket : database.getSchema().getType(type).getBuckets(true))
        files.add(bucket.getFileId());
      return files;
    }

    /** Binds a user refused READ_RECORD on {@code deniedFiles} and granted everything else. */
    private void bindUser(final Set<Integer> deniedFiles) {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "restricted";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return false;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          return !(access == ACCESS.READ_RECORD && deniedFiles.contains(fileId));
        }

        @Override
        public long getResultSetLimit() {
          return -1L;
        }

        @Override
        public long getReadTimeout() {
          return -1L;
        }
      });
    }
  }

  /**
   * Regression for #7847.
   * <p>
   * Pins the two SQL shapes Studio's graph-expansion picker is built on (issue #7847).
   * <p>
   * The picker lives in JavaScript, where a test can only assert on the text of the command it builds. What that
   * text MEANS is an engine question, and if either shape stops working the picker fails in the browser with an
   * error a Studio test would never have seen. So the shapes are pinned here, next to the engine that answers
   * them, and the JS test that asserts the builder produces them names this class.
   * <ul>
   *   <li>the per-type count, which is what lets the picker show how big a choice is WITHOUT fetching a
   *       supernode's edges in order to count them;</li>
   *   <li>the filtered expansion, whose edge type names arrive as named PARAMETERS - the reason the builder needs
   *       no string-escaping convention, and the reason a type name containing a quote cannot break it.</li>
   * </ul>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EdgeExpansionQueries extends TestHelper {

    private String hub;

    private void buildGraph() {
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE EDGE TYPE Knows");
      database.command("sql", "CREATE EDGE TYPE Bought");
      // A type name carrying a quote: free-form names are exactly why the builder passes them as parameters.
      database.command("sql", "CREATE EDGE TYPE `it's`");

      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX Person SET name = 'hub'");
        database.command("sql", "CREATE VERTEX Person SET name = 'a'");
        database.command("sql", "CREATE VERTEX Person SET name = 'b'");
        database.command("sql", "CREATE VERTEX Person SET name = 'c'");

        edge("Knows", "hub", "a");
        edge("Knows", "hub", "b");
        edge("Knows", "hub", "c");
        edge("Bought", "hub", "a");
        edge("it's", "hub", "b");
        // One incoming edge, so the two directions cannot be confused with each other.
        edge("Knows", "a", "hub");
      });

      hub = database.query("sql", "SELECT @rid AS r FROM Person WHERE name = 'hub'").next().getProperty("r").toString();
    }

    private void edge(final String type, final String from, final String to) {
      database.command("sql", "CREATE EDGE `" + type + "` FROM (SELECT FROM Person WHERE name = ?) "
          + "TO (SELECT FROM Person WHERE name = ?)", from, to);
    }

    /** The counts the picker renders, per direction, aggregated by the server. */
    @Test
    void theEdgeTypeCountIsAggregatedPerTypeAndPerDirection() {
      buildGraph();

      assertThat(countsOf("out")).containsExactlyInAnyOrderEntriesOf(
          Map.of("Knows", 3L, "Bought", 1L, "it's", 1L));
      assertThat(countsOf("in")).containsExactlyInAnyOrderEntriesOf(Map.of("Knows", 1L));
    }

    /** A node with no edges in a direction answers nothing, which is what makes the picker's empty state real. */
    @Test
    void aNodeWithNoEdgesInADirectionAnswersNoRows() {
      buildGraph();
      final String leaf = database.query("sql", "SELECT @rid AS r FROM Person WHERE name = 'c'").next()
          .<Object>getProperty("r").toString();

      final ResultSet rs = database.query("sql",
          "select @type as type, count(*) as total from (select expand( outE() ) from " + leaf + ") group by @type");
      assertThat(rs.hasNext()).isFalse();
    }

    /** The filtered expansion: only the chosen types, named by parameter. */
    @Test
    void theExpansionTakesItsEdgeTypesAsNamedParameters() {
      buildGraph();

      final Map<String, Object> params = new HashMap<>();
      params.put("t0", "Knows");
      params.put("t1", "Bought");

      final ResultSet rs = database.query("sql", "select expand( outE(:t0, :t1) ) from " + hub, params);
      int count = 0;
      while (rs.hasNext()) {
        assertThat(typeNameOf(rs.next())).isIn("Knows", "Bought");
        count++;
      }
      assertThat(count).as("3 Knows + 1 Bought, and not the it's edge").isEqualTo(4);
    }

    /**
     * The reason the names are parameters and not quoted literals: a type name can contain a quote, and the
     * escaping convention for a SQL string literal here is backslash rather than doubling - a detail a builder
     * gets wrong once and then carries.
     */
    @Test
    void anEdgeTypeNameCarryingAQuoteNeedsNoEscapingAtAll() {
      buildGraph();

      final ResultSet rs = database.query("sql", "select expand( outE(:t0) ) from " + hub, Map.of("t0", "it's"));
      assertThat(rs.hasNext()).isTrue();
      assertThat(typeNameOf(rs.next())).isEqualTo("it's");
      assertThat(rs.hasNext()).isFalse();
    }

    /** The ceiling the picker offers, which is what keeps a supernode from flooding the canvas. */
    @Test
    void theExpansionCanBeBounded() {
      buildGraph();

      final ResultSet rs = database.query("sql", "select expand( outE() ) from " + hub + " limit 2");
      int count = 0;
      while (rs.hasNext()) {
        rs.next();
        count++;
      }
      assertThat(count).isEqualTo(2);
    }

    /** The edge's type. Read off the element, not as an "@type" property: a Result exposes the record's own. */
    private static String typeNameOf(final Result row) {
      return row.getElement().orElseThrow().getTypeName();
    }

    private Map<String, Long> countsOf(final String direction) {
      final Map<String, Long> counts = new LinkedHashMap<>();
      final ResultSet rs = database.query("sql", "select @type as type, count(*) as total from "
          + "(select expand( " + direction + "E() ) from " + hub + ") group by @type");
      while (rs.hasNext()) {
        final Result row = rs.next();
        counts.put(row.getProperty("type"), ((Number) row.getProperty("total")).longValue());
      }
      return counts;
    }
  }

  /**
   * Regression for #7914.
   * <p>
   * Issue #7914 made {@code RemoteVertex.isConnectedTo} BIND its edge type instead of interpolating it into the
   * string literal argument of {@code both()}/{@code out()}/{@code in()}. The unit test for that change asserts on
   * the SQL text and the captured parameters against a mocked database, which cannot tell whether the statement
   * actually runs - and a bound parameter in a FUNCTION ARGUMENT is a less common position than in a WHERE clause
   * (PR #7942 review).
   * <p>
   * So this executes it against a real database. The graph traversal functions take their labels from
   * ALREADY-EVALUATED argument values ({@code SQLFunctionMove.execute} reads {@code iParameters}), so a parameter
   * is exactly as good as a literal there - this pins that, and would fail loudly if the parameter ever stopped
   * being resolved before the function sees it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class BoundEdgeTypeArgument extends TestHelper {

    @Test
    void aBoundEdgeTypeResolvesTheSameWayAsALiteralOne() {
      database.command("sql", "create vertex type Node");
      database.command("sql", "create edge type Linked");
      database.command("sql", "create edge type Ignored");

      database.transaction(() -> {
        database.command("sql", "create vertex Node set n = 1");
        database.command("sql", "create vertex Node set n = 2");
        database.command("sql", "create vertex Node set n = 3");
        database.command("sql",
            "create edge Linked from (select from Node where n = 1) to (select from Node where n = 2)");
        database.command("sql",
            "create edge Ignored from (select from Node where n = 1) to (select from Node where n = 3)");
      });

      // the literal spelling, which is what the client used to send
      final long viaLiteral = countNeighbours("select both('Linked') as vertices from Node where n = 1", Map.of());

      // ...and the bound spelling the fix sends instead
      final long viaParameter = countNeighbours("select both(:edgeType) as vertices from Node where n = 1",
          Map.of("edgeType", "Linked"));

      assertThat(viaParameter)
          .as("a bound edge type must select the same neighbours as the literal one")
          .isEqualTo(viaLiteral)
          .isEqualTo(1);

      // and it really is filtering: the other edge type answers its own neighbour, not both
      assertThat(countNeighbours("select both(:edgeType) as vertices from Node where n = 1",
          Map.of("edgeType", "Ignored"))).isEqualTo(1);
    }

    /**
     * The full shape {@code isConnectedTo} sends, parameter included: the neighbour set of one vertex filtered by
     * edge type, then tested with CONTAINS.
     */
    @Test
    void theIsConnectedToShapeRunsWithABoundEdgeType() {
      database.command("sql", "create vertex type V2");
      database.command("sql", "create edge type E2");

      database.transaction(() -> {
        database.command("sql", "create vertex V2 set n = 1");
        database.command("sql", "create vertex V2 set n = 2");
        database.command("sql", "create edge E2 from (select from V2 where n = 1) to (select from V2 where n = 2)");
      });

      final Object from = database.query("sql", "select @rid as rid from V2 where n = 1").next().getProperty("rid");
      final Object to = database.query("sql", "select @rid as rid from V2 where n = 2").next().getProperty("rid");

      final ResultSet connected = database.query("sql",
          "select from ( select both(:edgeType) as vertices from " + from + " ) where vertices contains " + to,
          Map.of("edgeType", "E2"));

      assertThat(connected.hasNext()).as("the bound edge type must not stop the traversal from matching").isTrue();
    }

    /**
     * The shape {@code countEdges} and the {@code getEdges}/{@code getVertices} family send: SEVERAL bound type
     * names in one traversal call, which is where those two sites used to write single-quoted literals.
     */
    @Test
    void severalBoundTypesFilterTheTraversalTheSameWayLiteralsDid() {
      database.command("sql", "create vertex type N3");
      database.command("sql", "create edge type A3");
      database.command("sql", "create edge type B3");
      database.command("sql", "create edge type C3");

      database.transaction(() -> {
        database.command("sql", "create vertex N3 set n = 1");
        for (int i = 2; i <= 4; i++)
          database.command("sql", "create vertex N3 set n = " + i);
        database.command("sql", "create edge A3 from (select from N3 where n = 1) to (select from N3 where n = 2)");
        database.command("sql", "create edge B3 from (select from N3 where n = 1) to (select from N3 where n = 3)");
        database.command("sql", "create edge C3 from (select from N3 where n = 1) to (select from N3 where n = 4)");
      });

      final long viaLiterals = count("select both('A3', 'B3').size() as count from N3 where n = 1", Map.of());
      final long viaParameters = count("select both(:t0, :t1).size() as count from N3 where n = 1",
          Map.of("t0", "A3", "t1", "B3"));

      assertThat(viaParameters)
          .as("two bound type names must filter exactly as the two literals did")
          .isEqualTo(viaLiterals)
          .isEqualTo(2);
    }

    /**
     * The shape {@code countBucket}/{@code iterateBucket} send. A bucket target in a FROM position is the single
     * lexer token {@code BUCKET_IDENTIFIER: BUCKET COLON IDENTIFIER}, whose identifier is the BARE form, so
     * {@code bucket:`name`} is a PARSE ERROR - which is how #7914's first pass turned a working countBucket into one
     * that counted nothing. The single-element bucket LIST takes a quoted identifier and addresses the same bucket
     * (PR #7942 review).
     */
    @Test
    void aQuotedBucketTargetCountsTheSameBucketAsTheBareOne() {
      database.command("sql", "create document type Bkt");
      database.transaction(() -> database.command("sql", "insert into Bkt set n = 1"));

      final String bucket = database.getSchema().getType("Bkt").getBuckets(false).getFirst().getName();

      final long bare = count("select count(*) as count from bucket:" + bucket, Map.of());
      final long quotedList = count("select count(*) as count from bucket:[`" + bucket + "`]", Map.of());

      assertThat(quotedList).as("the escaped form must address the same bucket").isEqualTo(bare).isEqualTo(1);

      // and the shape that looked like the obvious escaping does not parse at all
      assertThatThrownBy(() -> database.query("sql", "select count(*) as count from bucket:`" + bucket + "`"))
          .isInstanceOf(CommandSQLParsingException.class);
    }

    private long count(final String sql, final Map<String, Object> params) {
      return database.query("sql", sql, params).next().<Number>getProperty("count").longValue();
    }

    private long countNeighbours(final String sql, final Map<String, Object> params) {
      final ResultSet result = database.query("sql", sql, params);
      assertThat(result.hasNext()).isTrue();
      final Object vertices = result.next().getProperty("vertices");
      return vertices instanceof Iterable<?> iterable ?
          StreamSupport.stream(iterable.spliterator(), false).count() :
          vertices == null ? 0 : 1;
    }
  }
}

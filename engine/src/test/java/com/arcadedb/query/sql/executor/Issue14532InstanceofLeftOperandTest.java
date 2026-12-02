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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.WhereClause;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14532
 * <p>
 * {@code <expr> INSTANCEOF '<Type>'} tests the value of its left operand, and a sub-type is an instance of its super-type on
 * every path. Both used to test the current record, and the record path (a MATCH node filter, a {@code [...]} filter)
 * compared the type name exactly.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14532InstanceofLeftOperandTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE VERTEX TYPE W EXTENDS V");
      database.command("sql", "CREATE EDGE TYPE E");
      database.command("sql", "CREATE VERTEX V SET id = 1");
      database.command("sql", "CREATE VERTEX W SET id = 2");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 1)");
    });
  }

  @Test
  void theCurrentRecordIsStillTested() {
    assertThat(ids("SELECT id FROM V WHERE @this INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM V WHERE @this INSTANCEOF 'W'")).containsExactly(2);
    assertThat(ids("SELECT id FROM V WHERE @type INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    // $this is not a bound variable, but it has always meant the current record here (PolymorphicTest)
    assertThat(ids("SELECT id FROM V WHERE $this INSTANCEOF 'V' ORDER BY id")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM V WHERE $this INSTANCEOF W")).containsExactly(2);
  }

  @Test
  void aMatchNodeFilterAcceptsASubType() {
    final List<Integer> from = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: V, as: a}-E->{as: b, where: (@this INSTANCEOF 'V')} RETURN a.id AS a ORDER BY a")) {
      while (rs.hasNext())
        from.add(rs.next().<Number>getProperty("a").intValue());
    }
    assertThat(from).containsExactly(1, 2);
  }

  @Test
  void aListFilterAcceptsASubType() {
    try (final ResultSet rs = database.query("sql", "SELECT out('E')[@this INSTANCEOF 'V'].id AS o FROM V WHERE id = 1")) {
      assertThat(rs.next().<List<Integer>>getProperty("o")).containsExactly(2);
    }
  }

  @Test
  void theLeftOperandIsTheValueTested() {
    assertThat(count("SELECT FROM E WHERE out INSTANCEOF 'V'")).isEqualTo(2);
    assertThat(count("SELECT FROM E WHERE out INSTANCEOF 'E'")).isEqualTo(0);
    assertThat(count("SELECT FROM V WHERE 5 INSTANCEOF 'V'")).isEqualTo(0);
    assertThat(ids("SELECT id FROM V WHERE out('E')[0] INSTANCEOF 'W'")).containsExactly(1);
  }

  /** {@code @type} names the type of the current record: it is that record that is tested, on both paths. */
  @Test
  void theTypeAttributeTestsTheCurrentRecordOnBothPaths() {
    assertThat(ids("SELECT id FROM V WHERE @type INSTANCEOF 'W'")).containsExactly(2);
    assertThat(ids("SELECT id FROM V WHERE @type INSTANCEOF 'E'")).isEmpty();
    final List<Integer> from = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: V, as: a}-E->{as: b, where: (@type INSTANCEOF 'V')} RETURN a.id AS a ORDER BY a")) {
      while (rs.hasNext())
        from.add(rs.next().<Number>getProperty("a").intValue());
    }
    assertThat(from).containsExactly(1, 2);
  }

  /** A type alias matches like the name, on the record path (a MATCH node filter) as well as on the row path. */
  @Test
  void anAliasMatchesOnBothPaths() {
    database.command("sql", "ALTER TYPE V ALIASES Vee");
    assertThat(ids("SELECT id FROM V WHERE @this INSTANCEOF 'Vee' ORDER BY id")).containsExactly(1, 2);
    final List<Integer> from = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "MATCH {type: V, as: a}-E->{as: b, where: (@this INSTANCEOF 'Vee')} RETURN a.id AS a ORDER BY a")) {
      while (rs.hasNext())
        from.add(rs.next().<Number>getProperty("a").intValue());
    }
    assertThat(from).containsExactly(1, 2);
  }

  /**
   * A string is a value, not a record: it is not an instance of a type, not even of the type it names. Only a record, or a row
   * holding one, is.
   */
  @Test
  void aStringIsNotAnInstanceOfTheTypeItNames() {
    database.command("sql", "CREATE DOCUMENT TYPE Tagged");
    database.transaction(() -> database.command("sql", "INSERT INTO Tagged SET tag = 'V', tags = ['V', 'W']"));

    assertThat(count("SELECT FROM Tagged WHERE tag INSTANCEOF 'V'")).isZero();
    assertThat(count("SELECT FROM Tagged WHERE tag INSTANCEOF 'Nope'")).isZero();
    // the items of a list are rows holding a plain value: @this is that value
    assertThat(count("SELECT FROM Tagged WHERE tags CONTAINS (@this INSTANCEOF 'V')")).isZero();
    assertThat(count("SELECT FROM Tagged WHERE missing INSTANCEOF 'V'")).isZero();
  }

  /** A link property is the value tested; a link to a record that is gone is an instance of nothing, and raises nothing. */
  @Test
  void aLinkIsTestedAndALinkToARecordThatIsGoneIsNot() {
    database.command("sql", "CREATE DOCUMENT TYPE Holder");
    database.command("sql", "CREATE PROPERTY Holder.ref LINK");
    final RID[] gone = new RID[1];
    database.transaction(() -> {
      final MutableVertex doomed = database.newVertex("V").set("id", 9).save();
      gone[0] = doomed.getIdentity();
      database.newDocument("Holder").set("name", "live").set("ref", database.iterateType("W", false).next().getIdentity()).save();
      database.newDocument("Holder").set("name", "dead").set("ref", gone[0]).save();
    });
    database.transaction(() -> database.deleteRecord(gone[0].asVertex()));

    try (final ResultSet rs = database.query("sql", "SELECT name FROM Holder WHERE ref INSTANCEOF 'V'")) {
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("live");
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(count("SELECT FROM Holder WHERE ref INSTANCEOF 'E'")).isZero();
  }

  /** No current record is an instance of nothing, whatever the left operand is and without evaluating it. */
  @Test
  void noCurrentRecordIsAnInstanceOfNothing() {
    final CommandContext context = new BasicCommandContext().setDatabase(database);
    for (final String operand : new String[] { "@this", "$this", "@type", "out", "out('E')[0]", "5", "'V'" }) {
      final WhereClause where = ((SelectStatement) new SQLAntlrParser(null).parse(
          "SELECT FROM V WHERE " + operand + " INSTANCEOF 'V'")).getWhereClause();
      assertThat(where.getBaseExpression().evaluate((Identifiable) null, context)).as(operand).isFalse();
      assertThat(where.getBaseExpression().evaluate((Result) null, context)).as(operand).isFalse();
    }
  }

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private int count(final String query) {
    int n = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }
}

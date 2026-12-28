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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which {@code WHERE} conjuncts on a {@code shortestPath()} path variable {@link FilterPushdown#extractShortestPathPredicate} hands
 * to the search (issue #14827). A conjunct that reads the graph restricts the search only when both evaluations of it, the search's
 * and the clause filter's, are bound to agree: in a statement that writes nothing, and with no {@code rand()} or procedure
 * {@code CALL} inside. One that reads a variable the clause binds after the search is decided after it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ShortestPathPredicateExtractionTest extends TestHelper {
  private static final String              SHORTEST = "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = shortestPath((a)-[*]-(b)) ";
  private static final String              EXISTS   = "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) } ";

  @Test
  void graphReadingConjunctOfAReadOnlyStatementRestrictsTheSearch() {
    assertThat(extract(SHORTEST + EXISTS + "RETURN p")).isNotNull();
  }

  @Test
  void graphReadingConjunctOfAWritingStatementStaysInTheFilter() {
    assertThat(extract(SHORTEST + EXISTS + "SET a.visited = true RETURN p")).isNull();
    assertThat(extract(SHORTEST + EXISTS + "CREATE (:SpLog {length: length(p)}) RETURN p")).isNull();
  }

  @Test
  void graphIndependentConjunctOfAWritingStatementStillRestrictsTheSearch() {
    // #13574's behaviour, which the read-only gate must not take away
    assertThat(extract(SHORTEST + "WHERE length(p) > 2 SET a.visited = true RETURN p")).isNotNull();
  }

  @Test
  void randInsideTheSubqueryKeepsTheConjunctInTheFilter() {
    assertThat(extractFromReadOnly(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) AND rand() < 0.5 } RETURN p"))
        .isNull();
  }

  @Test
  void procedureCallInsideTheSubqueryIsNotDeterministicEvenOnAStableGraph() {
    final String query = SHORTEST + "WHERE EXISTS { CALL db.labels() YIELD label WITH label WHERE size(label) < length(p) "
        + "RETURN label } RETURN p";
    final CypherStatement statement = new Cypher25AntlrParser(database).parse(query);
    assertThat(statement.isReadOnly()).isTrue();
    final BooleanExpression condition = statement.getMatchClauses().get(1).getWhereClause().getConditionExpression();
    assertThat(RowIndependentValues.isDeterministic(new BooleanWrapperExpression(condition), true)).isFalse();
    assertThat(extract(query)).isNull();
  }

  @Test
  void readOnlySubqueryIsDeterministicOnAStableGraphOnly() {
    final CypherStatement statement = new Cypher25AntlrParser(database).parse(SHORTEST + EXISTS + "RETURN p");
    final BooleanWrapperExpression condition = new BooleanWrapperExpression(
        statement.getMatchClauses().get(1).getWhereClause().getConditionExpression());
    assertThat(RowIndependentValues.isDeterministic(condition, true)).isTrue();
    assertThat(RowIndependentValues.isDeterministic(condition)).isFalse();
  }

  @Test
  void localNameThatALaterClauseAlsoBindsIsStillLocal() {
    // x is the EXISTS body's own: the MATCH after the WITH is not in scope of this WHERE, so its x is another variable
    assertThat(extract(SHORTEST + "WHERE EXISTS { MATCH (x:SpN {id:1}) WHERE x IN nodes(p) } WITH p MATCH (x:SpN) RETURN p, x"))
        .isNotNull();
  }

  @Test
  void variableTheClauseBindsAfterTheSearchKeepsTheConjunctInTheFilter() {
    final CypherStatement statement = new Cypher25AntlrParser(database).parse(
        "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = shortestPath((a)-[*]-(b)), (c:SpN {id:2}) "
            + "WHERE EXISTS { MATCH (c) WHERE c IN nodes(p) } RETURN p");
    final MatchClause match = statement.getMatchClauses().get(1);
    assertThat(FilterPushdown.extractShortestPathPredicate(match.getWhereClause(), "p", null, Set.of("a", "b"), Set.of(), match,
        statement)).isNull();
  }

  /** {@link #extract}, for a statement that must be read-only, so the gate on the statement cannot be what keeps the conjunct out. */
  private BooleanExpression extractFromReadOnly(final String query) {
    assertThat(new Cypher25AntlrParser(database).parse(query).isReadOnly()).isTrue();
    return extract(query);
  }

  private BooleanExpression extract(final String query) {
    final CypherStatement statement = new Cypher25AntlrParser(database).parse(query);
    final MatchClause match = statement.getMatchClauses().get(1);
    return FilterPushdown.extractShortestPathPredicate(match.getWhereClause(), "p", null, Set.of("a", "b"), Set.of(), match,
        statement);
  }
}

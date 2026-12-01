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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14179: the body of an {@code EXISTS}, {@code COUNT} or {@code COLLECT} subquery, a pattern predicate and a pattern
 * comprehension see the variables of the clause they are written in, so a pattern in them that uses one of those names must use
 * it as the kind it has there. Neo4j 5.26 refuses every statement asserted as refused here ("Type mismatch: x defined with
 * conflicting type Node (expected Relationship)", "The variable `p` is shadowing a variable with the same name from the outer
 * scope"), and answers every one asserted as valid.
 */
class CypherSubqueryVariableKindIssue14179Test extends TestHelper {
  private static final String NODE = "MATCH (x:P) ";
  private static final String REL = "MATCH (a:P)-[x:R]->(b:P) ";
  private static final String LIST = "MATCH (a:P)-[x:R*1..2]->(b:P) ";
  private static final String PATH = "MATCH x = (a:P)-[:R]->(b:P) ";

  @Test
  void aNodeUsedAsARelationshipInASubqueryBody() {
    for (final String body : new String[] {
        "WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c",
        "WHERE COUNT { MATCH ()-[x]->() } > 0 RETURN count(*) AS c",
        "WHERE size(COLLECT { MATCH ()-[x]->() RETURN 1 }) > 0 RETURN count(*) AS c",
        "WHERE EXISTS { MATCH (q) WHERE EXISTS { MATCH ()-[x]->() } } RETURN count(*) AS c" })
      assertConflict(NODE + body);
  }

  @Test
  void aRelationshipUsedAsANodeInASubqueryBody() {
    for (final String body : new String[] {
        "WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c",
        "WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c",
        "WHERE size(COLLECT { MATCH (x)-[:R]->() RETURN 1 }) > 0 RETURN count(*) AS c" })
      assertConflict(REL + body);
  }

  @Test
  void aVariableLengthRelationshipListUsedAsAnotherKind() {
    for (final String body : new String[] {
        "WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c",
        "WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c",
        "WHERE COUNT { MATCH ()-[x]->() } > 0 RETURN count(*) AS c",
        "WHERE size(COLLECT { MATCH ()-[x]->() RETURN 1 }) > 0 RETURN count(*) AS c",
        "WHERE ()-[x:R]->() RETURN count(*) AS c",
        "RETURN [()-[x:R]->() | 1] AS l" })
      assertConflict(LIST + body);
  }

  @Test
  void aSingleRelationshipUsedAsAListAndTheReverse() {
    assertConflict("MATCH (a:P)-[r:R*1..2]->(b:P) WHERE (a)-[r]->(b) RETURN count(*) AS c");
    assertConflict("MATCH (a:P)-[r:R*1..2]->(b:P) RETURN [(a)-[r]->(b) | 1] AS l");
    assertConflict("MATCH (a:P)-[r:R*1..2]->(b:P) WHERE EXISTS { MATCH (a)-[r]->(b) } RETURN count(*) AS c");
  }

  @Test
  void aPathUsedAsANodeOrARelationship() {
    for (final String body : new String[] {
        "WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c",
        "WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c",
        "WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c",
        "WHERE COUNT { MATCH ()-[x]->() } > 0 RETURN count(*) AS c",
        "WHERE size(COLLECT { MATCH (x)-[:R]->() RETURN 1 }) > 0 RETURN count(*) AS c",
        "WHERE (x)-[:R]->() RETURN count(*) AS c",
        "WHERE ()-[x:R]->() RETURN count(*) AS c",
        "WHERE [(x)-[:R]->() | 1] = [] RETURN count(*) AS c",
        "RETURN [()-[x:R]->() | 1] AS l" })
      assertConflict(PATH + body);
  }

  @Test
  void aPathVariableOfABodyMayNotReuseAnOuterName() {
    assertShadowing("MATCH p = (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH p = (x)-[:R]->() } RETURN count(*) AS c");
    assertShadowing("MATCH (a:P) WHERE EXISTS { MATCH a = (x)-[:R]->() } RETURN count(*) AS c");
    assertShadowing("MATCH (a:P)-[r:R]->() WHERE EXISTS { MATCH r = (x)-[:R]->() } RETURN count(*) AS c");
    assertShadowing("MATCH (a:P) WHERE COUNT { MATCH a = (x)-[:R]->() } > 0 RETURN count(*) AS c");
  }

  /** A variable written in a quantified group is a group variable: it may not be a name the outside already has, whatever its kind. */
  @Test
  void aQuantifiedGroupOfABodyMayNotReuseAnOuterName() {
    assertShadowing(REL + "WHERE EXISTS { MATCH ((x)-[:R]->(c)){1,2} } RETURN count(*) AS c");
    assertShadowing(NODE + "WHERE EXISTS { MATCH ((x)-[:R]->(c)){1,2} } RETURN count(*) AS c");
    assertShadowing(NODE + "WHERE EXISTS { MATCH ((c)-[:R]->(x)){1,2} } RETURN count(*) AS c");
    assertShadowing(REL + "WHERE EXISTS { MATCH (c) ((d)-[x:R]->(e)){1,2} } RETURN count(*) AS c");
    assertValid(NODE + "WHERE EXISTS { MATCH (x) ((c)-[:R]->(d)){1,2} } RETURN count(*) AS c");
    assertValid(NODE + "WHERE EXISTS { MATCH ((c)-[y:R]->(d)){1,2} } RETURN count(*) AS c");
  }

  /** The branches of a UNION inside the body see what the body sees. */
  @Test
  void theBranchesOfAUnionInASubqueryBodyAreCheckedToo() {
    assertConflict(NODE + "WHERE EXISTS { MATCH (x)-[:R]->() RETURN 1 AS v UNION MATCH ()-[x:R]->() RETURN 1 AS v } RETURN count(*) AS c");
    assertConflict(NODE + "WHERE EXISTS { MATCH ()-[x:R]->() RETURN 1 AS v UNION MATCH (x)-[:R]->() RETURN 1 AS v } RETURN count(*) AS c");
    assertValid(NODE + "WHERE EXISTS { MATCH (x)-[:R]->() RETURN 1 AS v UNION MATCH (x) RETURN 1 AS v } RETURN count(*) AS c");
    // the branches of a CALL body still see only what it imports
    assertValid(NODE + "CALL { MATCH ()-[x:R]->() RETURN count(*) AS m UNION MATCH ()-[x:R]->() RETURN count(*) AS m } RETURN count(*) AS c");
  }

  /** A name the body's own MATCH declares is the body's own, also when the outer statement has it as the same kind. */
  @Test
  void aNameACallBodyDeclaresItselfIsCheckedAgain() {
    assertConflict(NODE + "CALL { MATCH (x:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c");
    assertConflict(NODE + "CALL { MATCH (x:P) WHERE size([()-[x:R]->() | 1]) > 0 RETURN count(*) AS m } RETURN count(*) AS c");
    assertConflict(NODE + "CALL { WITH x MATCH ()-[x:R]->() RETURN count(*) AS m } RETURN count(*) AS c");
  }

  @Test
  void theSameKindAndTheNamesABodyDeclaresForItselfStayValid() {
    assertValid(NODE + "WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
    assertValid(REL + "WHERE EXISTS { MATCH (a)-[x]->(b) } RETURN count(*) AS c");
    assertValid(REL + "WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c");
    assertValid(REL + "RETURN [(a)-[x:R]->(b) | 1] AS l");
    assertValid(LIST + "WHERE EXISTS { MATCH (a)-[x*1..2]->(b) } RETURN count(*) AS c");
    assertValid(LIST + "WHERE (a)-[x*1..2]->(b) RETURN count(*) AS c");
    assertValid(LIST + "RETURN [(a)-[x*1..2]->(b) | 1] AS l");
    assertValid(PATH + "WHERE EXISTS { MATCH (q)-[:R]->() } RETURN count(*) AS c");
    assertValid("MATCH (a:P)-[r:R]->() WHERE EXISTS { MATCH (a)-[q:R]->() WHERE q = r } RETURN count(*) AS c");
    assertValid("MATCH (a:P) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE EXISTS { MATCH (b)-[:R]->() } } RETURN count(*) AS c");
  }

  @Test
  void aNameTheClauseAroundDoesNotHaveYetOrDoesNotImportIsFree() {
    // not bound yet where the body is written: the body's x is its own, and a later clause may bind x as another kind
    assertValid("MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } MATCH ()-[x]->() RETURN count(*) AS c");
    // a CALL imports only what it names: x is not imported, so the body binds its own
    assertValid(NODE + "CALL { MATCH ()-[x]->() RETURN count(*) AS m } RETURN count(*) AS c");
    // the same, with the name used by a subquery expression inside the CALL body: x is not imported, so it is the body's own
    assertValid(NODE + "CALL { MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS m } RETURN count(*) AS c");
    assertValid(NODE + "CALL { MATCH (a:P) WHERE COUNT { MATCH ()-[x]->() } > 0 RETURN count(*) AS m } RETURN count(*) AS c");
    // a pattern comprehension or predicate of the body too, over an outer node, relationship or path of that name (Neo4j answers them)
    assertValid(NODE + "CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c");
    assertValid(NODE + "CALL () { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 RETURN count(*) AS m } RETURN count(*) AS c");
    assertValid(REL + "CALL { MATCH (c:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c");
    assertValid(PATH + "CALL { MATCH (c:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c");
    // a name the body declares itself is checked again
    assertConflict(NODE + "CALL { MATCH (c:P)-[x:R]->() RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c");
  }

  private void assertConflict(final String query) {
    assertThatThrownBy(() -> explain(query)).as(query).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableTypeConflict");
  }

  private void assertShadowing(final String query) {
    assertThatThrownBy(() -> explain(query)).as(query).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
  }

  private void assertValid(final String query) {
    assertThatCode(() -> explain(query)).as(query).doesNotThrowAnyException();
  }

  private void explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}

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
package com.arcadedb.query.opencypher.optimizer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.executor.operators.ExpandAll;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which hops of a pattern keep their relationship in the row, to walk none twice. A hop that cannot share one with any other hop of
 * its clause keeps none, and follows the neighbours of a vertex without an object per relationship (#15731).
 */
class RelationshipTrackingTest extends TestHelper {

  @BeforeEach
  void schema() {
    for (final String type : new String[] { "A", "B", "C", "D" })
      database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE VERTEX TYPE BC EXTENDS B, C");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE ST EXTENDS S, T");
  }

  @ParameterizedTest
  @CsvSource(delimiter = ';', value = {
      // the starts, or the ends, are of types no vertex shares
      "(a:A)-[:R]->(b:B)-[:R]->(c:B); 0",
      "(a:A)-[:R]->(b:B|C)-[:R]->(c:B|C); 0",
      "(a:A)-[:R]->(b:B|C)-[:R]->(c); 0",
      "(a)-[:R]->(b:B|C)-[:R]->(c:A|D); 0",
      "(c:B|C)<-[:R]-(b:B|C)<-[:R]-(a:A); 0",
      "(a:A)-[:R]->(:B|C)-[:R]->(c:B|C); 0",
      "(a:A)-[:R]->(b:B), (c:D)-[:R]->(b); 0",
      "(a:A)-[:R]->(b:B)<-[:R]-(c:D); 0",
      // the label of b is written in another part of the pattern
      "(a:A)-[:R]->(b)-[:R]->(c), (b:B); 0",
      // both start, or both end, at the same types: what counts is where the relationship starts, not where the hop does
      "(a:A)-[:R]->(b:B)<-[:R]-(c:A); 2",
      "(b:B)<-[:R]-(a:A)-[:R]->(c:B); 2",
      // one alternative in common is enough
      "(a:A)-[:R]->(b:A|B)-[:R]->(c:A|B); 2",
      "(a:B|C)-[:R]->(b:C|D)-[:R]->(c:D|C); 2",
      // B and C share the subtype BC
      "(a:B)-[:R]->(b:C)-[:R]->(c); 2",
      // nothing is known of a node with no label, or with a label the schema does not have
      "(a:A)-[:R]->(b)-[:R]->(c); 2",
      "(a:A)-[:R]->(b:B|Missing)-[:R]->(c); 2",
      // an undirected hop has no known start
      "(a:A)-[:R]-(b:B|C)-[:R]->(c:B|C); 2",
      // only the hops that can share one: the first starts from an A
      "(a:A)-[:R]->(b:B|C)-[:R]->(c:B|C)-[:R]->(d:B|C); 2",
      // the types alone tell them apart
      "(a)-[:R]->(b)-[:S]->(c); 0",
      // S and T share the subtype ST
      "(a)-[:S]->(b)-[:T]->(c); 2",
      "(a)-[:R|S]->(b)-[:T]->(c); 2" })
  void onlyHopsThatCanShareARelationshipKeepIt(final String pattern, final int tracked) {
    final CypherOptimizer optimizer = new CypherOptimizer((DatabaseInternal) database,
        new Cypher25AntlrParser().parse("MATCH " + pattern + " RETURN 1 AS one"), Map.of());
    int found = 0;
    int hops = 0;
    for (PhysicalOperator operator = optimizer.optimize().getRootOperator(); operator != null; operator = operator.getChild())
      if (operator instanceof ExpandAll expand) {
        ++hops;
        if (expand.getEdgeTrackingVar() != null)
          ++found;
        else
          // it compares itself with no other hop either, or it would read every relationship to do so
          assertThat(expand.getSameClausePrecedingRelVars()).as(pattern).isNullOrEmpty();
      }
    assertThat(hops).as("hops of " + pattern).isGreaterThanOrEqualTo(2);
    assertThat(found).as(pattern).isEqualTo(tracked);
  }
}

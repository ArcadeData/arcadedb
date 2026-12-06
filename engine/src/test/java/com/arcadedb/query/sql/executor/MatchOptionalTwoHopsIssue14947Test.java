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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14947: an {@code optional: true} node reached by two hops is bound only to a vertex both hops reach, else to null,
 * and the row is kept. The second hop dropped the row when it reached another vertex than the first, and bound its own vertex
 * when the first hop had found nothing.
 */
class MatchOptionalTwoHopsIssue14947Test extends TestHelper {

  @BeforeEach
  void graph() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE EDGE TYPE Friend");
      database.command("sql", "CREATE EDGE TYPE Colleague");
      database.command("sql", "CREATE VERTEX TYPE Thing");
      // ann: friend and colleague bob; bob: friend cid, colleague dan; cid: colleague ann only; dan: nothing
      // eve: friends x and y, colleague x; gus: friends x and y, colleague z
      database.command("opencypher", """
          CREATE (ann:Person {name: 'ann'}), (bob:Person {name: 'bob'}), (cid:Person {name: 'cid'}), (dan:Person {name: 'dan'}),
          (ann)-[:Friend]->(bob), (ann)-[:Colleague]->(bob), (bob)-[:Friend]->(cid), (bob)-[:Colleague]->(dan),
          (cid)-[:Colleague]->(ann),
          (eve:Person {name: 'eve'}), (gus:Person {name: 'gus'}), (x:Thing {name: 'x'}), (y:Thing {name: 'y'}), (z:Thing {name: 'z'}),
          (eve)-[:Friend]->(x), (eve)-[:Friend]->(y), (eve)-[:Colleague]->(x),
          (gus)-[:Friend]->(x), (gus)-[:Friend]->(y), (gus)-[:Colleague]->(z)""");
    });
  }

  @Test
  void friendHopFirst() {
    assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true}, {as: p}.out('Colleague'){as: f, optional: true} "
        + "RETURN p.name AS p, f.name AS f")).containsExactly("ann:bob", "bob:null", "cid:null", "dan:null", "eve:x", "gus:null");
  }

  @Test
  void colleagueHopFirst() {
    assertThat(rows("MATCH {type: Person, as: p}.out('Colleague'){as: f, optional: true}, {as: p}.out('Friend'){as: f, optional: true} "
        + "RETURN p.name AS p, f.name AS f")).containsExactly("ann:bob", "bob:null", "cid:null", "dan:null", "eve:x", "gus:null");
  }

  @Test
  void otherHopIsANestedPath() {
    assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true}, {as: p}.(out('Colleague')){as: f, optional: true} "
        + "RETURN p.name AS p, f.name AS f")).containsExactly("ann:bob", "bob:null", "cid:null", "dan:null", "eve:x", "gus:null");
  }

  /**
   * The hops into f start from p and from q, and the optional hop from p is written before the hop that binds q: it runs after it,
   * so it can check the hop from q (one row per pair of edges, as for openCypher OPTIONAL MATCH (p)-->(f), (q)-->(f)).
   */
  @Test
  void hopsFromDifferentStarts() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("opencypher", """
          CREATE (a:V {name: 'a'}), (b:V {name: 'b'}), (c:V {name: 'c'}), (d:V {name: 'd'}),
          (a)-[:L]->(b), (b)-[:L]->(c), (a)-[:L]->(c), (a)-[:L]->(c), (c)-[:L]->(d)""");
    });
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "MATCH {type: V, as: p}.out('L'){as: f, optional: true}, {as: p}.out('L'){as: q}, "
        + "{as: q}.out('L'){as: f, optional: true} RETURN p.name AS p, q.name AS q, f.name AS f")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty("p") + ":" + r.getProperty("q") + ":" + r.getProperty("f"));
      }
    }
    out.sort(null);
    assertThat(out).containsExactly("a:b:c", "a:b:c", "a:c:null", "a:c:null", "b:c:null", "c:d:null");
  }

  @Test
  void singleOptionalHopUnchanged() {
    assertThat(rows("MATCH {type: Person, as: p}.out('Colleague'){as: f, optional: true} RETURN p.name AS p, f.name AS f"))
        .containsExactly("ann:bob", "bob:dan", "cid:ann", "dan:null", "eve:x", "gus:z");
  }

  private List<String> rows(final String query) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty("p") + ":" + r.getProperty("f"));
      }
    }
    out.sort(null);
    return out;
  }
}

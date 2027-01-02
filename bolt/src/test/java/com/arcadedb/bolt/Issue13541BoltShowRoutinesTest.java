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
package com.arcadedb.bolt;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13541, the parts of the Bolt interception that need no server: which statements are a {@code SHOW PROCEDURES} /
 * {@code SHOW FUNCTIONS} command, and how the calls the Bolt layer answers itself are merged into the engine's listing.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13541BoltShowRoutinesTest {

  @Test
  void theRoutineCommandsAreRecognized() {
    for (final String query : new String[] { "SHOW PROCEDURES", "show procedure", "SHOW  PROCEDURES\n YIELD name", "SHOW FUNCTIONS",
        "SHOW FUNCTION", "SHOW ALL FUNCTIONS", "SHOW BUILT IN FUNCTIONS YIELD *", "SHOW USER DEFINED FUNCTIONS WHERE name = 'x'",
        "SHOW PROCEDURES;", "// probe\nSHOW PROCEDURES", "// probe\rSHOW PROCEDURES", "// probe\r\nSHOW FUNCTIONS",
        "/* probe */ SHOW FUNCTIONS", "SHOW /* metadata */ PROCEDURES", "SHOW/* metadata */PROCEDURES", "SHOW // metadata\nPROCEDURES",
        "show /* a */ /* b */ all functions yield name", "/* lead */ SHOW /* metadata */ FUNCTIONS" })
      assertThat(BoltSystemProcedures.isShowRoutinesQuery(BoltSystemProcedures.normalize(query))).as(query).isTrue();
  }

  /** A statement that only mentions the words belongs to another branch of the interception, or to the engine. */
  @Test
  void aStatementThatOnlyMentionsARoutineIsNotOne() {
    for (final String query : new String[] { "SHOW INDEXES WHERE name CONTAINS ' function'",
        "SHOW CONSTRAINTS WHERE name CONTAINS ' procedure'", "SHOW INDEXES YIELD name AS function", "SHOW DATABASES",
        "SHOW FUNCTIONALITY", "SHOW PROCEDURESQUE", "SHOW USER DEFINED", "MATCH (n) RETURN 'show procedures' AS s",
        "// SHOW PROCEDURES\rSHOW INDEXES", "SHOW /* PROCEDURES */ INDEXES", "SHOW // PROCEDURES\nINDEXES" })
      assertThat(BoltSystemProcedures.isShowRoutinesQuery(BoltSystemProcedures.normalize(query))).as(query).isFalse();
  }

  @Test
  void theCallsOfTheBoltLayerAreMergedInNameOrder() {
    final List<String> fields = List.of("name", "description", "mode", "worksOnSystem");
    final List<List<Object>> engineRows = List.of(row("algo.bfs", "", "READ", false), row("db.labels", "", "READ", false),
        row("dbms.zeta", "", "READ", false), row("merge.node", "", "WRITE", false));

    final List<List<Object>> merged = BoltSystemProcedures.withBoltProcedures(fields, engineRows);

    assertThat(merged.stream().map(r -> (String) r.getFirst()).toList()).containsExactly("algo.bfs", "db.labels",
        "dbms.licenseAgreementDetails", "dbms.listDatabases", "dbms.showCurrentUser", "dbms.showDatabase", "dbms.zeta", "merge.node");
    for (final List<Object> row : merged)
      assertThat(row).as((String) row.getFirst()).hasSize(fields.size());
    // dbms.components, dbms.info, db.ping and dbms.clientConfig are registry procedures (#13719): the engine lists them, this layer does not
    final List<Object> licence = merged.get(2);
    assertThat(licence.get(1)).isInstanceOf(String.class);
    assertThat(licence.get(2)).isEqualTo("DBMS");
    assertThat(licence.get(3)).isEqualTo(true);
    // the table handed in is the engine's: it is not the one that grows
    assertThat(engineRows).hasSize(4);
  }

  /** Every column of the full listing is answered for a Bolt-only call, aligned with the columns asked for. */
  @Test
  void aBoltCallAnswersEveryColumnOfTheFullListing() {
    final List<String> fields = List.of("signature", "name", "returnDescription", "argumentDescription", "admin", "mode", "option",
        "rolesExecution");

    final List<List<Object>> merged = BoltSystemProcedures.withBoltProcedures(fields, List.of());

    assertThat(merged).hasSize(4);
    final List<Object> components = merged.stream().filter(r -> "dbms.licenseAgreementDetails".equals(r.get(1))).findFirst().orElseThrow();
    assertThat(components.get(0)).isEqualTo("dbms.licenseAgreementDetails() :: (name :: ANY, status :: ANY, version :: ANY)");
    assertThat((List<?>) components.get(2)).hasSize(3);
    assertThat((List<?>) components.get(3)).isEmpty();
    assertThat(components.get(4)).isEqualTo(false);
    assertThat(components.get(5)).isEqualTo("DBMS");
    assertThat(components.get(6)).isNotNull();
    assertThat(components.get(7)).isNull();
    // the procedure's own columns, not those of the SHOW CURRENT USER command (#13921)
    final List<Object> currentUser = merged.stream().filter(r -> "dbms.showCurrentUser".equals(r.get(1))).findFirst().orElseThrow();
    assertThat(currentUser.get(0)).isEqualTo("dbms.showCurrentUser() :: (username :: ANY, roles :: ANY, flags :: ANY)");
  }

  /** The functions table has no {@code mode} column: nothing of the Bolt layer is added, and the order is the engine's. */
  @Test
  void aTableThatIsNotTheProceduresOneIsPassedThrough() {
    final List<String> fields = List.of("name", "category", "description");
    final List<List<Object>> engineRows = List.of(row("toString", null, ""), row("abs", null, ""));

    final List<List<Object>> passed = BoltSystemProcedures.withBoltProcedures(fields, engineRows);

    assertThat(passed).containsExactlyElementsOf(engineRows);
    // a list of its own, which the stream may consume
    assertThat(passed).isNotSameAs(engineRows).isInstanceOf(ArrayList.class);
  }

  private static List<Object> row(final Object... values) {
    return Arrays.asList(values);
  }
}

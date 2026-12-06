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
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13919: a {@code CALL} of a name no registry answers is refused when the statement is planned, as Neo4j does, whether or not a row reaches
 * it; it was refused only when the first row arrived, so after a {@code MATCH} that found nothing a misspelt procedure read as "no data".
 */
class CypherUnknownProcedureAtPlanTimeIssue13919Test extends TestHelper {
  @Test
  void anUnknownProcedureIsRefusedWhenNoRowReachesIt() {
    for (final String query : new String[] {
        "MATCH (n:NoSuchLabelAtAll) CALL my.procedure() YIELD x RETURN n",
        "MATCH (n:NoSuchLabelAtAll) CALL my.procedure(n) YIELD x WITH n RETURN n",
        "UNWIND [] AS i CALL no.such.proc(i) YIELD y RETURN y",
        "MATCH (n:NoSuchLabelAtAll) CALL { CALL my.procedure() YIELD x RETURN x } RETURN n",
        "MATCH (n:NoSuchLabelAtAll) OPTIONAL CALL my.procedure() YIELD x RETURN n" })
      assertThatThrownBy(() -> database.query("opencypher", query).close()).as(query).isInstanceOf(UnknownProcedureException.class);
  }

  @Test
  void anUnknownProcedureIsRefusedInACommandToo() {
    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:NoSuchLabelAtAll) CALL my.procedure() YIELD x RETURN n").close())
        .isInstanceOf(UnknownProcedureException.class);
  }

  @Test
  void aKnownProcedureStillRunsWhenNoRowReachesIt() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:NoSuchLabelAtAll) CALL db.labels() YIELD label RETURN n")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void aUserDefinedFunctionCalledAsAProcedureStillResolves() {
    database.command("sql", "DEFINE FUNCTION planlib.twice \"SELECT :x * 2\" PARAMETERS [x] LANGUAGE sql");
    try (final ResultSet rs = database.command("opencypher", "MATCH (n:NoSuchLabelAtAll) CALL planlib.twice(1) YIELD value RETURN n")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }
}

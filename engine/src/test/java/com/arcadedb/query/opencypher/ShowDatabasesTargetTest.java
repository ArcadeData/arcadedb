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
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14061: the database a {@code SHOW DATABASE[S] [name | $parameter]} command selects is read from what stands between its
 * keywords and its {@code YIELD}/{@code WHERE} tail, and anything there that is not a single name or parameter is refused.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ShowDatabasesTargetTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = { "SHOW DATABASES", "show database", "SHOW DATABASES;", "SHOW DATABASES YIELD name", "SHOW DATABASES WHERE name = 'x'",
      "/* c */ SHOW DATABASES // c\n YIELD name RETURN name", "SHOW DATABASES YIELD name WHERE name <> 'a' RETURN name ORDER BY name" })
  void aCommandWithNoNameSelectsNothing(final String query) {
    assertThat(ShowCommandTail.namedDatabase(database, query, Map.of())).as(query).isNull();
  }

  @Test
  void aNameIsTheOneInFrontOfTheTail() {
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES neo4j", Map.of())).isEqualTo("neo4j");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASE `my db`;", Map.of())).isEqualTo("my db");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES `a``b`", Map.of())).isEqualTo("a`b");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES composite.sub", Map.of())).isEqualTo("composite.sub");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES fuzzdb YIELD name", Map.of())).isEqualTo("fuzzdb");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES fuzzdb WHERE name = 'where'", Map.of())).isEqualTo("fuzzdb");
    assertThat(ShowCommandTail.namedDatabase(database, "// SHOW DATABASES wrong\nSHOW DATABASES right", Map.of())).isEqualTo("right");
  }

  /** A keyword after the dollar sign is the name of the parameter, not the start of the tail. */
  @Test
  void aParameterNamedLikeAClauseIsAParameter() {
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $where", Map.of("where", "system"))).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $yield;", Map.of("yield", "system"))).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $yield YIELD name", Map.of("yield", "system"))).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $a WHERE name = $where", Map.of("a", "x", "where", "y")))
        .isEqualTo("x");
  }

  /** A token index counts code points: a character outside the Basic Multilingual Plane takes two chars of the string. */
  @Test
  void aCharacterOutsideTheBasicPlaneDoesNotShiftTheHead() {
    final String emoji = "😀";
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES /*" + emoji + "*/ system;", Map.of())).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES /*" + emoji + "*/ system", Map.of())).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES /*" + emoji + "*/ system YIELD name", Map.of())).isEqualTo("system");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES `db" + emoji + "` WHERE name = 'x'", Map.of())).isEqualTo("db" + emoji);
    assertThat(ShowCommandTail.namedDatabase(database, "/*" + emoji + emoji + "*/ SHOW DATABASES system;", Map.of())).isEqualTo("system");
  }

  @Test
  void aParameterNamesTheDatabaseWithItsValue() {
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $db", Map.of("db", "alpha"))).isEqualTo("alpha");
    assertThat(ShowCommandTail.namedDatabase(database, "SHOW DATABASES $db YIELD name", Map.of("db", "alpha", "other", 1))).isEqualTo("alpha");

    assertThatThrownBy(() -> ShowCommandTail.namedDatabase(database, "SHOW DATABASES $db", Map.of()))
        .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("db");
    final Map<String, Object> nullValue = new HashMap<>();
    nullValue.put("db", null);
    assertThatThrownBy(() -> ShowCommandTail.namedDatabase(database, "SHOW DATABASES $db", nullValue))
        .isInstanceOf(CommandParameterMissingException.class);
    assertThatThrownBy(() -> ShowCommandTail.namedDatabase(database, "SHOW DATABASES $db", Map.of("db", 5L)))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("must be a string");
  }

  @ParameterizedTest
  @ValueSource(strings = { "SHOW DATABASES garbage garbage", "SHOW DATABASES * name RETURN count(*) AS c", "SHOW DATABASES )",
      "SHOW DATABASES a b YIELD name", "SHOW DATABASES a.", "SHOW DATABASES 5",
      "SHOW DATABASES 'quoted'", "SHOW DATABASES a UNION SHOW DATABASES b", "SHOW DATABASES a ; SHOW DATABASES", "SHOW DATABASES $" })
  void textThatIsNotASingleNameIsRefused(final String query) {
    assertThatThrownBy(() -> ShowCommandTail.namedDatabase(database, query, Map.of("db", "alpha"))).as(query)
        .isInstanceOf(CommandParsingException.class);
  }
}

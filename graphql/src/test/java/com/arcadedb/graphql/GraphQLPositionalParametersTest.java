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
package com.arcadedb.graphql;

import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An HTTP request that sends its {@code params} as a JSON array reaches the GraphQL engine as a positional {@code <key>, <value>...}
 * list. A key that is not a String is a mistake of the caller: it is refused as an {@link IllegalArgumentException}, which the HTTP
 * API answers as 400, and not cast to a String, where a {@link ClassCastException} answered 500.
 */
class GraphQLPositionalParametersTest extends AbstractGraphQLTest {
  private static final String SDL   = "type Query { bookById(id: String): Book } type Book { id: String name: String }";
  private static final String QUERY = "query Q($i: String) { bookById(id: $i) { id name } }";

  @Test
  void aKeyThatIsNotAStringIsRefusedAsABadArgument() {
    executeTest(database -> {
      database.command("graphql", SDL);

      assertThatThrownBy(() -> database.query("graphql", QUERY, 1, 2)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("position 0");
      assertThatThrownBy(() -> database.command("graphql", QUERY, "i", "book-1", true, false)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("position 2");
      assertThatThrownBy(() -> database.query("graphql", QUERY, null, "book-1")).isInstanceOf(IllegalArgumentException.class);
      return null;
    });
  }

  @Test
  void stringKeysStillBindTheVariables() {
    executeTest(database -> {
      database.command("graphql", SDL);

      try (final ResultSet resultSet = database.query("graphql", QUERY, "i", "book-1")) {
        assertThat(resultSet.hasNext()).isTrue();
        assertThat(resultSet.next().<String>getProperty("name")).isEqualTo("Harry Potter and the Philosopher's Stone");
      }
      return null;
    });
  }
}

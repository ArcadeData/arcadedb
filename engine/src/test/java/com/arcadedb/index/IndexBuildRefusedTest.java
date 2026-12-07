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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issues #14102 and #14115: an index build refused for the definition the caller wrote, or for a key a {@code NULL_STRATEGY ERROR} index
 * refuses, is an {@link IndexBuildRefusedException}; a build refused for what is not a refusal of the caller's input keeps the plain
 * {@link IndexException}.
 */
class IndexBuildRefusedTest extends TestHelper {

  @Test
  void aDefinitionTheIndexTypeRefusesIsABuildRefusedNamingTheIndex() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.n INTEGER");
    database.command("sql", "CREATE PROPERTY D.s STRING");

    for (final String statement : new String[] { "CREATE INDEX ON D (n) FULL_TEXT", "CREATE INDEX ON D (n) GEOSPATIAL",
        "CREATE INDEX ON D (s) FULL_TEXT METADATA {\"analyzer\": \"Nope\"}" }) {
      final Throwable refusal = catchThrowable(() -> database.command("sql", statement).close());

      assertThat(refusal).as(statement).isInstanceOf(IndexBuildRefusedException.class).hasMessageContaining("Error on creating index on type 'D'");
      assertThat(CauseChain.find(refusal, IllegalArgumentException.class)).as(statement).isNotNull();
    }
    assertThat(database.getSchema().getType("D").getAllIndexes(false)).isEmpty();
  }

  @Test
  void aUniqueFullTextOrGeospatialIndexIsABuildRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE UF");
    database.command("sql", "CREATE PROPERTY UF.s STRING");

    for (final String statement : new String[] { "CREATE INDEX ON UF (s) FULL_TEXT", "CREATE INDEX ON UF (s) GEOSPATIAL" }) {
      final Throwable refusal = catchThrowable(() -> database.getSchema().buildTypeIndex("UF", new String[] { "s" })
          .withType(statement.endsWith("FULL_TEXT") ? Schema.INDEX_TYPE.FULL_TEXT : Schema.INDEX_TYPE.GEOSPATIAL)
          .withUnique(true)
          .create());

      assertThat(refusal).as(statement).isInstanceOf(IndexBuildRefusedException.class);
      assertThat(CauseChain.find(refusal, InvalidIndexDefinitionException.class)).as(statement).isNotNull();
    }
    assertThat(database.getSchema().getType("UF").getAllIndexes(false)).isEmpty();
  }

  @Test
  void aReservedFullTextPropertyNameIsABuildRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE RP");
    database.command("sql", "CREATE PROPERTY RP.__arcadedb_default_field__ STRING");

    final Throwable refusal = catchThrowable(() -> database.command("sql", "CREATE INDEX ON RP (__arcadedb_default_field__) FULL_TEXT").close());

    assertThat(refusal).isInstanceOf(IndexBuildRefusedException.class);
    assertThat(CauseChain.find(refusal, InvalidIndexDefinitionException.class)).isNotNull();
    assertThat(database.getSchema().getType("RP").getAllIndexes(false)).isEmpty();
  }

  @Test
  void aNullKeyUnderNullStrategyErrorIsABuildRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE N");
    database.command("sql", "CREATE PROPERTY N.a INTEGER");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO N SET a = 1").close();
      database.command("sql", "INSERT INTO N SET b = 2").close();
    });

    final Throwable refusal = catchThrowable(() -> database.command("sql", "CREATE INDEX ON N (a) NOTUNIQUE NULL_STRATEGY ERROR").close());

    assertThat(refusal).isInstanceOf(IndexBuildRefusedException.class);
    assertThat(CauseChain.find(refusal, IllegalArgumentException.class)).hasMessageContaining("cannot be NULL");
  }

  @Test
  void aBuildRefusedForDuplicateKeysKeepsItsOwnType() {
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE PROPERTY U.a INTEGER");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO U SET a = 1").close();
      database.command("sql", "INSERT INTO U SET a = 1").close();
    });

    final Throwable refusal = catchThrowable(() -> database.command("sql", "CREATE INDEX ON U (a) UNIQUE").close());

    assertThat(refusal).isInstanceOf(IndexException.class).isNotInstanceOf(IndexBuildRefusedException.class);
    assertThat(CauseChain.find(refusal, DuplicatedKeyException.class)).isNotNull();
  }
}

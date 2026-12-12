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
 * Issues #14102 and #14115: an index build refused by the index factory for the definition the caller wrote (an analyzer class that
 * does not exist), or for a key a {@code NULL_STRATEGY ERROR} index refuses, is an {@link IndexBuildRefusedException}; a build
 * refused for what is not a refusal of the caller's input keeps the plain {@link IndexException}. A definition the statement alone
 * gets wrong never reaches the build: it is refused before it, as the plain {@link IllegalArgumentException} it is (issue #12809).
 */
class IndexBuildRefusedTest extends TestHelper {

  @Test
  void anAnalyzerThatCannotBeInstantiatedIsABuildRefusedNamingTheIndex() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.s STRING");

    // a class that does not exist, and one that exists and is no Lucene analyzer
    for (final String analyzer : new String[] { "Nope", "java.lang.String" }) {
      final Throwable refusal = catchThrowable(
          () -> database.command("sql", "CREATE INDEX ON D (s) FULL_TEXT METADATA {\"analyzer\": \"" + analyzer + "\"}").close());

      assertThat(refusal).as(analyzer).isInstanceOf(IndexBuildRefusedException.class)
          .hasMessageContaining("Error on creating index on type 'D'").hasMessageContaining("Cannot instantiate analyzer: " + analyzer);
      assertThat(CauseChain.find(refusal, InvalidIndexDefinitionException.class)).as(analyzer).isNotNull();
    }
    assertThat(database.getSchema().getType("D").getAllIndexes(false)).isEmpty();

    // the definition the type accepts still builds
    database.command("sql", "CREATE INDEX ON D (s) FULL_TEXT").close();
    assertThat(database.getSchema().getType("D").getAllIndexes(false)).hasSize(1);
  }

  @Test
  void aDefinitionTheStatementAloneGetsWrongIsRefusedBeforeTheBuild() {
    database.command("sql", "CREATE DOCUMENT TYPE UF");
    database.command("sql", "CREATE PROPERTY UF.n INTEGER");
    database.command("sql", "CREATE PROPERTY UF.s STRING");
    database.command("sql", "CREATE PROPERTY UF.__arcadedb_default_field__ STRING");

    for (final Schema.INDEX_TYPE indexType : new Schema.INDEX_TYPE[] { Schema.INDEX_TYPE.FULL_TEXT, Schema.INDEX_TYPE.GEOSPATIAL }) {
      // a unique index, and one over a property that is not a STRING
      assertThat(catchThrowable(
          () -> database.getSchema().buildTypeIndex("UF", new String[] { "s" }).withType(indexType).withUnique(true).create()))
          .as("unique " + indexType).isExactlyInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot be unique");
      assertThat(catchThrowable(() -> database.command("sql", "CREATE INDEX ON UF (n) " + indexType).close()))
          .as("INTEGER " + indexType).isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("can only be defined on STRING properties");
    }
    // the property name the full-text query parser reserves
    assertThat(catchThrowable(() -> database.command("sql", "CREATE INDEX ON UF (__arcadedb_default_field__) FULL_TEXT").close()))
        .isExactlyInstanceOf(IllegalArgumentException.class).hasMessageContaining("is reserved for full-text indexes");

    assertThat(database.getSchema().getType("UF").getAllIndexes(false)).isEmpty();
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
    assertThat(CauseChain.find(refusal, IllegalArgumentException.class)).isInstanceOf(NullIndexKeyException.class)
        .hasMessageContaining("cannot be NULL");
    assertThat(database.getSchema().getType("N").getAllIndexes(false)).isEmpty();
  }

  @Test
  void aNullKeyRefusedOnAWriteIsStillAnIllegalArgument() {
    database.command("sql", "CREATE DOCUMENT TYPE W");
    database.command("sql", "CREATE PROPERTY W.a INTEGER");
    database.command("sql", "CREATE INDEX ON W (a) NOTUNIQUE NULL_STRATEGY ERROR").close();

    final Throwable refusal = catchThrowable(() -> database.transaction(() -> database.command("sql", "INSERT INTO W SET b = 2").close()));

    // the type the build recognises is the one every caller of a write already caught
    assertThat(CauseChain.find(refusal, IllegalArgumentException.class)).isInstanceOf(NullIndexKeyException.class)
        .hasMessageContaining("cannot be NULL");
    assertThat(refusal).isNotInstanceOf(IndexBuildRefusedException.class);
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

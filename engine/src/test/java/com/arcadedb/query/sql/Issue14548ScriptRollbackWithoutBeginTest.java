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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14548
 * <p>
 * A top-level {@code ROLLBACK} with no {@code BEGIN} in a script is refused before any statement runs, as a {@code COMMIT} with
 * no {@code BEGIN} is. It used to roll back the script's own transaction, and the statements after it committed one by one.
 */
class Issue14548ScriptRollbackWithoutBeginTest extends TestHelper {
  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
  }

  @Test
  void aRollbackWithoutBeginIsRefusedAndNothingIsStored() {
    assertThatThrownBy(() -> database.command("sqlscript", "INSERT INTO T SET v = 1;\nROLLBACK;\nINSERT INTO T SET v = 2;"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("ROLLBACK statement without a BEGIN");
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void aCommitWithoutBeginIsStillRefused() {
    assertThatThrownBy(() -> database.command("sqlscript", "INSERT INTO T SET v = 1;\nCOMMIT;"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("COMMIT statement without a BEGIN");
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void beginRollbackStillWorks() {
    database.command("sqlscript", "BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nBEGIN;\nINSERT INTO T SET v = 2;\nCOMMIT;").close();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }
}

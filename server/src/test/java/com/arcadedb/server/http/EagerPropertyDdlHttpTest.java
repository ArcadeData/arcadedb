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
package com.arcadedb.server.http;

import com.arcadedb.database.Document;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #7648: {@code ALTER PROPERTY ... NAME ... SYNC} and {@code DROP PROPERTY ... SYNC} refuse to run in the transaction of a caller,
 * so a plain {@code POST /api/v1/command} has to run them without the auto-commit wrapper.
 */
class EagerPropertyDdlHttpTest extends BaseGraphServerTest {

  @Test
  void plainCommandRunsTheSyncStatements() throws Exception {
    command(0, "CREATE DOCUMENT TYPE P7648");
    command(0, "CREATE PROPERTY P7648.a STRING");
    command(0, "INSERT INTO P7648 SET a = 'v'");

    assertThat(command(0, "ALTER PROPERTY P7648.a NAME b SYNC")).contains("\"recordsUpdated\":1");
    final DocumentType type = getServerDatabase(0, getDatabaseName()).getSchema().getType("P7648");
    assertThat(type.existsProperty("b")).isTrue();
    assertThat(record().getString("b")).isEqualTo("v");
    assertThat(record().has("a")).isFalse();

    assertThat(command(0, " /* comment */ drop property P7648.b SYNC")).contains("\"recordsUpdated\":1");
    assertThat(type.existsProperty("b")).isFalse();
    assertThat(record().has("b")).isFalse();
  }

  private Document record() {
    return (Document) getServerDatabase(0, getDatabaseName()).iterateType("P7648", false).next();
  }
}

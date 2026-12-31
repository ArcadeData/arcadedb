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
package com.arcadedb.query.polyglot;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A script works with the records, the schema and the statements of its database. The configuration, the record listeners and the
 * internals of the transaction are for host code, and so are the types whose instances the database keeps.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ScriptHostTypesTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = {//
      "database.getConfiguration().getValueAsString('arcadedb.typeDefaultBuckets', '')",//
      "database.getEvents()['registerListener(com.arcadedb.event.AfterRecordReadListener)'](r => r)",//
      "database.getSchema().getType('Item').getEvents()['registerListener(com.arcadedb.event.AfterRecordReadListener)'](r => r)",//
      "database.getTransaction().addAfterCommitCallback(() => {})",//
      "database.getSchema().registerFunctionLibrary({ getName: () => 'l', getLanguage: () => null, getFunctions: () => [] })",//
      "database.getGraphEngine().registerEdgeWriteListener({})",//
      "database.setDataEncryption({ encrypt: d => d, decrypt: d => d })" })
  void whatIsForHostCodeIsNotForAScript(final String expression) {
    database.getSchema().createDocumentType("Item");
    final String script = "database.begin(); try { " + expression + "; } finally { database.rollback(); } 1";
    assertThatThrownBy(() -> database.command("js", script).close()).hasStackTraceContaining("TypeError");
    assertThat(database.getSchema().hasFunctionLibrary("l")).isFalse();
  }

  @Test
  void aScriptStillWorksWithItsDatabase() {
    database.getSchema().createDocumentType("Item");
    try (final ResultSet rs = database.command("js", """
        let n = 0;
        database.transaction(() => {
          database.newDocument('Item').set('n', 1).save();
          database.scanType('Item', true, r => { n++; return true; });
        });
        n + database.countType('Item', true)""")) {
      assertThat(rs.next().<Number>getProperty("value").intValue()).isEqualTo(2);
    }
  }
}

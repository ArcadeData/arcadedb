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
package com.arcadedb.index.lsm;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexBuildMode;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14927: an index key too big for one index page was refused with a plain IndexException, which no protocol classifies:
 * a server fault for a value the caller sent. The refusal is a ValidationException, whichever path writes the key: a commit, an
 * index built record by record over a value already stored, and the sorted build.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14927IndexKeyTooBigTest extends TestHelper {
  private static final int    PAGE_SIZE = 1_024;
  private static final String TOO_BIG   = "a".repeat(PAGE_SIZE * 4);

  @Test
  void aCommitOfAKeyTooBigIsRefusedAsAValidationError() {
    final DocumentType type = database.getSchema().createDocumentType("Committed14927");
    type.createProperty("t", Type.STRING);
    database.getSchema().buildTypeIndex("Committed14927", new String[] { "t" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(false).withPageSize(PAGE_SIZE).create();

    final Throwable refusal = catchThrowable(
        () -> database.transaction(() -> database.newDocument("Committed14927").set("t", TOO_BIG).save()));

    assertRefusedAsValidation(refusal);
    assertThat(database.countType("Committed14927", false)).isZero();
    assertThat(database.query("sql", "SELECT count(@rid) AS c FROM Committed14927").next().<Long>getProperty("c")).isZero();

    // The index still takes a key that fits
    database.transaction(() -> database.newDocument("Committed14927").set("t", "fits").save());
    assertThat(database.query("sql", "SELECT FROM Committed14927 WHERE t = 'fits'").stream().count()).isEqualTo(1);
  }

  @Test
  void anIndexBuiltRecordByRecordOverAKeyTooBigIsRefusedAsAValidationError() {
    assertBuildIsRefused("RecordByRecord14927", IndexBuildMode.DEFAULT);
  }

  @Test
  void aSortedBuildOverAKeyTooBigIsRefusedAsAValidationError() {
    assertBuildIsRefused("Sorted14927", IndexBuildMode.SORTED);
  }

  private void assertBuildIsRefused(final String typeName, final IndexBuildMode mode) {
    final DocumentType type = database.getSchema().createDocumentType(typeName);
    type.createProperty("t", Type.STRING);
    database.transaction(() -> {
      database.newDocument(typeName).set("t", "fits").save();
      database.newDocument(typeName).set("t", TOO_BIG).save();
    });

    final Throwable refusal = catchThrowable(
        () -> database.getSchema().buildTypeIndex(typeName, new String[] { "t" }).withType(Schema.INDEX_TYPE.LSM_TREE)
            .withBuildMode(mode).withUnique(false).withPageSize(PAGE_SIZE).create());

    assertRefusedAsValidation(refusal);
    assertThat(type.getAllIndexes(false)).as("the failed build leaves no index behind").isEmpty();
    assertThat(database.query("sql", "SELECT count(@rid) AS c FROM " + typeName).next().<Long>getProperty("c")).isEqualTo(2);
  }

  private static void assertRefusedAsValidation(final Throwable refusal) {
    assertThat(refusal).as("the write must be refused").isNotNull();
    final ValidationException invalid = CauseChain.find(refusal, ValidationException.class);
    assertThat(invalid).as("refused as %s", refusal).isNotNull();
    assertThat(invalid.getMessage()).contains("is too big to fit in a single page");
    assertThat(invalid.getKind()).as("no declared constraint refused it").isNull();
    assertThat(ErrorCategory.of(refusal)).isEqualTo(ErrorCategory.VALIDATION);
  }
}

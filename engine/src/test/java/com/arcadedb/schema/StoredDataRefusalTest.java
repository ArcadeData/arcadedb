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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression for issue #12037: a schema statement refused because of the data already stored left as a
 * {@code CommandExecutionException} (MANDATORY and NOTNULL over records that lack the value), which HTTP answers 500, while MIN,
 * MAX and REGEXP refusals of the same kind answered 400. They leave as the type a write the same rule refuses already has: a
 * {@link ValidationException} naming the constraint. So does the refusal to change the partition key of a stored record.
 */
class StoredDataRefusalTest extends TestHelper {

  @Test
  void anExistenceConstraintOverRecordsThatViolateItIsAValidationRefusal() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p INTEGER");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET q = 1");
      database.command("sql", "INSERT INTO T SET p = null, n = null");
      database.command("sql", "INSERT INTO T SET p = 5");
    });

    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.m INTEGER (MANDATORY true)"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot create property 'T.m'")
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.MANDATORY));
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.n INTEGER (NOTNULL true)"))
        .isInstanceOf(ValidationException.class)
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.NOT_NULL));
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.p MANDATORY true"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot set MANDATORY")
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.MANDATORY));
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.p NOTNULL true"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot set NOTNULL")
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.NOT_NULL));

    // and nothing was declared
    final DocumentType type = database.getSchema().getType("T");
    assertThat(type.existsProperty("m")).isFalse();
    assertThat(type.existsProperty("n")).isFalse();
    assertThat(type.getProperty("p").isMandatory()).isFalse();
    assertThat(type.getProperty("p").isNotNull()).isFalse();
  }

  /** A value constraint keeps the kind of the value check it was refused by, and that check stays the cause. */
  @Test
  void aValueConstraintOverRecordsThatViolateItKeepsItsKindAndItsCause() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p INTEGER");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET p = 5, m = 5"));

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.p MIN 10"))
        .isInstanceOf(ValidationException.class)
        .hasCauseInstanceOf(ValidationException.class)
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.MIN));
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.m INTEGER (MIN 10)"))
        .isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("T").getProperty("p").getMin()).isNull();
  }

  @Test
  void changingThePartitionKeyIsAValidationRefusal() {
    createPartitionedType();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 1"));

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET k = 2")))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot modify the partition key");
  }

  // Regression: #15035 an index build over a stored value the declared key type cannot read is a refusal naming the record
  @Test
  void anIndexOverAStoredValueTheDeclaredTypeCannotReadIsAValidationRefusalNamingTheRecord() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET x = 1");
      database.command("sql", "INSERT INTO T SET x = 'abc'");
    });
    // the schema API declares the property without holding the stored records to it, which CREATE PROPERTY does
    database.getSchema().getType("T").createProperty("x", Type.INTEGER);
    final RID rid = database.query("sql", "SELECT FROM T WHERE x = 'abc'").next().getIdentity().get();

    // the record-at-a-time build, a UNIQUE one, the sorted build, and the HASH index, which converts its keys the same way
    for (final String statement : new String[] { "CREATE INDEX ON T (x) NOTUNIQUE", "CREATE INDEX ON T (x) UNIQUE",
        "CREATE INDEX ON T (x) NOTUNIQUE METADATA {\"buildMode\": \"SORTED\"}", "CREATE INDEX ON T (x) NOTUNIQUE_HASH",
        "CREATE INDEX ON T (x) UNIQUE_HASH" }) {
      assertThatThrownBy(() -> database.command("sql", statement)).as(statement)
          .isInstanceOf(ValidationException.class)
          .hasMessageContaining("Cannot index record " + rid)
          .hasMessageContaining("abc")
          .hasCauseInstanceOf(IllegalArgumentException.class)
          .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.TYPE));
      // nothing of the refused index is left
      assertThat(database.getSchema().getType("T").getAllIndexes(false)).as(statement).isEmpty();
    }

    // the schema API is refused the same way
    assertThatThrownBy(() -> database.getSchema().buildTypeIndex("T", new String[] { "x" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(false).create())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot index record " + rid);
    assertThat(database.getSchema().getType("T").getAllIndexes(false)).isEmpty();

    // once the record the message names is fixed, the build goes through and the index answers
    database.transaction(() -> database.command("sql", "UPDATE T SET x = 2 WHERE x = 'abc'"));
    database.command("sql", "CREATE INDEX ON T (x) NOTUNIQUE");
    assertThat(database.getSchema().getType("T").getAllIndexes(false)).hasSize(1);
    assertThat(database.query("sql", "SELECT FROM T WHERE x = 2").stream().count()).isEqualTo(1);
  }

  // Regression: #15035 the record the caller's own transaction wrote is indexed by the second half of the build, refused the same way
  @ParameterizedTest
  @ValueSource(strings = { "NOTUNIQUE", "UNIQUE", "NOTUNIQUE_HASH", "UNIQUE_HASH" })
  void anIndexOverAValueTheCallerTransactionWroteIsAValidationRefusalNamingTheRecord(final String kind) {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET x = 1"));
    database.begin();
    try {
      final RID rid = database.command("sql", "INSERT INTO T SET x = 'abc'").next().getIdentity().get();
      database.getSchema().getType("T").createProperty("x", Type.INTEGER);

      assertThatThrownBy(() -> database.command("sql", "CREATE INDEX ON T (x) " + kind))
          .isInstanceOf(ValidationException.class)
          .hasMessageContaining("Cannot index record " + rid)
          .hasMessageContaining("abc")
          .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.TYPE));
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(database.getSchema().getType("T").getAllIndexes(false)).isEmpty();
  }

  private void createPartitionedType() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 4");
    database.command("sql", "CREATE PROPERTY T.k INTEGER");
    database.command("sql", "CREATE INDEX ON T (k) UNIQUE");
    database.command("sql", "ALTER TYPE T BUCKETSELECTIONSTRATEGY `partitioned('k')`");
  }
}

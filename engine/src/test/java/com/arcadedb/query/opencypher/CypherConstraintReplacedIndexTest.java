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
import com.arcadedb.engine.Bucket;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #16374: a {@code UNIQUE} or {@code NODE KEY} constraint takes the place of a plain index on the same
 * properties, and that index is back, with its name and definition, once the constraint is dropped or when it is refused.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherConstraintReplacedIndexTest extends TestHelper {
  private static final int RECORDS = 200;

  @Nested
  class Dropped {
    @ParameterizedTest
    @CsvSource({ "IS UNIQUE, false", "IS UNIQUE, true", "IS NODE KEY, false", "IS NODE KEY, true" })
    void theReplacedIndexIsBack(final String requirement, final boolean declared) {
      createPeople(declared);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      assertPlainIndex("i1", "a");

      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a " + requirement);
      assertThat(database.getSchema().existsIndex("i1")).isFalse();
      assertThat(onlyIndex().isUnique()).isTrue();

      command("DROP CONSTRAINT c1");

      assertPlainIndex("i1", "a");
      assertThat(database.getSchema().getType("P").existsProperty("a")).isEqualTo(declared);
      // a property declared outside Cypher is listed as a type constraint
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(declared ? 1 : 0);
      // plain again: the duplicate the constraint refused goes in, and through the index
      command("CREATE (:P {a: 5, b: 0})");
      assertSeek("i1", "n.a = 5", 2);
      if (!declared) {
        // and it does not convert the value of a property nothing declares
        command("CREATE (:P {a: 5.5, b: 0})");
        assertSeek("i1", "n.a = 5.5", 1);
      }
    }

    @ParameterizedTest
    @ValueSource(strings = { "IS UNIQUE", "IS NODE KEY" })
    void aCompositeIndexIsBack(final String requirement) {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a, n.b)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE (n.a, n.b) " + requirement);
      command("DROP CONSTRAINT c1");

      assertPlainIndex("i1", "a", "b");
      assertSeek("i1", "n.a = 5 AND n.b = 5", 1);
    }

    @Test
    void anUnnamedIndexIsBackUnderItsDerivedName() {
      createPeople(false);
      command("CREATE INDEX FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT FOR (n:P) REQUIRE n.a IS UNIQUE");
      command("DROP CONSTRAINT constraint_P_a_unique");

      assertPlainIndex("P[a]", "a");
      assertSeek("P[a]", "n.a = 5", 1);
    }

    @Test
    void aRelationshipIndexIsBack() {
      command("CREATE INDEX i1 FOR ()-[r:R]-() ON (r.a)");
      command("CREATE CONSTRAINT c1 FOR ()-[r:R]-() REQUIRE r.a IS UNIQUE");
      command("DROP CONSTRAINT c1");

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("i1");
      assertThat(index.isUnique()).isFalse();
      assertThat(index.getTypeName()).isEqualTo("R");
    }

    @Test
    void theWholeDefinitionIsBack() {
      createPeople(true);
      database.getSchema().getType("P").createProperty("s", Type.STRING);
      command("MATCH (n:P) SET n.s = 'k' + n.a");
      database.getSchema().buildTypeIndex("P", new String[] { "s" }).withType(Schema.INDEX_TYPE.LSM_TREE).withCollations(List.of("CI"))
          .withPageSize(128 * 1024)
          .withNullStrategy(LSMTreeIndexAbstract.NULL_STRATEGY.INDEX).withIndexName("i1").create();

      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.s IS UNIQUE");
      command("DROP CONSTRAINT c1");

      final TypeIndex index = assertPlainIndex("i1", "s");
      assertThat(index.getPageSizeForNewFile()).isEqualTo(128 * 1024);
      assertThat(index.getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.INDEX);
      assertThat(index.getMetadataForNewFile().isCaseInsensitive(0)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void aHashIndexIsBack(final boolean unique) {
      createPeople(true);
      database.getSchema().buildTypeIndex("P", new String[] { "a" }).withType(Schema.INDEX_TYPE.HASH).withUnique(unique)
          .withIndexName("i1").create();

      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      assertThat(onlyIndex().getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
      command("DROP CONSTRAINT c1");

      assertThat(onlyIndex().getName()).isEqualTo("i1");
      assertThat(onlyIndex().getType()).isEqualTo(Schema.INDEX_TYPE.HASH);
      assertThat(onlyIndex().isUnique()).isEqualTo(unique);
    }

    @Test
    void aPointIndexIsBackAsOne() {
      command("CREATE POINT INDEX i1 FOR (n:P) ON (n.p)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.p IS UNIQUE");
      // the creation of another index forgets the kinds of the indexes that are gone
      command("CREATE INDEX other FOR (n:P) ON (n.b)");
      command("DROP CONSTRAINT c1");

      try (final ResultSet rs = database.query("opencypher", "SHOW POINT INDEXES")) {
        assertThat(rs.next().<String>getProperty("name")).isEqualTo("i1");
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void aVectorIndexIsBackWithTheDeclarationItMade() {
      command("CREATE (:P {v: [1.0, 2.0]}), (:P {v: [2.0, 1.0]})");
      command("CREATE VECTOR INDEX i1 FOR (n:P) ON (n.v) OPTIONS {indexConfig: {`vector.dimensions`: 2, "
          + "`vector.similarity_function`: 'euclidean'}}");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.v IS UNIQUE");
      assertThat(onlyIndex().getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
      command("CREATE INDEX other FOR (n:Q) ON (n.b)");
      command("DROP CONSTRAINT c1");

      assertThat(onlyIndex().getName()).isEqualTo("i1");
      assertThat(onlyIndex().getType()).isEqualTo(Schema.INDEX_TYPE.LSM_VECTOR);
      assertThat(onlyIndex().countEntries()).isEqualTo(2);
      // the declaration is the index's again: no type constraint, and it goes with the index
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(0);
      command("DROP INDEX i1");
      assertThat(database.getSchema().getType("P").existsProperty("v")).isFalse();
    }

    @Test
    void afterAReopen() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS NODE KEY");
      reopenDatabase();
      command("DROP CONSTRAINT c1");
      reopenDatabase();

      assertPlainIndex("i1", "a");
      assertSeek("i1", "n.a = 5", 1);
    }

    @Test
    void byTheNameOfTheUniqueIndex() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      command("DROP CONSTRAINT `P[a]`");

      assertPlainIndex("i1", "a");
    }

    @Test
    void itIsBackWithTheLastConstraintThatNeedsTheUniqueIndex() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT u FOR (n:P) REQUIRE n.a IS UNIQUE");
      command("CREATE CONSTRAINT k IF NOT EXISTS FOR (n:P) REQUIRE n.a IS NODE KEY");

      command("DROP CONSTRAINT u");
      assertThat(onlyIndex().isUnique()).isTrue();

      command("DROP CONSTRAINT k");
      assertPlainIndex("i1", "a");
      assertThat(database.getSchema().getType("P").existsProperty("a")).isFalse();
    }

    @Test
    void anEntryOfAnOlderVersionRestoresNothing() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      final DocumentType type = database.getSchema().getType("P");
      final JSONObject entry = new JSONObject((String) type.getCustomValue("cypher.constraint.c1"));
      assertThat(entry.has("replacedIndex")).isTrue();
      entry.remove("replacedIndex");
      type.setCustomValue("cypher.constraint.c1", entry.toString());

      command("DROP CONSTRAINT c1");

      assertThat(type.getAllIndexes(false)).isEmpty();
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(0);
    }

    @Test
    void aDefinitionThisVersionCannotReadDoesNotKeepTheConstraint() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      final DocumentType type = database.getSchema().getType("P");
      final JSONObject entry = new JSONObject((String) type.getCustomValue("cypher.constraint.c1"));
      entry.getJSONObject("replacedIndex").getJSONObject("definition").put("type", "A_KIND_TO_COME");
      type.setCustomValue("cypher.constraint.c1", entry.toString());

      command("DROP CONSTRAINT c1");

      assertThat(type.getAllIndexes(false)).isEmpty();
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(strings = { "CREATE INDEX i1 FOR (n:Q) ON (n.z)", "CREATE CONSTRAINT i1 FOR (n:Q) REQUIRE n.z IS NOT NULL",
        "CREATE FULLTEXT INDEX i1 FOR (n:Q|S) ON EACH [n.z]" })
    void aNameTakenMeanwhileLeavesTheDerivedOne(final String taker) {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      command(taker);
      command("DROP CONSTRAINT c1");

      assertPlainIndex("P[a]", "a");
      assertSeek("P[a]", "n.a = 5", 1);
    }

    @Test
    void aDerivedNameTakenMeanwhileIsNotTakenOver() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      database.command("sql", "DROP INDEX `P[a]`");
      command("CREATE INDEX i1 FOR (n:Q) ON (n.z)");
      command("CREATE INDEX `P[a]` FOR (n:Q) ON (n.y)");
      command("DROP CONSTRAINT c1");

      assertPlainIndex("P[a]_2", "a");
      assertThat(database.getSchema().getIndexByName("P[a]").getTypeName()).isEqualTo("Q");
      reopenDatabase();
      assertPlainIndex("P[a]_2", "a");
    }

    /** The key type of an undeclared property is known to the index alone: the Java API can choose another one than text. */
    @Test
    void theKeyTypeOfAnUndeclaredPropertyIsBack() {
      createPeople(false);
      createIndexWithLongKeys();
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      reopenDatabase();
      command("DROP CONSTRAINT c1");

      assertThat(assertPlainIndex("i1", "a").getKeyTypes()).containsExactly(Type.LONG);
      assertSeek("i1", "n.a = 5", 1);
    }

    @Test
    void anIndexCreatedMeanwhileIsKept() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      database.command("sql", "DROP INDEX `P[a]`");
      command("CREATE INDEX i2 FOR (n:P) ON (n.a)");
      command("DROP CONSTRAINT c1");

      assertPlainIndex("i2", "a");
    }

    @Test
    void anIndexReplacedForAConstraintAlreadyRecordedIsBackToo() {
      createPeople(false);
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      database.command("sql", "DROP INDEX `P[a]`");
      command("CREATE INDEX i2 FOR (n:P) ON (n.a)");
      // enforces c1 again, and records no constraint of its own
      command("CREATE CONSTRAINT FOR (n:P) REQUIRE n.a IS UNIQUE");
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(1);
      command("DROP CONSTRAINT c1");

      assertPlainIndex("i2", "a");
    }

    @Test
    void aTypeRenamedMeanwhileHasTheIndexBack() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      database.command("sql", "ALTER TYPE P NAME Q");
      // another type takes the name, and its unique index the recorded one
      command("CREATE CONSTRAINT c2 FOR (n:P) REQUIRE n.a IS UNIQUE");
      assertThatThrownBy(() -> command("DROP INDEX `Q[a]`")).hasStackTraceContaining("belongs to constraint: `c1`");
      command("DROP CONSTRAINT c1");
      assertThat(onlyIndex().isUnique()).isTrue();

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("i1");
      assertThat(index.getTypeName()).isEqualTo("Q");
      assertThat(index.isUnique()).isFalse();
      assertThat(database.getSchema().getType("Q").getAllIndexes(false)).hasSize(1);
    }

    @Test
    void anIndexOfTheSuperTypeDoesNotTakeItsPlace() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
      command("CREATE INDEX above FOR (n:Above) ON (n.a)");
      database.command("sql", "ALTER TYPE P SUPERTYPE +Above");
      command("DROP CONSTRAINT c1");

      assertPlainIndex("i1", "a");
    }
  }

  @Nested
  class Refused {
    @ParameterizedTest
    @CsvSource({ "IS UNIQUE, false", "IS UNIQUE, true", "IS NODE KEY, false", "IS NODE KEY, true" })
    void theIndexStaysAsItWas(final String requirement, final boolean declared) {
      createPeople(declared);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      command("CREATE (:P {a: 5, b: 0})");

      assertThatThrownBy(() -> command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a " + requirement)).hasStackTraceContaining(
          "Duplicated key");

      assertPlainIndex("i1", "a");
      assertSeek("i1", "n.a = 5", 2);
      assertThat(count("SHOW CONSTRAINTS")).isEqualTo(declared ? 1 : 0);
      assertThat(database.getSchema().getType("P").existsProperty("a")).isEqualTo(declared);
      if (!declared) {
        command("CREATE (:P {a: 5.5, b: 0})");
        assertSeek("i1", "n.a = 5.5", 1);
      }

      reopenDatabase();
      assertPlainIndex("i1", "a");
    }

    @Test
    void aCompositeIndexOverADeclaredAndAnUndeclaredPropertyStays() {
      createPeople(true);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a, n.b)");
      command("CREATE (:P {a: 5, b: 5})");

      assertThatThrownBy(() -> command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE (n.a, n.b) IS UNIQUE")).hasStackTraceContaining(
          "Duplicated key");

      assertPlainIndex("i1", "a", "b");
      assertSeek("i1", "n.a = 5 AND n.b = 5", 2);
    }

    @Test
    void aNodeKeyWithNoIndexInItsWayLeavesNoDeclaration() {
      createPeople(false);
      command("CREATE (:P {a: 5, b: 0})");

      assertThatThrownBy(() -> command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS NODE KEY")).hasStackTraceContaining(
          "Duplicated key");

      assertThat(database.getSchema().getType("P").getProperties()).isEmpty();
      assertThat(database.getSchema().getType("P").getAllIndexes(false)).isEmpty();
    }

    /** An entry larger than the schema takes: the limit is 1 MiB, and the name of the constraint is part of it. */
    @ParameterizedTest
    @ValueSource(strings = { "IS UNIQUE", "IS NODE KEY" })
    void aConstraintThatCannotBeRecordedGivesTheIndexBack(final String requirement) {
      createPeople(false);
      command("CREATE POINT INDEX i1 FOR (n:P) ON (n.a)");

      assertThatThrownBy(() -> command("CREATE CONSTRAINT " + "c".repeat(1024 * 1024) + " FOR (n:P) REQUIRE n.a " + requirement))
          .isInstanceOf(Exception.class);

      assertPlainIndex("i1", "a");
      assertThat(database.getSchema().getType("P").getProperties()).isEmpty();
      assertThat(count("SHOW POINT INDEXES")).isEqualTo(1);
    }

    @Test
    void aNodeKeyWhoseDeclarationIsRefusedGivesTheIndexBack() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      database.command("sql", "CREATE VERTEX TYPE Below EXTENDS P");
      database.command("sql", "CREATE PROPERTY Below.a STRING");

      assertThatThrownBy(() -> command("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS NODE KEY")).hasStackTraceContaining("Below");

      assertPlainIndex("i1", "a");
      assertThat(database.getSchema().getType("P").existsProperty("a")).isFalse();
      assertThat(database.getSchema().getType("P").getCustomKeys()).isEmpty();
    }
  }

  /** The other statements that create an index over an undeclared property again. */
  @Nested
  class CreatedAgain {
    @Test
    void truncateType() {
      createPeople(false);
      createIndexWithLongKeys();
      database.command("sql", "TRUNCATE TYPE P UNSAFE").close();
      assertThat(assertPlainIndex("i1", "a").getKeyTypes()).containsExactly(Type.LONG);
      command("CREATE (:P {a: 5, b: 0})");
      assertSeek("i1", "n.a = 5", 1);
    }

    @Test
    void rebuildIndex() {
      command("CREATE (:P {t: 'one two'})");
      command("CREATE FULLTEXT INDEX i1 FOR (n:P) ON EACH [n.t]");
      database.command("sql", "REBUILD INDEX i1").close();
      assertThat(database.getSchema().existsIndex("i1")).isTrue();
      assertThat(((TypeIndex) database.getSchema().getIndexByName("i1")).countEntries()).isEqualTo(2);
    }

    /** What REBUILD INDEX of one bucket index, and the repair of CHECK DATABASE, do where the index cannot be rebuilt in place. */
    @Test
    void bucketIndexPutBack() {
      createPeople(false);
      command("CREATE INDEX i1 FOR (n:P) ON (n.a)");
      final Schema schema = database.getSchema();
      schema.dropIndex("i1");
      for (final Bucket bucket : schema.getType("P").getBuckets(false))
        schema.buildBucketIndex("P", bucket.getName(), new String[] { "a" }).withType(Schema.INDEX_TYPE.LSM_TREE).withPuttingBack(true)
            .withKeyTypes(new Type[] { Type.STRING }).withIndexName("i1").create();

      assertPlainIndex("i1", "a");
      assertSeek("i1", "n.a = 5", 1);
      // a new index over a property that does not exist is still refused
      assertThatThrownBy(() -> schema.buildBucketIndex("P", schema.getType("P").getBuckets(false).getFirst().getName(),
          new String[] { "nope" }).withType(Schema.INDEX_TYPE.LSM_TREE).create()).hasStackTraceContaining("does not exist");
    }

    @Test
    void copyType() {
      createPeople(false);
      createIndexWithLongKeys();
      database.getSchema().copyType("P", "Q", LocalVertexType.class, 1, 1024 * 64, 1000);
      assertThat(database.getSchema().getType("Q").getAllIndexes(false)).singleElement()
          .satisfies(index -> assertThat(index.getKeyTypes()).containsExactly(Type.LONG));
    }
  }

  private void createIndexWithLongKeys() {
    database.getSchema().buildTypeIndex("P", new String[] { "a" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.LONG }).withIndexName("i1").create();
  }

  private void createPeople(final boolean declared) {
    final DocumentType type = database.getSchema().createVertexType("P");
    if (declared)
      type.createProperty("a", Type.LONG);
    command("UNWIND range(0, " + (RECORDS - 1) + ") AS i CREATE (:P {a: i, b: i})");
  }

  private TypeIndex onlyIndex() {
    assertThat(database.getSchema().getType("P").getAllIndexes(false)).hasSize(1);
    return database.getSchema().getType("P").getAllIndexes(false).iterator().next();
  }

  private TypeIndex assertPlainIndex(final String name, final String... properties) {
    final TypeIndex index = onlyIndex();
    assertThat(index.getName()).isEqualTo(name);
    assertThat(database.getSchema().existsIndex(name)).isTrue();
    assertThat(index.isUnique()).isFalse();
    assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
    assertThat(index.getPropertyNames()).containsExactly(properties);
    return index;
  }

  private void assertSeek(final String indexName, final String condition, final int expected) {
    final String query = "MATCH (n:P) WHERE " + condition + " RETURN n";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      final Result plan = rs.next();
      assertThat(plan.toJSON().toString() + rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("")).contains("NodeIndexSeek")
          .contains("index=" + indexName);
    }
    assertThat(count(query)).isEqualTo(expected);
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.stream().count();
    }
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}

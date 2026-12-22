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
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.ConstraintDropFailedException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.IndexDropFailedException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The name of a Cypher index or constraint: which of Neo4j's three conflicts a CREATE over an existing rule is, a name given as a
 * parameter to CREATE and DROP, and the refusal of a DROP of a name nothing holds.
 *
 * The tests of each issue are grouped, preceded by the description of the issue.
 */
class CypherSchemaRuleNameTest extends TestHelper {
  /*
   * Issue #13664: a Cypher {@code CREATE INDEX} / {@code CREATE CONSTRAINT} over a rule that exists says which of Neo4j's three
   * cases it is - the same rule under the same name, another rule under the same name, the same rule under another name - so a
   * wire protocol can answer it as Neo4j does.
   */
  // Regression: #13664
  @Test
  void aConstraintSaysWhetherTheNameOrTheDefinitionIsTaken() {
    cypher("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");

    final AlreadyExistsException sameName = taken("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS UNIQUE");
    assertThat(sameName.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(sameName.isEquivalent()).isTrue();
    assertThat(sameName).hasMessageStartingWith("An equivalent constraint already exists");

    final AlreadyExistsException otherDefinition = taken("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.b IS UNIQUE");
    assertThat(otherDefinition.isEquivalent()).isFalse();
    // another kind over the same properties is another definition too
    assertThat(taken("CREATE CONSTRAINT c1 FOR (n:P) REQUIRE n.a IS NOT NULL").isEquivalent()).isFalse();
    assertThat(taken("CREATE CONSTRAINT c1 FOR (n:Other) REQUIRE n.a IS UNIQUE").isEquivalent()).isFalse();

    final EquivalentIndexException otherName = equivalent("CREATE CONSTRAINT c2 FOR (n:P) REQUIRE n.a IS UNIQUE");
    assertThat(otherName.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(otherName.isUnderAnotherName()).isTrue();
    assertThat(otherName).hasMessageStartingWith("Constraint already exists: Constraint( name='c1', type='UNIQUENESS', schema=(:P {a}) )");
  }

  // Regression: #13664
  @Test
  void aTypeConstraintIsTheSameOnlyWithTheSameType() {
    cypher("CREATE CONSTRAINT t1 FOR (n:T) REQUIRE n.a IS :: INTEGER");
    assertThat(taken("CREATE CONSTRAINT t1 FOR (n:T) REQUIRE n.a IS :: INTEGER").isEquivalent()).isTrue();
    assertThat(taken("CREATE CONSTRAINT t1 FOR (n:T) REQUIRE n.a IS :: STRING").isEquivalent()).isFalse();
  }

  // Regression: #13664
  @Test
  void anIndexSaysWhetherTheNameOrTheDefinitionIsTaken() {
    cypher("CREATE INDEX i1 FOR (n:P) ON (n.name)");

    final AlreadyExistsException sameName = taken("CREATE INDEX i1 FOR (n:P) ON (n.name)");
    assertThat(sameName.getKind()).isEqualTo(AlreadyExistsException.Kind.INDEX);
    assertThat(sameName.isEquivalent()).isTrue();

    assertThat(taken("CREATE INDEX i1 FOR (n:P) ON (n.other)").isEquivalent()).isFalse();
    assertThat(taken("CREATE FULLTEXT INDEX i1 FOR (n:P) ON EACH [n.name]").isEquivalent()).isFalse();

    final EquivalentIndexException otherName = equivalent("CREATE INDEX i2 FOR (n:P) ON (n.name)");
    assertThat(otherName.getKind()).isEqualTo(AlreadyExistsException.Kind.INDEX);
    assertThat(otherName.isUnderAnotherName()).isTrue();
    assertThat(otherName).hasMessageStartingWith("There already exists an index (:P {name}).");
  }

  // Regression: #13664
  /** A name taken by a constraint is never an equivalent index, and the other way round. */
  @Test
  void anIndexAndAConstraintAreNeverEquivalent() {
    cypher("CREATE CONSTRAINT u1 FOR (n:U) REQUIRE n.a IS UNIQUE");
    final AlreadyExistsException indexOverConstraint = taken("CREATE INDEX u1 FOR (n:U) ON (n.a)");
    assertThat(indexOverConstraint.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(indexOverConstraint.isEquivalent()).isFalse();

    cypher("CREATE INDEX x1 FOR (n:X) ON (n.a)");
    final AlreadyExistsException constraintOverIndex = taken("CREATE CONSTRAINT x1 FOR (n:X) REQUIRE n.a IS UNIQUE");
    assertThat(constraintOverIndex.getKind()).isEqualTo(AlreadyExistsException.Kind.INDEX);
    assertThat(constraintOverIndex.isEquivalent()).isFalse();
  }

  // Regression: #13664
  @Test
  void anUnnamedRuleAskedForTwiceIsTheSameRuleUnderTheSameName() {
    cypher("CREATE INDEX FOR (n:N) ON (n.a)");
    assertThat(equivalent("CREATE INDEX FOR (n:N) ON (n.a)").isUnderAnotherName()).isFalse();

    cypher("CREATE CONSTRAINT FOR (n:M) REQUIRE n.a IS UNIQUE");
    final EquivalentIndexException constraint = equivalent("CREATE CONSTRAINT FOR (n:M) REQUIRE n.a IS UNIQUE");
    assertThat(constraint.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(constraint.isUnderAnotherName()).isFalse();
  }

  // Regression: #13664
  @Test
  void aRelationshipRuleIsWrittenAsARelationshipPattern() {
    cypher("CREATE CONSTRAINT r1 FOR ()-[r:KNOWS]-() REQUIRE r.uid IS UNIQUE");
    assertThat(equivalent("CREATE CONSTRAINT r2 FOR ()-[r:KNOWS]-() REQUIRE r.uid IS UNIQUE"))
        .hasMessageStartingWith("Constraint already exists: Constraint( name='r1', type='RELATIONSHIP_UNIQUENESS', "
            + "schema=()-[:KNOWS {uid}]-() )");
  }

  // Regression: #13664
  /** A node rule and a relationship rule over the same type name, properties and kind are two definitions, not one. */
  @Test
  void aRelationshipRuleIsNeverTheSameAsANodeRule() {
    cypher("CREATE CONSTRAINT k1 FOR (n:K) REQUIRE n.a IS UNIQUE");
    final AlreadyExistsException constraint = taken("CREATE CONSTRAINT k1 FOR ()-[r:K]-() REQUIRE r.a IS UNIQUE");
    assertThat(constraint.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(constraint.isEquivalent()).isFalse();

    cypher("CREATE INDEX j1 FOR (n:J) ON (n.a)");
    final AlreadyExistsException index = taken("CREATE INDEX j1 FOR ()-[r:J]-() ON (r.a)");
    assertThat(index.getKind()).isEqualTo(AlreadyExistsException.Kind.INDEX);
    assertThat(index.isEquivalent()).isFalse();
  }

  // Regression: #13664
  /** The unique index a super type's constraint owns is that constraint's, and the refusal names it. */
  @Test
  void anInheritedUniqueIndexIsNamedByTheConstraintThatOwnsIt() {
    cypher("CREATE CONSTRAINT base_a FOR (n:Base) REQUIRE n.a IS UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE Sub EXTENDS Base").close();

    final EquivalentIndexException inherited = equivalent("CREATE CONSTRAINT sub_a FOR (n:Sub) REQUIRE n.a IS UNIQUE");
    assertThat(inherited.getKind()).isEqualTo(AlreadyExistsException.Kind.CONSTRAINT);
    assertThat(inherited).hasMessageStartingWith("Constraint already exists: Constraint( name='base_a', type='UNIQUENESS'");
  }

  private void cypher(final String statement) {
    database.command("opencypher", statement).close();
  }

  private AlreadyExistsException taken(final String statement) {
    final Throwable error = catchThrowable(() -> cypher(statement));
    final AlreadyExistsException taken = CauseChain.find(error, AlreadyExistsException.class);
    assertThat(taken).as(statement).isNotNull();
    return taken;
  }

  private EquivalentIndexException equivalent(final String statement) {
    final Throwable error = catchThrowable(() -> cypher(statement));
    final EquivalentIndexException equivalent = CauseChain.find(error, EquivalentIndexException.class);
    assertThat(equivalent).as(statement).isNotNull();
    return equivalent;
  }

  /*
   * Issue #13679: {@code CREATE INDEX $name ...}, {@code CREATE CONSTRAINT $name ...}, {@code DROP INDEX $name} and
   * {@code DROP CONSTRAINT $name} named the schema object with the text {@code $name}. neo4j-graphrag and langchain-neo4j send
   * every index statement that way. The expectations below were observed on Neo4j 5.26.33: the name is the value of the
   * parameter, a non-string value is {@code TypeError: Expected String, but got: <type>} ({@code NO_VALUE} for null) and an unbound
   * parameter is {@code ParameterMissing}.
   */
  // Regression: #13679
  @Test
  void aRangeIndexTakesTheNameOfTheParameter() {
    ddl("CREATE INDEX $n FOR (n:A) ON (n.p)", "idx_a");
    assertThat(indexNames()).containsExactly("idx_a");
    // a second statement with another name is another index on another property, not a refused duplicate of "$n"
    ddl("CREATE INDEX $n FOR (n:A) ON (n.q)", "idx_a2");
    assertThat(indexNames()).containsExactlyInAnyOrder("idx_a", "idx_a2");
  }

  // Regression: #13679
  @Test
  void aVectorAndAFullTextIndexTakeTheNameOfTheParameterAndIfNotExistsLooksItUp() {
    final String vector = "CREATE VECTOR INDEX $n IF NOT EXISTS FOR (n:D) ON n.e "
        + "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}";
    ddl(vector, "v_d");
    ddl(vector, "v_d");
    ddl("CREATE FULLTEXT INDEX $n IF NOT EXISTS FOR (n:C) ON EACH [n.t]", "ft_c");
    assertThat(indexNames()).containsExactlyInAnyOrder("v_d", "ft_c");

    final List<Map<String, Object>> shown = rows("SHOW INDEXES YIELD name, type RETURN name, type ORDER BY name", Map.of());
    assertThat(shown).extracting(r -> r.get("name")).containsExactly("ft_c", "v_d");
    assertThat(shown).extracting(r -> r.get("type")).containsExactly("FULLTEXT", "VECTOR");
  }

  // Regression: #13679
  @Test
  void aConstraintTakesTheNameOfTheParameter() {
    ddl("CREATE CONSTRAINT $n FOR (n:B) REQUIRE n.id IS UNIQUE", "c_b");
    final List<Map<String, Object>> shown = rows("SHOW CONSTRAINTS YIELD name RETURN name", Map.of());
    assertThat(shown).extracting(r -> r.get("name")).containsExactly("c_b");
    ddl("DROP CONSTRAINT $n", "c_b");
    assertThat(rows("SHOW CONSTRAINTS YIELD name RETURN name", Map.of())).isEmpty();
  }

  // Regression: #13679
  @Test
  void dropByParameterDropsTheIndexOfThatName() {
    ddl("CREATE INDEX $n FOR (n:A) ON (n.p)", "idx_a");
    ddl("CREATE INDEX $n FOR (n:A) ON (n.q)", "idx_b");
    ddl("DROP INDEX $n", "idx_a");
    assertThat(indexNames()).containsExactly("idx_b");
    // IF EXISTS on a name nothing has is not an error
    ddl("DROP INDEX $n IF EXISTS", "idx_a");
    assertThat(indexNames()).containsExactly("idx_b");
  }

  // Regression: #13679
  @Test
  void aNameThatIsNotAStringIsATypeError() {
    // TypeMismatchException is what Bolt reports as Neo.ClientError.Statement.TypeError (BoltErrorClassificationTest) and HTTP as 400
    assertThatThrownBy(() -> database.command("opencypher", "CREATE INDEX $n FOR (n:A) ON (n.p)", Map.of("n", 5L)).close())
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Expected String, but got: Long");
    // Neo4j has one integer type: an embedded caller's Integer is a Long too
    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT $n FOR (n:B) REQUIRE n.id IS UNIQUE", Map.of("n", 5)).close())
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Expected String, but got: Long");
    final Map<String, Object> noValue = new HashMap<>();
    noValue.put("n", null);
    assertThatThrownBy(() -> database.command("opencypher", "DROP INDEX $n IF EXISTS", noValue).close())
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("Expected String, but got: NO_VALUE");
    assertThat(indexNames()).isEmpty();
    assertThat(rows("SHOW CONSTRAINTS YIELD name RETURN name", Map.of())).isEmpty();
  }

  // Regression: #13679
  @Test
  void anUnboundNameParameterIsAMissingParameter() {
    assertThatThrownBy(() -> database.command("opencypher", "CREATE INDEX $n FOR (n:A) ON (n.p)", Map.of()).close())
        .isInstanceOf(CommandParameterMissingException.class)
        .hasMessageContaining("n");
    assertThatThrownBy(() -> database.command("opencypher", "DROP INDEX $n", Map.of("other", "idx_a")).close())
        .isInstanceOf(CommandParameterMissingException.class);
    assertThat(indexNames()).isEmpty();
  }

  // Regression: #13679
  @Test
  void aLiteralNameStillWorks() {
    database.command("opencypher", "CREATE INDEX lit_a FOR (n:A) ON (n.p)").close();
    assertThat(indexNames()).containsExactly("lit_a");
    database.command("opencypher", "DROP INDEX lit_a").close();
    assertThat(indexNames()).isEmpty();
  }

  private void ddl(final String statement, final String name) {
    database.command("opencypher", statement, Map.of("n", name)).close();
  }

  private List<Map<String, Object>> rows(final String statement, final Map<String, Object> parameters) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", statement, parameters)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        rows.add(r.toMap());
      }
    }
    return rows;
  }

  private List<String> indexNames() {
    final List<String> names = new ArrayList<>();
    for (final Map<String, Object> row : rows("SHOW INDEXES YIELD name RETURN name", Map.of()))
      names.add((String) row.get("name"));
    return names;
  }

  /*
   * Issue #13686: a {@code DROP INDEX} or {@code DROP CONSTRAINT} of a name nothing holds raised a plain {@code SchemaException},
   * which the Bolt protocol can only answer as a semantic error, where Neo4j answers {@code IndexDropFailed} /
   * {@code ConstraintDropFailed}. The refusal says which drop failed, in Neo4j's words, and stays a schema error for every other
   * protocol. The name a {@code $parameter} gives is the one the statement drops, and the one a refusal names.
   */
  // Regression: #13686
  @Test
  void dropOfAMissingIndexIsAFailedIndexDrop() {
    final Throwable refused = catchThrowable(() -> command("DROP INDEX vector", Map.of()));
    final IndexDropFailedException failed = CauseChain.find(refused, IndexDropFailedException.class);
    assertThat(failed).as("the refusal of DROP INDEX vector").isNotNull();
    assertThat(failed.getMessage()).isEqualTo("Unable to drop index called `vector`. There is no such index.");
    assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.SCHEMA);
  }

  // Regression: #13686
  @Test
  void dropOfAMissingConstraintIsAFailedConstraintDrop() {
    final Throwable refused = catchThrowable(() -> command("DROP CONSTRAINT nothing", Map.of()));
    final ConstraintDropFailedException failed = CauseChain.find(refused, ConstraintDropFailedException.class);
    assertThat(failed).as("the refusal of DROP CONSTRAINT nothing").isNotNull();
    assertThat(failed.getMessage()).isEqualTo("Unable to drop constraint `nothing`: No such constraint nothing.");
    assertThat(ErrorCategory.of(refused)).isEqualTo(ErrorCategory.SCHEMA);
  }

  // Regression: #13686
  @Test
  void aPlainIndexNameIsNoConstraintToDrop() {
    command("CREATE INDEX plain13686 FOR (n:A13686) ON (n.p)", Map.of());
    final Throwable refused = catchThrowable(() -> command("DROP CONSTRAINT plain13686", Map.of()));
    assertThat(CauseChain.find(refused, ConstraintDropFailedException.class)).isNotNull();
    assertThat(database.getSchema().existsIndex("plain13686")).isTrue();
  }

  // Regression: #13686
  @Test
  void dropOfAnIndexAConstraintOwnsIsAFailedIndexDrop() {
    command("CREATE CONSTRAINT c13686 FOR (n:U13686) REQUIRE n.x IS UNIQUE", Map.of());
    final String indexName = database.getSchema().getType("U13686").getPolymorphicIndexByProperties("x").getName();
    final Throwable refused = catchThrowable(() -> command("DROP INDEX `" + indexName + "`", Map.of()));
    final IndexDropFailedException failed = CauseChain.find(refused, IndexDropFailedException.class);
    assertThat(failed).isNotNull();
    assertThat(failed.getMessage()).contains("c13686");
    assertThat(database.getSchema().existsIndex(indexName)).isTrue();
  }

  // Regression: #13686
  @Test
  void createDropAndDropAgain() {
    command("CREATE INDEX vector FOR (n:A13686) ON (n.p)", Map.of());
    assertThat(stats("DROP INDEX vector", Map.of()).getIndexesRemoved()).isEqualTo(1);
    assertThat(CauseChain.find(catchThrowable(() -> command("DROP INDEX vector", Map.of())), IndexDropFailedException.class)).isNotNull();
  }

  // Regression: #13686
  @Test
  void ifExistsStillDropsNothingQuietly() {
    assertThat(stats("DROP INDEX vector IF EXISTS", Map.of()).getIndexesRemoved()).isZero();
    assertThat(stats("DROP CONSTRAINT nothing IF EXISTS", Map.of()).getConstraintsRemoved()).isZero();
  }

  // Regression: #13686
  @Test
  void theNameAParameterGivesIsTheOneDropped() {
    command("CREATE INDEX byparam13686 FOR (n:A13686) ON (n.p)", Map.of());
    assertThat(stats("DROP INDEX $n", Map.of("n", "byparam13686")).getIndexesRemoved()).isEqualTo(1);
    assertThat(database.getSchema().existsIndex("byparam13686")).isFalse();

    command("CREATE CONSTRAINT cparam13686 FOR (n:U13686) REQUIRE n.y IS UNIQUE", Map.of());
    assertThat(stats("DROP CONSTRAINT $c", Map.of("c", "cparam13686")).getConstraintsRemoved()).isEqualTo(1);
  }

  // Regression: #13686
  @Test
  void theNameAParameterGivesIsTheOneCreated() {
    command("CREATE INDEX $n FOR (n:A13686) ON (n.q)", Map.of("n", "created13686"));
    assertThat(database.getSchema().existsIndex("created13686")).isTrue();
    assertThat(database.getSchema().existsIndex("$n")).isFalse();

    command("CREATE CONSTRAINT $c FOR (n:U13686) REQUIRE n.z IS UNIQUE", Map.of("c", "cz13686"));
    assertThat(stats("DROP CONSTRAINT cz13686", Map.of()).getConstraintsRemoved()).isEqualTo(1);
  }

  // Regression: #13686
  @Test
  void aNameParameterThatIsNoStringIsRefused() {
    final Throwable refused = catchThrowable(() -> command("DROP INDEX $n", Map.of("n", 5)));
    assertThat(CauseChain.find(refused, TypeMismatchException.class)).isNotNull();
    assertThat(CauseChain.find(refused, TypeMismatchException.class).getMessage()).contains("$n").contains("String");
  }

  // Regression: #13686
  @Test
  void aMissingNameAParameterGivesIsTheOneTheRefusalNames() {
    final IndexDropFailedException index = CauseChain.find(catchThrowable(() -> command("DROP INDEX $n", Map.of("n", "vector"))),
        IndexDropFailedException.class);
    assertThat(index).isNotNull();
    assertThat(index.getMessage()).isEqualTo("Unable to drop index called `vector`. There is no such index.");

    final ConstraintDropFailedException constraint = CauseChain.find(
        catchThrowable(() -> command("DROP CONSTRAINT $c", Map.of("c", "nothing"))), ConstraintDropFailedException.class);
    assertThat(constraint).isNotNull();
    assertThat(constraint.getMessage()).isEqualTo("Unable to drop constraint `nothing`: No such constraint nothing.");
  }

  private void command(final String statement, final Map<String, Object> parameters) {
    database.transaction(() -> {
      try (final ResultSet ignored = database.command("opencypher", statement, parameters)) {
        // DDL returns no rows
      }
    });
  }

  private QueryStatistics stats(final String statement, final Map<String, Object> parameters) {
    final QueryStatistics[] stats = new QueryStatistics[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement, parameters)) {
        stats[0] = rs.getStatistics().orElseThrow();
      }
    });
    return stats[0];
  }
}

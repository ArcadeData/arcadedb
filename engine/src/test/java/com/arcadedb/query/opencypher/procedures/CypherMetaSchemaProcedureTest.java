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
package com.arcadedb.query.opencypher.procedures;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13805: {@code apoc.meta.schema()} answered {@code {nodeLabels: [...], relationshipTypes: [...]}}, where APOC answers
 * one map keyed by label and by relationship type name, each entry holding the {@code type} of the entry, the {@code count}
 * of its records and its {@code properties} keyed by property name (and, for a label, its {@code labels} and the
 * {@code relationships} that leave or reach it). A project reading the APOC map found none of its keys.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherMetaSchemaProcedureTest extends TestHelper {

  // Regression: #13805
  @Test
  void theMapIsKeyedByLabelAndRelationshipTypeName() {
    createThePeopleGraph();

    for (final String procedure : List.of("apoc.meta.schema", "meta.schema"))
      try (final ResultSet rs = database.query("opencypher", "CALL " + procedure + "() YIELD value RETURN keys(value) AS k")) {
        assertThat(rs.next().<List<String>>getProperty("k")).as(procedure)
            .containsExactlyInAnyOrder("Company", "EMPLOYEE", "KNOWS", "Person");
        assertThat(rs.hasNext()).isFalse();
      }
  }

  // Regression: #13805
  @Test
  void aLabelEntryDescribesItsNodesPropertiesAndRelationships() {
    createThePeopleGraph();
    final Map<String, Object> schema = schema("");

    final Map<String, Object> person = entry(schema, "Person");
    assertThat(person).containsOnlyKeys("type", "count", "labels", "properties", "relationships");
    assertThat(person.get("type")).isEqualTo("node");
    assertThat(person.get("count")).isEqualTo(2L);
    assertThat(person.get("labels")).isEqualTo(List.of());

    final Map<String, Object> personProperties = entry(person, "properties");
    assertThat(personProperties).containsOnlyKeys("name", "age");
    assertThat(personProperties.get("name")).isEqualTo(
        Map.of("type", "STRING", "indexed", false, "unique", false, "existence", false));
    assertThat(personProperties.get("age")).isEqualTo(
        Map.of("type", "INTEGER", "indexed", false, "unique", false, "existence", false));

    final Map<String, Object> since = Map.of("type", "INTEGER", "array", false, "existence", false, "indexed", false);
    final Map<String, Object> role = Map.of("type", "STRING", "array", false, "existence", false, "indexed", false);

    final Map<String, Object> personRelationships = entry(person, "relationships");
    assertThat(personRelationships).containsOnlyKeys("KNOWS", "EMPLOYEE");
    assertThat(personRelationships.get("KNOWS")).isEqualTo(
        Map.of("direction", "out", "count", 1L, "labels", List.of("Person"), "properties", Map.of("since", since)));
    assertThat(personRelationships.get("EMPLOYEE")).isEqualTo(
        Map.of("direction", "out", "count", 2L, "labels", List.of("Company"), "properties", Map.of("role", role)));

    // a label its relationships only reach describes them as incoming, from the labels they leave
    final Map<String, Object> company = entry(schema, "Company");
    assertThat(company.get("type")).isEqualTo("node");
    assertThat(company.get("count")).isEqualTo(1L);
    assertThat(entry(company, "properties")).containsOnlyKeys("name");
    assertThat(entry(company, "relationships")).isEqualTo(Map.of("EMPLOYEE",
        Map.of("direction", "in", "count", 2L, "labels", List.of("Person"), "properties", Map.of("role", role))));
  }

  // Regression: #13805
  @Test
  void aRelationshipTypeEntryDescribesItsRelationshipsAndProperties() {
    createThePeopleGraph();
    final Map<String, Object> schema = schema("");

    assertThat(entry(schema, "KNOWS")).isEqualTo(Map.of("type", "relationship", "count", 1L, "properties",
        Map.of("since", Map.of("type", "INTEGER", "array", false, "existence", false, "indexed", false))));
    assertThat(entry(schema, "EMPLOYEE")).isEqualTo(Map.of("type", "relationship", "count", 2L, "properties",
        Map.of("role", Map.of("type", "STRING", "array", false, "existence", false, "indexed", false))));
  }

  // Regression: #13805
  @Test
  void theDeclarationsOfTheSchemaAreReported() {
    database.transaction(() -> {
      final VertexType account = database.getSchema().createVertexType("Account");
      account.createProperty("iban", Type.STRING).setMandatory(true);
      account.createProperty("opened", Type.DATE);
      account.createProperty("nick", Type.STRING);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Account", "iban");
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Account", "nick");
      database.getSchema().createEdgeType("TRANSFER").createProperty("amount", Type.DOUBLE).setMandatory(true);
      // declared, with no record
      database.getSchema().createVertexType("Branch").createProperty("city", Type.STRING);
      database.getSchema().createEdgeType("AUDIT").createProperty("tags", Type.LIST);
      database.command("opencypher", """
          CREATE (:Account {iban: 'IT1', scores: [1, 2, 3]})-[:TRANSFER {amount: 10.5, memo: ['a', 'b']}]->(:Account {iban: 'IT2'})""")
          .close();
    });

    final Map<String, Object> schema = schema("");
    assertThat(schema).containsOnlyKeys("Account", "Branch", "TRANSFER", "AUDIT");

    final Map<String, Object> account = entry(schema, "Account");
    assertThat(account.get("count")).isEqualTo(2L);
    final Map<String, Object> properties = entry(account, "properties");
    assertThat(properties).containsOnlyKeys("iban", "opened", "nick", "scores");
    assertThat(properties.get("iban")).isEqualTo(Map.of("type", "STRING", "indexed", true, "unique", true, "existence", true));
    assertThat(properties.get("nick")).isEqualTo(Map.of("type", "STRING", "indexed", true, "unique", false, "existence", false));
    // declared, carried by no node: the declared type
    assertThat(properties.get("opened")).isEqualTo(Map.of("type", "DATE", "indexed", false, "unique", false, "existence", false));
    // carried, not declared: the type of the value
    assertThat(properties.get("scores")).isEqualTo(Map.of("type", "LIST", "indexed", false, "unique", false, "existence", false));

    final Map<String, Object> transfer = entry(schema, "TRANSFER");
    assertThat(transfer.get("count")).isEqualTo(1L);
    assertThat(entry(transfer, "properties")).isEqualTo(Map.of(
        "amount", Map.of("type", "FLOAT", "array", false, "existence", true, "indexed", false),
        "memo", Map.of("type", "LIST", "array", true, "existence", false, "indexed", false)));

    // a type with no record is still part of the schema ArcadeDB keeps
    assertThat(entry(schema, "Branch")).isEqualTo(Map.of("type", "node", "count", 0L, "labels", List.of(), "properties",
        Map.of("city", Map.of("type", "STRING", "indexed", false, "unique", false, "existence", false)), "relationships", Map.of()));
    assertThat(entry(schema, "AUDIT")).isEqualTo(Map.of("type", "relationship", "count", 0L, "properties",
        Map.of("tags", Map.of("type", "LIST", "array", true, "existence", false, "indexed", false))));
  }

  // Regression: #13805
  @Test
  void aNodeWithSeveralLabelsIsDescribedUnderEachOfThem() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (:Actor:Director {name: 'x', oscars: 1})-[:MADE {year: 2000}]->(:Movie {title: 'm'}),
               (:Actor {name: 'y'})""").close());

    final Map<String, Object> schema = schema("");
    assertThat(schema).containsOnlyKeys("Actor", "Director", "Movie", "MADE");

    final Map<String, Object> actor = entry(schema, "Actor");
    assertThat(actor.get("count")).isEqualTo(2L);
    assertThat(entry(actor, "properties")).containsOnlyKeys("name", "oscars");
    assertThat(entry(entry(actor, "relationships"), "MADE")).containsEntry("direction", "out").containsEntry("count", 1L)
        .containsEntry("labels", List.of("Movie"));

    final Map<String, Object> director = entry(schema, "Director");
    assertThat(director.get("count")).isEqualTo(1L);
    assertThat(entry(director, "properties")).containsOnlyKeys("name", "oscars");
    assertThat(entry(director, "relationships")).containsOnlyKeys("MADE");

    // the relationship is reached from both labels of the node it leaves
    assertThat(entry(entry(entry(schema, "Movie"), "relationships"), "MADE")).containsEntry("direction", "in")
        .containsEntry("count", 1L).containsEntry("labels", List.of("Actor", "Director"));
    assertThat(entry(schema, "MADE").get("count")).isEqualTo(1L);
  }

  // Regression: #13805
  @Test
  void theOtherLabelsOfTheNodesCarryingAUniquePropertyAreReported() {
    database.transaction(() -> {
      database.getSchema().createVertexType("User").createProperty("email", Type.STRING);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "User", "email");
      database.command("opencypher", "CREATE (:User:Admin {email: 'a@x'}), (:User {email: 'b@x'})").close();
    });

    final Map<String, Object> schema = schema("");
    assertThat(entry(schema, "User").get("labels")).isEqualTo(List.of("Admin"));
    assertThat(entry(entry(entry(schema, "User"), "properties"), "email")).containsEntry("unique", true)
        .containsEntry("indexed", true);
    // the unique property is User's declaration, not Admin's: Admin has no other label to report
    assertThat(entry(schema, "Admin").get("labels")).isEqualTo(List.of());
  }

  // Regression: #13805
  @Test
  void theConfigMapSetsTheSampleAndNothingElse() {
    createThePeopleGraph();
    final Map<String, Object> all = schema("");

    // APOC reads only the sample of this procedure's config: the label and relationship filters do not narrow the map
    assertThat(schema("{sample: -1}")).isEqualTo(all);
    assertThat(schema("{sample: 1, includeLabels: ['Company'], excludeRels: ['KNOWS']}")).containsOnlyKeys("Company", "EMPLOYEE",
        "KNOWS", "Person");
    assertThat(schema("null")).isEqualTo(all);

    assertThatThrownBy(() -> schema("'Person'")).hasMessageContaining("config");
  }

  // Regression: #13805
  @Test
  void anEmptyDatabaseAnswersAnEmptyMap() {
    assertThat(schema("")).isEmpty();
  }

  private void createThePeopleGraph() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:Person {name: 'Ann', age: 30})-[:KNOWS {since: 2020}]->(b:Person {name: 'Bob', age: 40}),
               (a)-[:EMPLOYEE {role: 'dev'}]->(c:Company {name: 'Acme'}),
               (b)-[:EMPLOYEE {role: 'ops'}]->(c)""").close());
  }

  private Map<String, Object> schema(final String config) {
    try (final ResultSet rs = database.query("opencypher", "CALL apoc.meta.schema(" + config + ") YIELD value RETURN value")) {
      final Map<String, Object> value = rs.next().getProperty("value");
      assertThat(rs.hasNext()).isFalse();
      return value;
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> entry(final Map<String, Object> map, final String key) {
    assertThat(map).containsKey(key);
    return (Map<String, Object>) map.get(key);
  }
}

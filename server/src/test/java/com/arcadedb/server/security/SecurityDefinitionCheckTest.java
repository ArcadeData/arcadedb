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
package com.arcadedb.server.security;

import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14594: the shape checks of the permission documents the security endpoints store. Every document refused here is one
 * the permission evaluator could not read, and every document accepted is one it reads.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SecurityDefinitionCheckTest {

  @Test
  void accessNamesAreTheOnesTheEngineDefines() {
    assertThat(SecurityDefinitionCheck.RECORD_ACCESS_NAMES).containsExactly("createRecord", "readRecord", "updateRecord",
        "deleteRecord");
    for (final SecurityDatabaseUser.DATABASE_ACCESS access : SecurityDatabaseUser.DATABASE_ACCESS.values())
      assertThat(SecurityDefinitionCheck.DATABASE_ACCESS_NAMES).contains(access.name);
    assertThat(SecurityDefinitionCheck.DATABASE_ACCESS_NAMES).hasSize(SecurityDatabaseUser.DATABASE_ACCESS.values().length);
  }

  @Test
  void readableGroupsAreAccepted() {
    for (final String group : new String[] { "{}", "{\"access\":[],\"types\":{}}",
        "{\"access\":[\"updateSchema\",\"updateSecurity\"],\"types\":{\"*\":{\"access\":[]}}}",
        "{\"types\":{\"*\":{\"access\":[\"createRecord\",\"readRecord\",\"updateRecord\",\"deleteRecord\"]},"
            + "\"NotCreatedYet\":{\"access\":[\"readRecord\"]}}}",
        "{\"resultSetLimit\":10,\"readTimeout\":5,\"types\":{\"D\":{\"access\":[\"readRecord\"],\"comment\":\"kept\"}}}" })
      assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject(group))).as(group).isNull();
  }

  @Test
  void groupTypesTheEvaluatorCannotReadAreRefused() {
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":5}"))).isEqualTo("'types' must be a JSON object");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":null}"))).isEqualTo(
        "'types' must be a JSON object");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":[]}"))).isEqualTo("'types' must be a JSON object");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":5}}"))).isEqualTo(
        "'types.D' must be a JSON object");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":null}}"))).isEqualTo(
        "'types.D' must be a JSON object");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":{}}}"))).isEqualTo(
        "'types.D.access' is required and must be a JSON array");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":{\"access\":null}}}"))).isEqualTo(
        "'types.D.access' must be a JSON array");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":{\"access\":\"readRecord\"}}}"))).isEqualTo(
        "'types.D.access' must be a JSON array");

    for (final String access : new String[] { "[\"deletedRecord\"]", "[1]", "[null]", "[{}]", "[[\"readRecord\"]]",
        "[\"readRecord\",true]", "[\"updateSchema\"]" })
      assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"types\":{\"D\":{\"access\":" + access + "}}}"))).as(access)
          .startsWith("Invalid access value '").contains("in types.D").contains("deleteRecord");
  }

  /** The second entry is checked too: the first readable one does not end the walk. */
  @Test
  void everyTypeEntryIsChecked() {
    assertThat(SecurityDefinitionCheck.groupProblem(
        new JSONObject("{\"types\":{\"A\":{\"access\":[\"readRecord\"]},\"B\":{\"access\":[\"read\"]}}}"))).contains("types.B");
  }

  @Test
  void groupDatabaseAccessTheEvaluatorCannotReadIsRefused() {
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"access\":\"updateSchema\"}"))).isEqualTo(
        "'access' must be a JSON array");
    assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"access\":null}"))).isEqualTo(
        "'access' must be a JSON array");

    for (final String access : new String[] { "[\"read\"]", "[5]", "[null]", "[{\"name\":\"updateSchema\"}]",
        "[\"updateSchema\",true]", "[\"readRecord\"]" })
      assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject("{\"access\":" + access + "}"))).as(access)
          .startsWith("Unknown database access '").contains("updateSchema").contains("'types' key");
  }

  @Test
  void wellFormedPrivilegesAreAcceptedInAGroupAndInATokenAlike() {
    final String privileges = "[{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\","
        + "\"value\":true}},{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}]";

    assertThat(SecurityDefinitionCheck.groupProblem(
        new JSONObject("{\"types\":{\"D\":{\"access\":[\"readRecord\"],\"privileges\":" + privileges + "}}}"))).isNull();
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(
        new JSONObject("{\"types\":{\"D\":{\"access\":[\"readRecord\"],\"privileges\":" + privileges + "}}}"))).isNull();
    // none at all, and null, are the plain access entry
    assertThat(SecurityDefinitionCheck.groupProblem(
        new JSONObject("{\"types\":{\"D\":{\"access\":[\"readRecord\"],\"privileges\":[]}}}"))).isNull();
    assertThat(SecurityDefinitionCheck.groupProblem(
        new JSONObject("{\"types\":{\"D\":{\"access\":[\"readRecord\"],\"privileges\":null}}}"))).isNull();
  }

  /** A privilege the policy compiler cannot read would make its type entry grant nothing once stored, so it is refused where it is stored. */
  @Test
  void malformedPrivilegesAreRefusedInAGroupAndInATokenAlike() {
    for (final String privileges : new String[] { "\"deny\"", "[\"deny\"]", "[{\"effect\":\"deny\",\"action\":\"explode\"}]",
        "[{\"effect\":\"maybe\",\"action\":\"readRecord\"}]", "[{\"effect\":\"grant\",\"action\":\"deleteRecord\"}]",
        "[{\"effect\":\"deny\",\"action\":\"readProperty\"}]",
        "[{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"a\",\"operator\":\"~\",\"value\":1}}]" }) {
      final String entry = "{\"types\":{\"D\":{\"access\":[\"readRecord\"],\"privileges\":" + privileges + "}}}";
      assertThat(SecurityDefinitionCheck.groupProblem(new JSONObject(entry))).as("group %s", privileges).contains("types.D.privileges");
      assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject(entry))).as("token %s", privileges)
          .contains("permissions.types.D.privileges");
    }
  }

  @Test
  void readableTokenPermissionsAreAccepted() {
    for (final String permissions : new String[] { "{}", "{\"types\":{},\"database\":[]}",
        "{\"types\":{\"*\":{\"access\":[\"readRecord\"]}},\"database\":[\"updateSchema\",\"updateSecurity\","
            + "\"updateDatabaseSettings\"]}" })
      assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject(permissions))).as(permissions).isNull();
  }

  /**
   * A token's types become the types of the group the token is evaluated as, so a type without an access list is refused
   * as it is for a group: it was stored, and the first request of the token then failed.
   */
  @Test
  void tokenTypesTheEvaluatorCannotReadAreRefused() {
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"types\":{\"*\":{}}}"))).isEqualTo(
        "'permissions.types.*.access' is required and must be a JSON array");
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"types\":7}"))).isEqualTo(
        "'permissions.types' must be a JSON object");
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"types\":{\"D\":\"readRecord\"}}"))).isEqualTo(
        "'permissions.types.D' must be a JSON object");
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"types\":{\"D\":{\"access\":7}}}"))).isEqualTo(
        "'permissions.types.D.access' must be a JSON array");
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"types\":{\"D\":{\"access\":[7]}}}"))).contains(
        "Invalid access value '7' in permissions.types.D");
  }

  @Test
  void tokenDatabaseAccessTheEvaluatorCannotReadIsRefused() {
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"database\":\"updateSchema\"}"))).isEqualTo(
        "'permissions.database' must be a JSON array");
    assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"database\":null}"))).isEqualTo(
        "'permissions.database' must be a JSON array");

    for (final String database : new String[] { "[\"bogus\"]", "[1]", "[null]", "[{}]", "[\"updateSchema\",\"readRecord\"]" })
      assertThat(SecurityDefinitionCheck.tokenPermissionsProblem(new JSONObject("{\"database\":" + database + "}"))).as(database)
          .startsWith("Invalid access value '").contains("permissions.database").contains("updateSchema");
  }

  @Test
  void readableUserDatabasesAreAccepted() {
    for (final String databases : new String[] { "{}", "{\"*\":[\"admin\"]}", "{\"db\":\"admin\"}", "{\"db\":[]}",
        "{\"db\":[\"a\",\"notDefinedYet\"],\"*\":\"b\"}" })
      assertThat(SecurityDefinitionCheck.userDatabasesProblem(new JSONObject(databases))).as(databases).isNull();
  }

  @Test
  void userDatabasesTheEvaluatorCannotReadAreRefused() {
    assertThat(SecurityDefinitionCheck.userDatabasesProblem(null)).isEqualTo("'databases' must be a JSON object");
    assertThat(SecurityDefinitionCheck.userDatabasesProblem("db")).isEqualTo("'databases' must be a JSON object");
    assertThat(SecurityDefinitionCheck.userDatabasesProblem(new JSONObject("{\"db\":[\"admin\"]}").getJSONArray("db"))).isEqualTo(
        "'databases' must be a JSON object");

    for (final String groups : new String[] { "7", "{}", "null", "true" })
      assertThat(SecurityDefinitionCheck.userDatabasesProblem(new JSONObject("{\"db\":" + groups + "}"))).as(groups).isEqualTo(
          "'databases.db' must be a group name or a JSON array of group names");

    for (final String groups : new String[] { "[\"admin\",5]", "[\"admin\",null]", "[\"admin\",{}]", "[\"admin\",[\"x\"]]" })
      assertThat(SecurityDefinitionCheck.userDatabasesProblem(new JSONObject("{\"db\":" + groups + "}"))).as(groups).isEqualTo(
          "'databases.db' must hold group names, but item 1 is not a string");
  }
}

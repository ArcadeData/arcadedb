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
package com.arcadedb.security;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TypeAccessPolicyTest extends TestHelper {

  @BeforeEach
  void createType() {
    database.getSchema().createDocumentType("T");
  }

  private static TypeAccessPolicy policy(final boolean readByAccess, final String... privileges) {
    final List<JSONObject> list = new ArrayList<>();
    for (final String p : privileges)
      list.add(new JSONObject(p));
    return TypeAccessPolicy.of(readByAccess, list);
  }

  private MutableDocument doc() {
    return database.newDocument("T");
  }

  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";

  @Test
  void conditionalDenyHidesMatchingAndUnknownRecords() {
    final TypeAccessPolicy p = policy(true, DENY_SECRET);
    assertThat(p.hasRecordReadRules()).isTrue();
    assertThat(p.isTrivial()).isFalse();
    assertThat(p.canRead(doc().set("secret", false))).isTrue();
    assertThat(p.canRead(doc().set("secret", true))).isFalse();
    // UNKNOWN (missing, incomparable) satisfies a deny: fail closed
    assertThat(p.canRead(doc())).isFalse();
    assertThat(p.canRead(doc().set("secret", "yes"))).isFalse();
  }

  @Test
  void conditionalGrantExposesOnlyMatchingRecordsAndUnknownDoesNotGrant() {
    final TypeAccessPolicy p = policy(false,
        "{\"effect\":\"grant\",\"action\":\"readRecord\",\"where\":{\"property\":\"level\",\"operator\":\"in\",\"value\":[\"PUBLIC\",\"INTERNAL\"]}}");
    assertThat(p.hasConditionalReadGrant()).isTrue();
    assertThat(policy(true, DENY_SECRET).hasConditionalReadGrant()).isFalse();
    assertThat(p.grantsRead()).isTrue();
    assertThat(p.hasRecordReadRules()).isTrue();
    assertThat(p.canRead(doc().set("level", "PUBLIC"))).isTrue();
    assertThat(p.canRead(doc().set("level", "SECRET"))).isFalse();
    assertThat(p.canRead(doc())).isFalse();
  }

  @Test
  void denyBeatsGrant() {
    final TypeAccessPolicy p = policy(false,
        "{\"effect\":\"grant\",\"action\":\"readRecord\",\"where\":{\"property\":\"level\",\"operator\":\"=\",\"value\":\"A\"}}",
        DENY_SECRET);
    assertThat(p.canRead(doc().set("level", "A").set("secret", false))).isTrue();
    assertThat(p.canRead(doc().set("level", "A").set("secret", true))).isFalse();
  }

  @Test
  void readByAccessAloneIsTrivialWithoutRules() {
    final TypeAccessPolicy p = policy(true);
    assertThat(p.isTrivial()).isTrue();
    assertThat(p.hasRecordReadRules()).isFalse();
    assertThat(p.canRead(doc())).isTrue();
  }

  @Test
  void unconditionalDeniesFollowAccessOrdinalOrder() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"deleteRecord\"}",
        "{\"effect\":\"deny\",\"action\":\"createRecord\"}");
    assertThat(p.unconditionalDenies()).containsExactly(true, false, false, true);
    assertThat(SecurityDatabaseUser.ACCESS.CREATE_RECORD.ordinal()).isZero();
    assertThat(SecurityDatabaseUser.ACCESS.DELETE_RECORD.ordinal()).isEqualTo(3);
    assertThat(p.isTrivial()).isTrue();

    final TypeAccessPolicy readDenied = policy(true, "{\"effect\":\"deny\",\"action\":\"readRecord\"}");
    assertThat(readDenied.unconditionalDenies()).containsExactly(false, true, false, false);
  }

  @Test
  void unconditionalReadGrantCountsAsReadAccess() {
    final TypeAccessPolicy p = policy(false, "{\"effect\":\"grant\",\"action\":\"readRecord\"}");
    assertThat(p.grantsRead()).isTrue();
    assertThat(p.hasRecordReadRules()).isFalse();
    assertThat(p.canRead(doc())).isTrue();
  }

  @Test
  void denyListHidesNamedPropertiesOnly() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\",\"salary\"]}");
    assertThat(p.hasPropertyReadRules()).isTrue();
    assertThat(p.hiddenProperties(doc().set("name", "x").set("ssn", "1").set("salary", 2))).containsExactlyInAnyOrder("ssn", "salary");
    assertThat(p.hiddenProperties(doc().set("name", "x"))).isNull();
    assertThat(p.mayHide("ssn")).isTrue();
    assertThat(p.mayHide("name")).isFalse();
  }

  @Test
  void whitelistHidesEverythingNotGranted() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}");
    assertThat(p.hiddenNames(doc().set("name", "x").set("ssn", "1").set("age", 3))).containsExactlyInAnyOrder("ssn", "age");
    assertThat(p.mayHide("name")).isFalse();
    assertThat(p.mayHide("ssn")).isTrue();
  }

  @Test
  void conditionalPropertyGrantAppliesPerRecord() {
    final TypeAccessPolicy p = policy(true,
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}",
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"address\"],\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":true}}");
    final Set<String> open = p.hiddenProperties(doc().set("name", "x").set("address", "a").set("public", true));
    assertThat(open).containsExactly("public");
    final Set<String> closed = p.hiddenProperties(doc().set("name", "x").set("address", "a").set("public", false));
    assertThat(closed).containsExactlyInAnyOrder("address", "public");
    // a conditional grant does not let the property through for sure, so it may be hidden
    assertThat(p.mayHide("address")).isTrue();
  }

  @Test
  void propertyDenyWithConditionFailsClosed() {
    final TypeAccessPolicy p = policy(true,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"],\"where\":{\"property\":\"vip\",\"operator\":\"=\",\"value\":true}}");
    assertThat(p.hiddenProperties(doc().set("ssn", "1").set("vip", true))).containsExactly("ssn");
    assertThat(p.hiddenProperties(doc().set("ssn", "1").set("vip", false))).isNull();
    assertThat(p.hiddenProperties(doc().set("ssn", "1"))).containsExactly("ssn");
  }

  @Test
  void starCoversEveryProperty() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"*\"]}");
    assertThat(p.hiddenProperties(doc().set("a", 1).set("b", 2))).containsExactlyInAnyOrder("a", "b");
    assertThat(p.mayHide("anything")).isTrue();
  }

  @Test
  void updatePropertyDeny() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"ownerId\"]}");
    assertThat(p.hasPropertyUpdateRules()).isTrue();
    assertThat(p.canUpdateProperty("ownerId")).isFalse();
    assertThat(p.canUpdateProperty("name")).isTrue();
    assertThat(p.isTrivial()).isFalse();
  }

  @Test
  void malformedPrivilegesAreRejected() {
    final String[] bad = {
        "{\"effect\":\"allow\",\"action\":\"readRecord\"}",
        "{\"action\":\"readRecord\"}",
        "{\"effect\":\"deny\",\"action\":\"deletedRecord\"}",
        "{\"effect\":\"deny\",\"action\":\"drop\"}",
        "{\"effect\":\"deny\",\"action\":\"readProperty\"}",
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[]}",
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[1]}",
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"properties\":[\"a\"]}",
        "{\"effect\":\"deny\",\"action\":\"updateRecord\",\"where\":{\"property\":\"a\",\"operator\":\"=\",\"value\":1}}",
        "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"a\"],\"where\":{\"property\":\"a\",\"operator\":\"=\",\"value\":1}}",
        "{\"effect\":\"grant\",\"action\":\"updateRecord\"}",
        "{\"effect\":\"grant\",\"action\":\"deleteRecord\"}",
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"a\",\"operator\":\"like\",\"value\":1}}",
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"extra\":1}" };
    for (final String privilege : bad)
      assertThatThrownBy(() -> policy(true, privilege)).as(privilege).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Invalid privilege");
  }

  @Test
  void theMaskDependsOnTheMatchingRulesNotOnThePropertyNamesOfTheRecord() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}");
    // a schemaless record may carry any names: the masks stay one
    assertThat(p.maskOf(doc().set("name", "x").set("a", 1))).isEqualTo(p.maskOf(doc().set("name", "y").set("zzz", 2).set("q", 3)));
    assertThat(p.maskOf(doc().set("a", 1)).hides("a")).isTrue();
    assertThat(p.maskOf(doc().set("a", 1)).hides("name")).isFalse();
    assertThat(p.maskOf(doc().set("a", 1)).hides("never-seen-before")).isTrue();
  }

  @Test
  void aDenyOfEveryPropertyMasksEverythingAndClearsTheMap() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"*\"]}");
    final PropertyMask mask = p.maskOf(doc().set("a", 1));
    assertThat(mask.denyAll()).isTrue();
    final java.util.Map<String, Object> map = new java.util.HashMap<>(java.util.Map.of("a", 1, "b", 2));
    mask.removeFrom(map);
    assertThat(map).isEmpty();

    final java.util.Map<String, Object> again = new java.util.HashMap<>(java.util.Map.of("a", 1));
    HiddenProperties.removeFrom(HiddenProperties.HIDE_ALL, again);
    assertThat(again).isEmpty();
    assertThat(HiddenProperties.hides(HiddenProperties.HIDE_ALL, "anything")).isTrue();
    // interning the same mask twice is one id; a mask that hides nothing in particular is not the denyAll one
    assertThat(HiddenProperties.intern(mask)).isEqualTo(HiddenProperties.intern(p.maskOf(doc().set("zz", 1)))).isNotEqualTo((char) 0);
  }
}

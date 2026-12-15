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
    assertThat(p.grantsRead()).isTrue();
    // a conditional deny alone, without readRecord in the access array, grants nothing
    assertThat(policy(false, DENY_SECRET).grantsRead()).isFalse();
    assertThat(policy(false, DENY_SECRET).canRead(doc().set("secret", false))).isFalse();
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

    // no read access and no rule: nothing is readable, but there is no rule to evaluate per record either
    final TypeAccessPolicy none = policy(false);
    assertThat(none.hasRecordReadRules()).isFalse();
    assertThat(none.grantsRead()).isFalse();
    assertThat(none.canRead(doc())).isFalse();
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
    assertThat(p.hiddenNames(doc().set("name", "x").set("ssn", "1").set("salary", 2))).containsExactlyInAnyOrder("ssn", "salary");
    assertThat(p.hiddenNames(doc().set("name", "x"))).isNull();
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
    final Set<String> open = p.hiddenNames(doc().set("name", "x").set("address", "a").set("public", true));
    assertThat(open).containsExactly("public");
    final Set<String> closed = p.hiddenNames(doc().set("name", "x").set("address", "a").set("public", false));
    assertThat(closed).containsExactlyInAnyOrder("address", "public");
    // a conditional grant does not let the property through for sure, so it may be hidden
    assertThat(p.mayHide("address")).isTrue();
  }

  @Test
  void propertyDenyWithConditionFailsClosed() {
    final TypeAccessPolicy p = policy(true,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"],\"where\":{\"property\":\"vip\",\"operator\":\"=\",\"value\":true}}");
    assertThat(p.hiddenNames(doc().set("ssn", "1").set("vip", true))).containsExactly("ssn");
    assertThat(p.hiddenNames(doc().set("ssn", "1").set("vip", false))).isNull();
    assertThat(p.hiddenNames(doc().set("ssn", "1"))).containsExactly("ssn");
  }

  @Test
  void starCoversEveryProperty() {
    final TypeAccessPolicy p = policy(true, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"*\"]}");
    assertThat(p.hiddenNames(doc().set("a", 1).set("b", 2))).containsExactlyInAnyOrder("a", "b");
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
  void aMalformedPrivilegeIsRefusedWithTheReasonTheAdministratorCanAct() {
    final String[][] cases = {
        { "{\"effect\":\"deny\",\"action\":\"drop\"}", "unknown 'action' 'drop'" },
        { "{\"effect\":\"deny\",\"action\":\"readProperty\"}", "'readProperty' needs a 'properties' array" },
        { "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":null}", "'readProperty' needs a 'properties' array" },
        { "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[1]}", "'properties' must hold non-empty names" },
        { "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"\"]}", "'properties' must hold non-empty names" },
        { "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":null}", "'where' must be an object" } };
    for (final String[] c : cases)
      assertThatThrownBy(() -> policy(true, c[0])).as(c[0]).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(c[1]);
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
    assertThat(p.maskIdOf(doc().set("a", 1))).isEqualTo(HiddenProperties.intern(mask));
  }

  @Test
  void aNewMaskGetsItsOwnIdOnceAndTheIdsFailClosedWhenUsedUp() {
    // a name no other test uses, so this is the first time the mask is interned in this JVM
    final String name = "never-interned-" + System.nanoTime();
    final PropertyMask mask = new PropertyMask(false, false, Set.of(), false, Set.of(name));
    final char id = HiddenProperties.intern(mask);
    assertThat(id).isNotEqualTo((char) 0).isNotEqualTo(HiddenProperties.HIDE_ALL);
    assertThat(HiddenProperties.hides(id, name)).isTrue();
    assertThat(HiddenProperties.hides(id, "other")).isFalse();
    assertThat(HiddenProperties.intern(new PropertyMask(false, false, Set.of(), false, Set.of(name)))).isEqualTo(id);

    // the last usable slot keeps its id; past it every mask hides everything, and a slot never wraps onto an id in use
    assertThat(HiddenProperties.idFor(1)).isEqualTo((char) 1);
    assertThat(HiddenProperties.idFor(Character.MAX_VALUE - 1)).isEqualTo((char) (Character.MAX_VALUE - 1));
    assertThat(HiddenProperties.idFor(Character.MAX_VALUE)).isEqualTo(HiddenProperties.HIDE_ALL);
    assertThat(HiddenProperties.idFor(Character.MAX_VALUE + 2)).isEqualTo(HiddenProperties.HIDE_ALL);
  }

  private static final String DENY_SSN_OF_VIP =
      "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"],\"where\":{\"property\":\"vip\",\"operator\":\"=\",\"value\":true}}";

  @Test
  void alternatingMatchesNeverReuseTheMaskOfAnotherCombination() {
    final TypeAccessPolicy p = policy(true, DENY_SSN_OF_VIP,
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"*\"]}",
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"salary\"],\"where\":{\"property\":\"low\",\"operator\":\"=\",\"value\":false}}");
    for (int round = 0; round < 3; round++) {
      assertThat(p.hiddenNames(doc().set("ssn", "1").set("salary", 1).set("vip", true).set("low", true))).containsExactly("ssn");
      assertThat(p.hiddenNames(doc().set("ssn", "1").set("salary", 1).set("vip", false).set("low", true))).isNull();
      assertThat(p.hiddenNames(doc().set("ssn", "1").set("salary", 1).set("vip", false).set("low", false))).containsExactly("salary");
      assertThat(p.hiddenNames(doc().set("ssn", "1").set("salary", 1).set("vip", true).set("low", false)))
          .containsExactlyInAnyOrder("ssn", "salary");

      final char vip = p.maskIdOf(doc().set("vip", true).set("low", true));
      final char none = p.maskIdOf(doc().set("vip", false).set("low", true));
      assertThat(HiddenProperties.hides(vip, "ssn")).isTrue();
      assertThat(HiddenProperties.hides(vip, "salary")).isFalse();
      // the whitelist grants everything and no deny matches: the mask hides nothing
      assertThat(p.maskOf(doc().set("vip", false).set("low", true)).hides("ssn")).isFalse();
      assertThat(HiddenProperties.hides(none, "ssn")).isFalse();
    }
  }

  @Test
  void aMissingOrNullConditionOperandDeniesButDoesNotGrant() {
    final TypeAccessPolicy deny = policy(true, DENY_SSN_OF_VIP);
    assertThat(deny.maskIdOf(doc().set("vip", false))).isEqualTo((char) 0);
    assertThat(deny.maskIdOf(doc())).isNotEqualTo((char) 0);
    assertThat(deny.maskIdOf(doc().set("vip", null))).isNotEqualTo((char) 0);
    assertThat(deny.maskIdOf(doc().set("vip", false))).isEqualTo((char) 0);
    assertThat(HiddenProperties.hides(deny.maskIdOf(doc()), "ssn")).isTrue();

    final TypeAccessPolicy grant = policy(true, "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}",
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"address\"],\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":true}}");
    assertThat(HiddenProperties.hides(grant.maskIdOf(doc().set("public", true)), "address")).isFalse();
    assertThat(HiddenProperties.hides(grant.maskIdOf(doc()), "address")).isTrue();
    assertThat(HiddenProperties.hides(grant.maskIdOf(doc().set("public", null)), "address")).isTrue();
    assertThat(HiddenProperties.hides(grant.maskIdOf(doc().set("public", true)), "address")).isFalse();
    assertThat(HiddenProperties.hides(grant.maskIdOf(doc()), "name")).isFalse();
  }

  @Test
  void denyAllAndWhitelistMasksCarryTheirIds() {
    final TypeAccessPolicy denyAll = policy(true, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"*\"]}");
    final char all = denyAll.maskIdOf(doc());
    assertThat(all).isNotEqualTo((char) 0);
    assertThat(HiddenProperties.hides(all, "anything")).isTrue();

    final TypeAccessPolicy whitelist = policy(true, "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}");
    final char only = whitelist.maskIdOf(doc());
    assertThat(HiddenProperties.hides(only, "name")).isFalse();
    assertThat(HiddenProperties.hides(only, "other")).isTrue();
    assertThat(only).isNotEqualTo(all);

    // no property rule: nothing to mask
    assertThat(policy(true, DENY_SECRET).maskIdOf(doc())).isEqualTo((char) 0);
    assertThat(policy(true, DENY_SECRET).maskOf(doc())).isNull();
  }

  /** {@code count} property denies, the {@code i}-th hiding {@code p<i>} when {@code f<i>} is true. */
  private static TypeAccessPolicy flaggedDenies(final int count) {
    final String[] privileges = new String[count];
    for (int i = 0; i < count; i++)
      privileges[i] = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"p" + i + "\"],\"where\":{\"property\":\"f" + i
          + "\",\"operator\":\"=\",\"value\":true}}";
    return policy(true, privileges);
  }

  private MutableDocument flagged(final int count, final int set) {
    final MutableDocument d = doc();
    for (int i = 0; i < count; i++)
      d.set("f" + i, i == set);
    return d;
  }

  @Test
  void recordsMatchingTheSameRulesShareOneMaskUpToSixtyFourRules() {
    // a scan builds the mask once per combination, not once per record
    final TypeAccessPolicy p = policy(true, DENY_SSN_OF_VIP);
    final PropertyMask vip = p.maskOf(doc().set("vip", true).set("a", 1));
    assertThat(p.maskOf(doc().set("vip", true).set("b", 2))).isSameAs(vip);

    final TypeAccessPolicy sixtyFour = flaggedDenies(64);
    final PropertyMask first = sixtyFour.maskOf(flagged(64, 63));
    assertThat(sixtyFour.maskOf(flagged(64, 63))).isSameAs(first);

    // no property rule: nothing is hidden
    assertThat(policy(true, DENY_SECRET).maskOf(doc().set("secret", true))).isNull();
    assertThat(policy(true).maskIdOf(doc())).isEqualTo((char) 0);
  }

  @Test
  void theLastRulesOfLargePoliciesKeepTheirOwnResult() {
    // 64 rules: the last one is the sign bit of the cached key
    final TypeAccessPolicy sixtyFour = flaggedDenies(64);
    for (final int set : new int[] { 63, 62, 63, 0, 63, -1 }) {
      final char id = sixtyFour.maskIdOf(flagged(64, set));
      final PropertyMask mask = sixtyFour.maskOf(flagged(64, set));
      if (set < 0) {
        assertThat(id).isEqualTo((char) 0);
        assertThat(mask).isNull();
        continue;
      }
      for (final int probe : new int[] { 0, 62, 63 }) {
        assertThat(HiddenProperties.hides(id, "p" + probe)).as("set %s probe %s", set, probe).isEqualTo(probe == set);
        assertThat(mask.hides("p" + probe)).isEqualTo(probe == set);
      }
    }

    // past the key with grants: the whitelist and a conditional grant still apply
    final String[] whitelist = new String[66];
    whitelist[0] = "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}";
    whitelist[1] = "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"phone\"],\"where\":{\"property\":\"consent\",\"operator\":\"=\",\"value\":true}}";
    for (int i = 2; i < whitelist.length; i++)
      whitelist[i] = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"p" + i + "\"]}";
    final TypeAccessPolicy large = policy(true, whitelist);
    final char consented = large.maskIdOf(doc().set("consent", true));
    assertThat(HiddenProperties.hides(consented, "name")).isFalse();
    assertThat(HiddenProperties.hides(consented, "phone")).isFalse();
    assertThat(HiddenProperties.hides(consented, "other")).isTrue();
    assertThat(HiddenProperties.hides(consented, "p2")).isTrue();
    assertThat(large.maskOf(doc().set("consent", false)).hides("phone")).isTrue();
    assertThat(large.maskOf(doc()).hides("phone")).isTrue();
    assertThat(large.maskOf(doc().set("consent", true)).hides("name")).isFalse();

    // 65 rules: past the key, evaluated in full every time
    final TypeAccessPolicy sixtyFive = flaggedDenies(65);
    for (final int set : new int[] { 64, 63, 64, -1, 64 }) {
      final char id = sixtyFive.maskIdOf(flagged(65, set));
      final PropertyMask mask = sixtyFive.maskOf(flagged(65, set));
      if (set < 0) {
        assertThat(id).isEqualTo((char) 0);
        assertThat(mask).isNull();
        continue;
      }
      for (final int probe : new int[] { 0, 63, 64 }) {
        assertThat(HiddenProperties.hides(id, "p" + probe)).as("set %s probe %s", set, probe).isEqualTo(probe == set);
        assertThat(mask.hides("p" + probe)).isEqualTo(probe == set);
      }
    }
  }
}

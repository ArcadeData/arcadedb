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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14031: the text of a record that holds itself (or another record) in a property names the nested record by its identity; printing it whole recursed without end and
 * ended in a StackOverflowError.
 */
class MutableDocumentSelfReferenceToStringTest extends TestHelper {
  @Test
  void aRecordHoldingItselfPrintsItsIdentityNotItself() {
    database.getSchema().createVertexType("SelfRef");
    final String[] text = new String[1];
    final String[] rid = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef").set("a", 1);
      v.save();
      v.set("z", v);
      rid[0] = v.getIdentity().toString();
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo(rid[0] + "@SelfRef[a=1,z=" + rid[0] + "]");
  }

  @Test
  void anUnsavedRecordInAPropertyIsNamedByItsType() {
    database.getSchema().createVertexType("SelfRef");
    final String[] text = new String[1];
    database.transaction(() -> {
      final var holder = database.newVertex("SelfRef");
      final var nested = database.newVertex("SelfRef");
      holder.set("n", nested);
      text[0] = holder.toString();
    });
    assertThat(text[0]).contains("n=<unsaved SelfRef>");
  }
}

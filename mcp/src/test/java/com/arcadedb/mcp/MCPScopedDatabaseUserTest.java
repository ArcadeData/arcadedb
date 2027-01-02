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
package com.arcadedb.mcp;

import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The principal an MCP tool runs as must carry every decision of the caller's own principal, the fine-grained rules included.
 */
class MCPScopedDatabaseUserTest {
  private static final TypeAccessPolicy POLICY = TypeAccessPolicy.of(true, List.of(new JSONObject(
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}")));

  private static SecurityDatabaseUser userWithRules() {
    return new SecurityDatabaseUser() {
      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public TypeAccessPolicy getAccessPolicy(final int fileId) {
        return fileId == 7 ? POLICY : null;
      }

      @Override
      public boolean hasRecordReadPolicies() {
        return true;
      }

      @Override
      public String getName() {
        return "u";
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    };
  }

  @Test
  void scopedPrincipalKeepsTheRecordRules() {
    final SecurityDatabaseUser scoped = MCPScopedDatabaseUser.of(userWithRules(), new MCPConfiguration("./target/test"));
    assertThat(scoped).isInstanceOf(MCPScopedDatabaseUser.class);
    assertThat(scoped.hasRecordReadPolicies()).isTrue();
    assertThat(scoped.getAccessPolicy(7)).isSameAs(POLICY);
    assertThat(scoped.getAccessPolicy(8)).isNull();
  }

  @Test
  void scopedPrincipalOverridesEveryDefaultMethodOfTheInterface() {
    final List<String> missing = new ArrayList<>();
    for (final Method method : SecurityDatabaseUser.class.getMethods()) {
      if (!method.isDefault())
        continue;
      try {
        MCPScopedDatabaseUser.class.getDeclaredMethod(method.getName(), method.getParameterTypes());
      } catch (final NoSuchMethodException e) {
        missing.add(method.getName());
      }
    }
    assertThat(missing).as("default methods the MCP principal silently answers with the interface default").isEmpty();
  }
}

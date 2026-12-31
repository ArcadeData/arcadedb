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

import com.arcadedb.query.OperationType;
import com.arcadedb.mcp.tools.ExecuteCommandTool;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests MCP permission checking using semantic operation types.
 */
class MCPPermissionsTest {

  /** The databases a scoped principal may access are the ones it may follow a link into, open or not. */
  @Test
  void aScopedPrincipalKnowsTheDatabasesItsLinksCanReach() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowAdmin(false);

    config.setAllowSchemaChange(true);
    assertThat(MCPScopedDatabaseUser.of(new UserOfOneDatabase(), config).canAccessDatabase("mine")).isTrue();
    assertThat(MCPScopedDatabaseUser.of(new UserOfOneDatabase(), config).canAccessDatabase("other")).isFalse();

    config.setAllowSchemaChange(false);
    assertThat(MCPScopedDatabaseUser.of(new UserOfOneDatabase(), config).canAccessDatabase("mine")).isFalse();
  }

  private static final class UserOfOneDatabase implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return true;
    }

    @Override
    public boolean canAccessDatabase(final String databaseName) {
      return "mine".equals(databaseName);
    }

    @Override
    public String getName() {
      return "user";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }

  @Test
  void permissionCheckDeniesInsert() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowInsert(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.CREATE), config))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");
  }

  @Test
  void permissionCheckAllowsInsert() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowInsert(true);

    // Should not throw
    ExecuteCommandTool.checkPermission(Set.of(OperationType.CREATE), config);
  }

  @Test
  void permissionCheckDeniesUpdate() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowUpdate(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.UPDATE), config))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");
  }

  @Test
  void permissionCheckDeniesDelete() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowDelete(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.DELETE), config))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void permissionCheckDeniesSchemaChange() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowSchemaChange(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.SCHEMA), config))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void permissionCheckDeniesRead() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowReads(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.READ), config))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void upsertRequiresBothCreateAndUpdate() {
    // UPSERT produces both CREATE and UPDATE operations
    final Set<OperationType> upsertOps = Set.of(OperationType.CREATE, OperationType.UPDATE);

    // Should fail if insert is denied
    final MCPConfiguration configNoInsert = new MCPConfiguration("./target/test");
    configNoInsert.setAllowInsert(false);
    configNoInsert.setAllowUpdate(true);
    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(upsertOps, configNoInsert))
        .isInstanceOf(SecurityException.class);

    // Should fail if update is denied
    final MCPConfiguration configNoUpdate = new MCPConfiguration("./target/test");
    configNoUpdate.setAllowInsert(true);
    configNoUpdate.setAllowUpdate(false);
    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(upsertOps, configNoUpdate))
        .isInstanceOf(SecurityException.class);

    // Should pass if both are allowed
    final MCPConfiguration configBothAllowed = new MCPConfiguration("./target/test");
    configBothAllowed.setAllowInsert(true);
    configBothAllowed.setAllowUpdate(true);
    ExecuteCommandTool.checkPermission(upsertOps, configBothAllowed);
  }

  @Test
  void permissionCheckDeniesAdmin() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowAdmin(false);

    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(Set.of(OperationType.ADMIN), config))
        .isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed");
  }

  @Test
  void permissionCheckAllowsAdmin() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowAdmin(true);

    // Should not throw
    ExecuteCommandTool.checkPermission(Set.of(OperationType.ADMIN), config);
  }

  @Test
  void multipleOperationTypesAllChecked() {
    // A command that does both DELETE and UPDATE (like MOVE VERTEX)
    final Set<OperationType> moveOps = Set.of(OperationType.UPDATE, OperationType.DELETE);

    final MCPConfiguration configNoDelete = new MCPConfiguration("./target/test");
    configNoDelete.setAllowUpdate(true);
    configNoDelete.setAllowDelete(false);
    assertThatThrownBy(() -> ExecuteCommandTool.checkPermission(moveOps, configNoDelete))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void mcpDisabledReturnsError() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setEnabled(false);

    assertThat(config.isEnabled()).isFalse();
  }

  @Test
  void mcpUserAllowedCheck() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowedUsers(List.of("root", "admin"));

    assertThat(config.isUserAllowed("root")).isTrue();
    assertThat(config.isUserAllowed("admin")).isTrue();
    assertThat(config.isUserAllowed("unknown")).isFalse();
  }

  @Test
  void mcpWildcardUserAllowed() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowedUsers(List.of("*"));

    assertThat(config.isUserAllowed("anyuser")).isTrue();
    assertThat(config.isUserAllowed("root")).isTrue();
  }

  @Test
  void mcpNullUserNotAllowed() {
    final MCPConfiguration config = new MCPConfiguration("./target/test");
    config.setAllowedUsers(List.of("root"));

    assertThat(config.isUserAllowed(null)).isFalse();
  }

  @Test
  void toolProfilesAreAllowlists() {
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ALL, "full_text_search")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ALL, "execute_command")).isTrue();

    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "full_text_search")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "list_databases")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "get_schema")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "query")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "upsert_entity")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "upsert_relationship")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "execute_command")).isFalse();

    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ADMIN, "execute_command")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ADMIN, "server_status")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ADMIN, "full_text_search")).isFalse();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ALL, "hybrid_search")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.RAG, "hybrid_search")).isTrue();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ADMIN, "hybrid_search")).isFalse();
    assertThat(MCPDispatcher.isToolAllowed(MCPConfiguration.ToolProfile.ALL, "unknown")).isFalse();
  }
}

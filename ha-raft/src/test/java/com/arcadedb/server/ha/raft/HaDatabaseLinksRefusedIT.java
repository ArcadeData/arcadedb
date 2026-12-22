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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.Database;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Links to other databases are not replicated safely yet, so a database of a cluster refuses to create one, and to follow one it got
 * elsewhere, for example with a restore (issue #15819).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class HaDatabaseLinksRefusedIT extends BaseRaftHATest {
  @Override
  protected int getServerCount() {
    return 2;
  }

  @Test
  void aDatabaseOfAClusterNeitherCreatesNorFollowsALink() {
    final Database database = getServerDatabase(findLeaderIndex(), getDatabaseName());

    assertThatThrownBy(() -> database.command("sql", "CREATE DATABASE LINK catalog TO products")).isInstanceOf(DatabaseLinkException.class)
        .hasMessageContaining("cluster");
    assertThat(database.getSchema().getExtension("databaseLinks")).isNull();

    database.getSchema().setExtension("databaseLinks", new JSONObject().put("lastId", 1)
        .put("links", new JSONObject().put("catalog", new JSONObject().put("id", 1).put("database", "products"))));
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM #1:1:0").next()).isInstanceOf(DatabaseLinkException.class)
        .hasMessageContaining("cluster");
  }
}

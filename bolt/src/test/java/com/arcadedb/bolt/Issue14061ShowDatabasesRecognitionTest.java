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
package com.arcadedb.bolt;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14061, the part of the Bolt interception that needs no server: which statements are a {@code SHOW DATABASE[S]} command.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14061ShowDatabasesRecognitionTest {

  @Test
  void theKeywordsAreRecognizedWhateverFollows() {
    for (final String query : new String[] { "SHOW DATABASES", "show database", "SHOW  DATABASES\n YIELD name", "SHOW DATABASES neo4j",
        "SHOW DATABASES garbage garbage", "SHOW DATABASES;", "SHOW DATABASES $db", "SHOW DATABASE`x`", "// probe\nSHOW DATABASES",
        "/* probe */ SHOW DATABASES WHERE name = 'x'" })
      assertThat(BoltSystemProcedures.isShowDatabasesQuery(BoltSystemProcedures.normalize(query))).as(query).isTrue();
  }

  /** A longer word that starts with the keywords, and the other SHOW commands, are not the listing. */
  @Test
  void aLongerWordOrAnotherCommandIsNotTheListing() {
    for (final String query : new String[] { "SHOW DATABASESX", "SHOW DATABASE_LIST", "SHOW DATABASE1", "SHOW DEFAULT DATABASE",
        "SHOW HOME DATABASE", "SHOW INDEXES WHERE name CONTAINS 'show databases'", "SHOW PROCEDURES", "MATCH (n) RETURN 'show databases' AS s",
        "// SHOW DATABASES\rSHOW INDEXES", "CALL dbms.listDatabases()" })
      assertThat(BoltSystemProcedures.isShowDatabasesQuery(BoltSystemProcedures.normalize(query))).as(query).isFalse();
  }
}

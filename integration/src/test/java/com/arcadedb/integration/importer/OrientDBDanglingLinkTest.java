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
package com.arcadedb.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A LINK of an OrientDB export to a record that is not in the export (deleted without cleaning the link, or of an excluded class
 * such as OUser) kept the RID of the SOURCE database, which in the new one names a bucket that does not exist or an unrelated
 * record. The same reference inside a LINKLIST or LINKMAP already became null.
 */
class OrientDBDanglingLinkTest {
  private static final String DATABASE_PATH = "target/databases/orientdb-dangling-link";

  @TempDir
  Path tempDir;

  @BeforeEach
  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void aLinkToARecordThatIsNotInTheExportBecomesNullLikeTheElementsOfALinkList() throws Exception {
    final File export = tempDir.resolve("dangling-export.gz").toFile();

    OrientDBExportFixture.write(export, "dangling",
        """
        {"name":"V","default-cluster-id":5,"cluster-ids":[5],"properties":[]},\
        {"name":"Person","default-cluster-id":10,"cluster-ids":[10],"super-classes":["V"],"properties":[\
        {"name":"name","type":"STRING"},{"name":"friend","type":"LINK"},{"name":"friends","type":"LINKLIST"},\
        {"name":"best","type":"LINK"}]}""",
        "",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A","friend":"#10:77","best":"#10:1",\
        "friends":["#10:1","#10:77"],"@fieldTypes":"friend=x,best=x,friends=z"},\
        {"@type":"d","@rid":"#10:1","@class":"Person","@version":1,"name":"B"}""");

    final OrientDBImporter importer = new OrientDBImporter(
        ("-i " + export.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" "));
    importer.run().close();

    assertThat(importer.isError()).isFalse();

    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH)) {
      final Database database = factory.open();
      try {
        final Document a = personNamed(database, "A");
        final RID b = personNamed(database, "B").getIdentity();

        assertThat(a.get("best")).isEqualTo(b);
        assertThat(a.get("friends")).isEqualTo(java.util.Arrays.asList(b, null));
        assertThat(a.get("friend")).isNull();
      } finally {
        database.drop();
      }
    }
  }

  private static Document personNamed(final Database database, final String name) {
    try (final ResultSet result = database.query("sql", "select from Person where name = ?", name)) {
      assertThat(result.hasNext()).isTrue();
      return result.next().getElement().orElseThrow();
    }
  }
}

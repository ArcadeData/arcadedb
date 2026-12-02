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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A LINK of an OrientDB export to a record that is not in the export (deleted without cleaning the link, or of an excluded class
 * such as OUser) kept the RID of the SOURCE database, which in the new one names a bucket that does not exist or an unrelated
 * record. The same reference inside a LINKLIST or LINKMAP already became null (issue #14236).
 */
class OrientDBDanglingLinkTest {
  private static final String DATABASE_PATH = "target/databases/orientdb-dangling-link";

  private static final String PERSON_CLASSES = """
      {"name":"V","default-cluster-id":5,"cluster-ids":[5],"properties":[]},\
      {"name":"Person","default-cluster-id":10,"cluster-ids":[10],"super-classes":["V"],"properties":[\
      {"name":"name","type":"STRING"},{"name":"friend","type":"LINK"},{"name":"friends","type":"LINKLIST"},\
      {"name":"byRole","type":"LINKMAP"},{"name":"best","type":"LINK"},{"name":"ref","type":"STRING"}]}""";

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

    OrientDBExportFixture.write(export, "dangling", PERSON_CLASSES, "",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A","friend":"#4:0","best":"#10:1",\
        "friends":["#10:1","#10:77"],"byRole":{"boss":"#10:1","lost":"#10:77"},"ref":"#10:78",\
        "@fieldTypes":"friend=x,best=x,friends=z,byRole=m"},\
        {"@type":"d","@rid":"#10:1","@class":"Person","@version":1,"name":"B"}""");

    final OrientDBImporter importer = new OrientDBImporter(
        ("-i " + export.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" "));
    importer.run().close();

    assertThat(importer.isError()).isFalse();
    // the single LINK, the LINKLIST element and the LINKMAP value: each is a reference the import could not keep
    assertThat(importer.getContext().danglingLinks.get()).isEqualTo(3L);

    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH)) {
      final Database database = factory.open();
      try {
        final Document a = personNamed(database, "A");
        final RID b = personNamed(database, "B").getIdentity();

        assertThat(a.get("best")).isEqualTo(b);
        assertThat(a.get("friends")).isEqualTo(Arrays.asList(b, null));
        final Map<String, Object> expectedByRole = new HashMap<>();
        expectedByRole.put("boss", b);
        expectedByRole.put("lost", null);
        assertThat(a.get("byRole")).isEqualTo(expectedByRole);
        assertThat(a.has("friend")).isTrue();
        assertThat(a.get("friend")).isNull();
        // a STRING that only looks like a RID is text, not a link: it is left as written when no record of the export has that RID
        assertThat(a.get("ref")).isEqualTo("#10:78");
      } finally {
        database.drop();
      }
    }
  }

  /**
   * The variant of the issue that loses data silently: the source RID of the missing record is the RID an unrelated record of the
   * export takes in the new database, so the link used to resolve to that record.
   */
  @Test
  void aLinkWhoseSourceRidIsALiveRecordOfTheNewDatabaseDoesNotLandOnIt() throws Exception {
    // A first import tells where B lands in the new database: the import is deterministic, so the second one, with the same schema
    // and the same records in the same order, puts it there too. A change to how the importer picks buckets or orders the records
    // would break that, and the assertion on B's RID below then fails, rather than letting the test pass without the collision
    final RID whereBLands;
    final File probe = tempDir.resolve("probe-export.gz").toFile();
    OrientDBExportFixture.write(probe, "dangling", PERSON_CLASSES, "",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A"},\
        {"@type":"d","@rid":"#10:1","@class":"Person","@version":1,"name":"B"}""");
    new OrientDBImporter(("-i " + probe.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" ")).run().close();
    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH)) {
      final Database database = factory.open();
      try {
        whereBLands = personNamed(database, "B").getIdentity();
      } finally {
        database.drop();
      }
    }
    // the reference must be to a record that is NOT in the export, or the case is not the one of the issue
    assertThat(whereBLands.toString()).isNotIn("#10:0", "#10:1");

    final File export = tempDir.resolve("colliding-export.gz").toFile();
    OrientDBExportFixture.write(export, "dangling", PERSON_CLASSES, "",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A","friend":"%s","@fieldTypes":"friend=x"},\
        {"@type":"d","@rid":"#10:1","@class":"Person","@version":1,"name":"B"}""".formatted(whereBLands));

    final OrientDBImporter importer = new OrientDBImporter(
        ("-i " + export.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" "));
    importer.run().close();
    assertThat(importer.isError()).isFalse();

    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH)) {
      final Database database = factory.open();
      try {
        assertThat(personNamed(database, "B").getIdentity()).isEqualTo(whereBLands);
        assertThat(personNamed(database, "A").get("friend")).isNull();
      } finally {
        database.drop();
      }
    }
  }

  /**
   * The constraints the importer carries over from the OrientDB schema hold for the LINK update pass too: a dangling LINK on a NOT
   * NULL property must not fail the validation of the record and abort the whole pass, and rewriting a READONLY LINK to the RID the
   * import gave its target is part of creating the record, not an alteration of it.
   */
  @Test
  void theLinkUpdatePassHonoursNotNullAndReadonlyLinks() throws Exception {
    final File export = tempDir.resolve("constrained-export.gz").toFile();

    OrientDBExportFixture.write(export, "dangling",
        PERSON_CLASSES + """
            ,{"name":"Note","default-cluster-id":11,"cluster-ids":[11],"properties":[\
            {"name":"title","type":"STRING"},\
            {"name":"author","type":"LINK","readonly":true},\
            {"name":"lostAuthor","type":"LINK","readonly":true},\
            {"name":"owner","type":"LINK","not-null":true},\
            {"name":"lostOwner","type":"LINK","not-null":true},\
            {"name":"requiredOwner","type":"LINK","mandatory":true,"not-null":true},\
            {"name":"readers","type":"LINKLIST","readonly":true}]}""",
        "",
        """
        {"@type":"d","@rid":"#10:0","@class":"Person","@version":1,"name":"A"},\
        {"@type":"d","@rid":"#11:0","@class":"Note","@version":1,"title":"n","author":"#10:0","lostAuthor":"#10:77",\
        "owner":"#10:0","lostOwner":"#10:78","requiredOwner":"#10:80","readers":["#10:0","#10:79"],\
        "@fieldTypes":"author=x,lostAuthor=x,owner=x,lostOwner=x,requiredOwner=x,readers=z"}""");

    final OrientDBImporter importer = new OrientDBImporter(
        ("-i " + export.getAbsolutePath() + " -d " + DATABASE_PATH + " -o").split(" "));
    importer.run().close();

    assertThat(importer.isError()).isFalse();
    assertThat(importer.getContext().danglingLinks.get()).isEqualTo(3L);

    try (final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH)) {
      final Database database = factory.open();
      try {
        final RID a = personNamed(database, "A").getIdentity();
        final Document note;
        try (final ResultSet result = database.query("sql", "select from Note")) {
          note = result.next().getElement().orElseThrow();
        }

        assertThat(note.get("author")).isEqualTo(a);
        assertThat(note.get("owner")).isEqualTo(a);
        assertThat(note.get("readers")).isEqualTo(Arrays.asList(a, null));
        assertThat(note.has("lostAuthor")).isTrue();
        assertThat(note.get("lostAuthor")).isNull();
        // NOT NULL refuses the null, so the link is left out, which the property allows (it is not MANDATORY)
        assertThat(note.has("lostOwner")).isFalse();
        // MANDATORY and NOT NULL leave no value the record can be saved with: the source RID stays, reported as an error of the import
        // that names the record, rather than failing the validation and rolling back the whole LINK update pass
        assertThat(note.get("requiredOwner")).isEqualTo(new RID("#10:80"));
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

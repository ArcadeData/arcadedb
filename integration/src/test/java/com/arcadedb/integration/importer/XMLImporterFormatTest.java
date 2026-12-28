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

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test for XMLImporterFormat to ensure properties don't carry over between records.
 * Regression test for issue #2759.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class XMLImporterFormatTest extends TestHelper {

  /**
   * Test case for issue #2759: Ensure properties from previous records don't carry over
   * to subsequent records when attributes are missing.
   * <p>
   * Given XML with records having different sets of attributes:
   * - Record 1: id="1", name="Alice", age="30"
   * - Record 2: id="2", name="Bob" (no age attribute)
   * <p>
   * Expected: Record 2 should NOT have an age property
   * Bug behavior: Record 2 incorrectly inherits age="30" from Record 1
   */
  @Test
  void noPropertyCarryoverBetweenRecords() throws Exception {
    final File xmlFile = createTempXMLFile("test-carryover.xml",
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <users>
          <user id="1" name="Alice" age="30"/>
          <user id="2" name="Bob"/>
          <user id="3" name="Charlie" age="25"/>
          <user id="4" name="Diana"/>
        </users>""");

    try {
      // Import XML as vertices
      database.command("sql",
          "IMPORT DATABASE file://" + xmlFile.getAbsolutePath() + " WITH objectNestLevel=1");

      // Verify all users were imported
      assertThat(database.countType("v_user", true)).isEqualTo(4);

      // Verify Record 1 has all properties
      final ResultSet rs1 = database.query("sql", "SELECT FROM v_user WHERE id = '1'");
      assertThat(rs1.hasNext()).isTrue();
      final Result user1 = rs1.next();
      assertThat(user1.<String>getProperty("id")).isEqualTo("1");
      assertThat(user1.<String>getProperty("name")).isEqualTo("Alice");
      assertThat(user1.<String>getProperty("age")).isEqualTo("30");
      assertThat(rs1.hasNext()).isFalse();
      rs1.close();

      // Verify Record 2 does NOT have age property (the bug fix)
      final ResultSet rs2 = database.query("sql", "SELECT FROM v_user WHERE id = '2'");
      assertThat(rs2.hasNext()).isTrue();
      final Result user2 = rs2.next();
      assertThat(user2.<String>getProperty("id")).isEqualTo("2");
      assertThat(user2.<String>getProperty("name")).isEqualTo("Bob");
      assertThat((boolean) user2.hasProperty("age")).isFalse(); // This is the critical assertion
      assertThat(rs2.hasNext()).isFalse();
      rs2.close();

      // Verify Record 3 has age
      final ResultSet rs3 = database.query("sql", "SELECT FROM v_user WHERE id = '3'");
      assertThat(rs3.hasNext()).isTrue();
      final Result user3 = rs3.next();
      assertThat(user3.<String>getProperty("id")).isEqualTo("3");
      assertThat(user3.<String>getProperty("name")).isEqualTo("Charlie");
      assertThat(user3.<String>getProperty("age")).isEqualTo("25");
      assertThat(rs3.hasNext()).isFalse();
      rs3.close();

      // Verify Record 4 does NOT have age property
      final ResultSet rs4 = database.query("sql", "SELECT FROM v_user WHERE id = '4'");
      assertThat(rs4.hasNext()).isTrue();
      final Result user4 = rs4.next();
      assertThat(user4.<String>getProperty("id")).isEqualTo("4");
      assertThat(user4.<String>getProperty("name")).isEqualTo("Diana");
      assertThat((boolean) user4.hasProperty("age")).isFalse(); // This is the critical assertion
      assertThat(rs4.hasNext()).isFalse();
      rs4.close();

    } finally {
      xmlFile.delete();
    }
  }

  /**
   * Security regression test: DTD processing must be disabled so an internal entity (Billion Laughs / XXE vector,
   * CWE-776/CWE-611) is never expanded into imported data.
   */
  @Test
  void dtdEntityExpansionIsDisabled() throws Exception {
    final File xmlFile = createTempXMLFile("test-xxe.xml",
        """
        <?xml version="1.0"?>
        <!DOCTYPE records [
          <!ENTITY lol "LOL-EXPANDED-SECRET">
        ]>
        <records>
          <record id="1" payload="&lol;"/>
        </records>""");

    try {
      try {
        database.command("sql",
            "IMPORT DATABASE file://" + xmlFile.getAbsolutePath() + " WITH objectNestLevel=1");
      } catch (final Exception e) {
        // ACCEPTABLE: THE PARSER REJECTS THE DTD. THE GUARANTEE WE ASSERT IS THAT NO ENTITY EXPANSION HAPPENED.
      }

      if (database.getSchema().existsType("v_record")) {
        final ResultSet rs = database.query("sql", "SELECT FROM v_record");
        while (rs.hasNext()) {
          final Result r = rs.next();
          assertThat(r.<String>getProperty("payload")).doesNotContain("LOL-EXPANDED-SECRET");
        }
        rs.close();
      }
    } finally {
      xmlFile.delete();
    }
  }

  /**
   * An element is loaded into the vertex type "v_" + its name. A type of that name the database already holds and that is not a
   * vertex type refuses the import, and keeps its kind, records, properties and indexes.
   */
  @Test
  void existingDocumentTypeIsKeptAndTheImportRefused() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE v_account");
    database.command("sql", "CREATE PROPERTY v_account.email STRING");
    database.command("sql", "CREATE INDEX ON v_account (email) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO v_account SET email = 'first@example.com'"));

    assertImportRefused("<account><email>second@example.com</email><city>Rome</city></account>", "v_account");

    final DocumentType type = database.getSchema().getType("v_account");
    assertThat(type).isNotInstanceOf(VertexType.class);
    assertThat(type.getPropertyNames()).containsExactly("email");
    assertThat(type.getAllIndexes(false)).hasSize(1);
    assertThat(database.countType("v_account", true)).isEqualTo(1);
  }

  /**
   * The analysis does not record an element with neither attributes nor children, so the load is what refuses it.
   */
  @Test
  void elementWithoutContentKeepsTheExistingType() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE v_account");
    database.transaction(() -> database.command("sql", "INSERT INTO v_account SET email = 'first@example.com'"));

    assertImportRefused("<account/>", "v_account");

    assertThat(database.getSchema().getType("v_account")).isNotInstanceOf(VertexType.class);
    assertThat(database.countType("v_account", true)).isEqualTo(1);
  }

  /** The records read before the refused element are written when the error reaches the caller. */
  @Test
  void recordsReadBeforeTheRefusedElementAreSettled() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE v_account");

    // AN ELEMENT WITHOUT CONTENT IS NOT ANALYZED, SO THE REFUSAL COMES FROM THE LOAD, AFTER THE FIRST ELEMENT
    assertImportRefused("<order id=\"1\"/><account/>", "v_account");

    assertThat(database.countType("v_order", true)).isEqualTo(1);
    assertThat(database.getSchema().getType("v_account")).isNotInstanceOf(VertexType.class);
  }

  @Test
  void existingEmptyDocumentTypeIsKept() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE v_account");

    assertImportRefused("<account id=\"1\"/>", "v_account");

    assertThat(database.getSchema().getType("v_account")).isNotInstanceOf(VertexType.class);
  }

  @Test
  void existingEdgeTypeIsKept() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE Person");
    database.command("sql", "CREATE EDGE TYPE v_owns");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX Person SET name = 'a'");
      database.command("sql", "CREATE VERTEX Person SET name = 'b'");
      database.command("sql",
          "CREATE EDGE v_owns FROM (SELECT FROM Person WHERE name = 'a') TO (SELECT FROM Person WHERE name = 'b')");
    });

    assertImportRefused("<owns id=\"1\"/>", "v_owns");

    assertThat(database.getSchema().getType("v_owns")).isInstanceOf(EdgeType.class);
    assertThat(database.countType("v_owns", true)).isEqualTo(1);
  }

  @Test
  void typeReachedThroughAnAliasIsKept() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Invoice");
    database.command("sql", "ALTER TYPE Invoice ALIASES v_inv");
    database.transaction(() -> database.command("sql", "INSERT INTO Invoice SET number = 1"));

    assertImportRefused("<inv number=\"2\"/>", "v_inv");

    assertThat(database.getSchema().getType("v_inv").getName()).isEqualTo("Invoice");
    assertThat(database.getSchema().getType("Invoice")).isNotInstanceOf(VertexType.class);
    assertThat(database.countType("Invoice", true)).isEqualTo(1);
  }

  @Test
  void verticesImportKeepsAnExistingDocumentType() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE v_account");
    database.transaction(() -> database.command("sql", "INSERT INTO v_account SET email = 'first@example.com'"));

    for (final String element : new String[] { "<account/>", "<account id=\"2\"/>" }) {
      final File xmlFile = createTempXMLFile("test-vertices-existing-type.xml", "<?xml version=\"1.0\"?><feed>" + element + "</feed>");
      try {
        final Importer importer = new Importer(database, null);
        importer.setSettings(Map.of("vertices", "file://" + xmlFile.getAbsolutePath()));

        assertThatThrownBy(importer::load).isInstanceOf(ImportException.class)
            .hasStackTraceContaining("Type 'v_account' already exists and is not a vertex type");
      } finally {
        xmlFile.delete();
      }
    }

    assertThat(database.getSchema().getType("v_account")).isNotInstanceOf(VertexType.class);
    assertThat(database.countType("v_account", true)).isEqualTo(1);
  }

  /**
   * The types the import creates from its analysis end as vertex types, also those of the elements beyond
   * parsingLimitEntries, so a later import of the whole source loads into them.
   */
  @Test
  void typesCreatedByATruncatedImportAcceptTheFullOne() throws Exception {
    final File xmlFile = createTempXMLFile("test-truncated.xml",
        """
        <?xml version="1.0"?>
        <feed>
          <account id="1"/>
          <account id="2"/>
          <order id="1"/>
        </feed>""");

    try {
      database.command("sql", "IMPORT DATABASE file://" + xmlFile.getAbsolutePath() + " WITH parsingLimitEntries = 1");

      assertThat(database.getSchema().getType("v_account")).isInstanceOf(VertexType.class);
      assertThat(database.getSchema().getType("v_order")).isInstanceOf(VertexType.class);
      assertThat(database.countType("v_account", true)).isEqualTo(1);

      database.command("sql", "IMPORT DATABASE file://" + xmlFile.getAbsolutePath());

      assertThat(database.countType("v_account", true)).isEqualTo(3);
      assertThat(database.countType("v_order", true)).isEqualTo(1);
    } finally {
      xmlFile.delete();
    }
  }

  private void assertImportRefused(final String element, final String typeName) throws IOException {
    final File xmlFile = createTempXMLFile("test-existing-type.xml", "<?xml version=\"1.0\"?><feed>" + element + "</feed>");
    try {
      assertThatThrownBy(() -> database.command("sql", "IMPORT DATABASE file://" + xmlFile.getAbsolutePath()))
          .hasStackTraceContaining("Type '" + typeName + "' already exists and is not a vertex type");
    } finally {
      xmlFile.delete();
    }
  }

  /**
   * Helper method to create a temporary XML file for testing.
   */
  private File createTempXMLFile(final String fileName, final String content) throws IOException {
    final File file = new File("target/" + fileName);
    file.getParentFile().mkdirs();
    try (final FileWriter writer = new FileWriter(file)) {
      writer.write(content);
    }
    return file;
  }

  @Override
  protected String getDatabasePath() {
    return "target/databases/test-xml-importer";
  }
}

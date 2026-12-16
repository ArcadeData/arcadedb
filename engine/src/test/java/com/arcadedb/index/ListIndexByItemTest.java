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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test for LIST indexing BY ITEM feature (Issue #1593).
 * Tests element-wise indexing of list properties.
 */
public class ListIndexByItemTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> {
      // Create test data for primitive list indexing
      final DocumentType simpleListType = database.getSchema().createDocumentType("SimpleListDoc");
      simpleListType.createProperty("tags", Type.LIST);
      simpleListType.createProperty("id", Type.INTEGER);
    });

  }

  @Test
  void simpleListIndexByItem() {
    // Test indexing primitive values in a list
    database.transaction(() -> {
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON SimpleListDoc (id) UNIQUE");
    });

    database.transaction(() -> {
      // Insert documents with list properties
      MutableDocument doc1 = database.newDocument("SimpleListDoc");
      doc1.set("id", 1);
      doc1.set("tags", Arrays.asList("java", "database", "nosql"));
      doc1.save();

      MutableDocument doc2 = database.newDocument("SimpleListDoc");
      doc2.set("id", 2);
      doc2.set("tags", Arrays.asList("python", "database", "ml"));
      doc2.save();

      MutableDocument doc3 = database.newDocument("SimpleListDoc");
      doc3.set("id", 3);
      doc3.set("tags", Arrays.asList("java", "spring", "web"));
      doc3.save();
    });

    database.transaction(() -> {
      // Query documents containing "java" in tags list
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'java'");
      List<Integer> ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 3);

      // Query documents containing "database" in tags list
      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'database'");
      ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 2);

      // An equality compares the whole list, as the scan does: no list here is the one-item list ['java'] (issue #15219)
      assertThat(database.query("sql", "SELECT FROM SimpleListDoc WHERE tags = 'java'").hasNext()).isFalse();

      // Verify index is being used
      String explain = database.query("sql",
              "EXPLAIN SELECT FROM SimpleListDoc WHERE tags CONTAINS 'java'")
          .next()
          .getProperty("executionPlan")
          .toString();
      assertThat(explain).contains("SimpleListDoc[tags");  // Index name contains "tags" (may be "tags by item" or "tagsbyitem")
    });
  }

  @Test
  void listIndexByItemUpdate() {
    // Test that index is updated when list items are added/removed
    database.transaction(() ->
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    database.transaction(() -> {
      MutableDocument doc = database.newDocument("SimpleListDoc");
      doc.set("id", 100);
      doc.set("tags", Arrays.asList("initial", "tags"));
      doc.save();
    });

    // Verify initial state
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'initial'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(100);
    });

    // Update the list - remove "initial", add "updated"
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE id = 100");
      MutableDocument doc = result.next().toElement().asDocument().modify();
      doc.set("tags", Arrays.asList("updated", "tags"));
      doc.save();
    });

    // Verify old value is removed from index
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'initial'");
      assertThat(result.hasNext()).isFalse();

      // Verify new value is in index
      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'updated'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(100);
    });
  }

  @Test
  void nestedListIndexByItem() {
    // Test indexing nested property in a list using dot notation
    // Simplified version using maps instead of embedded documents for ease of testing
    database.transaction(() ->
      // Create index using nested property access via SQL
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    database.transaction(() -> {
      // Insert documents with nested list data using SQL INSERT
      database.command("sql",
          "INSERT INTO SimpleListDoc SET id = 200, tags = ['alpha', 'beta', 'gamma']");
      database.command("sql",
          "INSERT INTO SimpleListDoc SET id = 201, tags = ['beta', 'delta', 'epsilon']");
      database.command("sql",
          "INSERT INTO SimpleListDoc SET id = 202, tags = ['alpha', 'epsilon', 'zeta']");
    });

    database.transaction(() -> {
      // Query by list items
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'alpha'");
      List<Integer> ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(200, 202);

      // Query for another item
      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'beta'");
      ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(200, 201);

      // Verify index is being used
//      String explain = database.query("sql",
//          "EXPLAIN SELECT FROM SimpleListDoc WHERE tags CONTAINS 'alpha'")
//          .next()
//          .getProperty("executionPlan")
//          .toString();
//      assertThat(explain).contains("SimpleListDoc[tags]");
    });
  }

  @Test
  void listIndexByItemDelete() {
    // Test that index entries are removed when documents are deleted
    database.transaction(() ->
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    database.transaction(() -> {
      MutableDocument doc = database.newDocument("SimpleListDoc");
      doc.set("id", 999);
      doc.set("tags", Arrays.asList("todelete", "temporary"));
      doc.save();
    });

    // Verify document exists
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'todelete'");
      assertThat(result.hasNext()).isTrue();
    });

    // Delete the document
    database.transaction(() ->
      database.command("sql", "DELETE FROM SimpleListDoc WHERE id = 999"));

    // Verify index entries are removed
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'todelete'");
      assertThat(result.hasNext()).isFalse();

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'temporary'");
      assertThat(result.hasNext()).isFalse();
    });
  }

  @Test
  void emptyListIndexByItem() {
    // Test behavior with empty lists
    database.transaction(() ->
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    database.transaction(() -> {
      MutableDocument doc = database.newDocument("SimpleListDoc");
      doc.set("id", 500);
      doc.set("tags", new ArrayList<>());
      doc.save();
    });

    database.transaction(() -> {
      // Empty list should not match any CONTAINS query
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'anything'");
      List<Integer> ids = new ArrayList<>();
      while (result.hasNext()) {
        ids.add(result.next().<Integer>getProperty("id"));
      }
      assertThat(ids).doesNotContain(500);
    });
  }

  @Test
  void nullListIndexByItem() {
    // Test behavior with null lists
    database.transaction(() ->
      database.command("sql", "CREATE INDEX  ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    database.transaction(() -> {
      MutableDocument doc = database.newDocument("SimpleListDoc");
      doc.set("id", 600);
      // tags property not set (null)
      doc.save();
    });

    database.transaction(() -> {
      // Null list should not match any CONTAINS query
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'anything'");
      List<Integer> ids = new ArrayList<>();
      while (result.hasNext()) {
        ids.add(result.next().<Integer>getProperty("id"));
      }
      assertThat(ids).doesNotContain(600);
    });
  }

  @Test
  void listIndexByItemUpdateWithEqualitySearch() {
    // Test that searching for old values returns no results after update
    // Looks the items up through the BY ITEM index with CONTAINS: an equality compares the whole list (issue #15219)
    database.transaction(() ->
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE"));

    // Insert document with initial tags
    database.transaction(() -> {
      MutableDocument doc = database.newDocument("SimpleListDoc");
      doc.set("id", 700);
      doc.set("tags", Arrays.asList("python", "django", "flask"));
      doc.save();
    });

    // Verify we can find the document with old values
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'python'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(700);

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'django'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(700);
    });

    // Update the list - completely replace with new values
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE id = 700");
      MutableDocument doc = result.next().toElement().asDocument().modify();
      doc.set("tags", Arrays.asList("golang", "gin", "echo"));
      doc.save();
    });

    // Verify old values return NO results
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'python'");
      assertThat(result.hasNext()).isFalse();

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'django'");
      assertThat(result.hasNext()).isFalse();

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'flask'");
      assertThat(result.hasNext()).isFalse();
    });

    // Verify new values DO return results
    database.transaction(() -> {
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'golang'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(700);

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'gin'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(700);

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'echo'");
      assertThat(result.hasNext()).isTrue();
      assertThat(result.next().<Integer>getProperty("id")).isEqualTo(700);
    });
  }

  @Test
  void simpleListIndexByItemFullTextSearch() {
    // Test indexing primitive values in a list
    database.transaction(() -> {
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) FULL_TEXT");
      database.command("sql", "CREATE INDEX ON SimpleListDoc (id) UNIQUE");
    });

    database.transaction(() ->
      database.command("sqlscript",
          """
                INSERT INTO SimpleListDoc SET id = 1, tags = ['java', 'database', 'nosql'];
                INSERT INTO SimpleListDoc SET id = 2, tags = ['python', 'database', 'ml'];
                INSERT INTO SimpleListDoc SET id = 3, tags = ['java', 'spring', 'web'];
              """));

    database.transaction(() -> {
      // Query documents containing "java" in tags list
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINSTEXT 'java'");
      List<Integer> ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 3);

      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags MATCHES 'java'");
      ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 3);

      // Query documents containing "database" in tags list: CONTAINS, an exact item match, which a FULL_TEXT index does
      // not answer (issue #8438) - it only answers CONTAINSTEXT
      result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags CONTAINS 'database'");
      ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 2);

      // Verify index is being used
      String explain = database.query("sql",
              "EXPLAIN SELECT FROM SimpleListDoc WHERE tags CONTAINSTEXT 'java'")
          .next()
          .getProperty("executionPlan")
          .toString();
      assertThat(explain).contains("SimpleListDoc[tags");  // Index name contains "tags" (may be "tags by item" or "tagsbyitem")
    });
  }

  @Test
  void listIndexByItemLikeSearch() {
    // Test indexing primitive values in a list
    database.transaction(() -> {
      database.command("sql", "CREATE INDEX ON SimpleListDoc (tags BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON SimpleListDoc (id) UNIQUE");
    });

    database.transaction(() ->
      database.command("sqlscript",
          """
                INSERT INTO SimpleListDoc SET id = 1, tags = ['java', 'database', 'nosql'];
                INSERT INTO SimpleListDoc SET id = 2, tags = ['python', 'database', 'ml'];
                INSERT INTO SimpleListDoc SET id = 3, tags = ['java', 'spring', 'web'];
              """));

    database.transaction(() -> {
      // Query documents containing "java" in tags list
      ResultSet result = database.query("sql", "SELECT FROM SimpleListDoc WHERE tags LIKE '%data%'");
      List<Integer> ids = result.stream().map(r -> r.<Integer>getProperty("id")).toList();
      assertThat(ids).containsExactlyInAnyOrder(1, 2);

      // Verify index is being used
      String explain = database.query("sql",
              "EXPLAIN SELECT FROM SimpleListDoc WHERE tags = 'java'")
          .next()
          .getProperty("executionPlan")
          .toString();
      assertThat(explain).contains("SimpleListDoc[tags");  // Index name contains "tags" (may be "tags by item" or "tagsbyitem")
    });
  }

  /**
   * Regression tests for #2774: CONTAINS, IN (inverted), and CONTAINSALL operators must use a BY-ITEM index
   * when one is available, not just CONTAINSANY.
   */
  @Nested
  class Issue2774IndexByItem {
    private static final String DB_PATH = "target/databases/Issue2774IndexByItem";

    private Database database;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
      database = new DatabaseFactory(DB_PATH).create();
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE doc");
        database.command("sql", "CREATE PROPERTY doc.nums LIST OF INTEGER");
        database.command("sql", "CREATE INDEX ON doc (nums BY ITEM) NOTUNIQUE");
        database.command("sql", "INSERT INTO doc SET nums = [1,2,3]");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    // Issue #2774: baseline check that CONTAINSANY already routes through the BY-ITEM index
    @Test
    void containsAnyUsesIndex() {
      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE nums CONTAINSANY [1]")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");
        assertThat(explain).doesNotContain("FETCH FROM TYPE doc");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums CONTAINS 1");
        assertThat(result.hasNext()).isTrue();
      });
    }

    // Issue #2774: CONTAINS on a list property must hit the BY-ITEM index, not full scan
    @Test
    void containsUsesIndex() {
      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE nums CONTAINS 1")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");
        assertThat(explain).doesNotContain("FETCH FROM TYPE doc");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums CONTAINS 1");
        assertThat(result.hasNext()).isTrue();
      });
    }

    // Issue #2774: inverted IN (value IN listField) must hit the BY-ITEM index
    @Test
    void inOperatorUsesIndex() {
      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE 1 IN nums")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");
        assertThat(explain).doesNotContain("FETCH FROM TYPE doc");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE 1 IN nums");
        assertThat(result.hasNext()).isTrue();
      });
    }

    // Issue #2774: single-value CONTAINSALL must route through the BY-ITEM index
    @Test
    void containsAllUsesIndex() {
      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE nums CONTAINSALL [1]")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");
        assertThat(explain).doesNotContain("FETCH FROM TYPE doc");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums CONTAINSALL [1]");
        assertThat(result.hasNext()).isTrue();
      });
    }

    // Issue #2774: multi-value CONTAINSALL returns the correct INTERSECTION. Since #10757 it looks up one item in the index and
    // re-checks the condition on the rows it returns
    @Test
    void containsAllMultipleValuesReturnsCorrectResults() {
      database.transaction(() -> {
        database.command("sql", "INSERT INTO doc SET nums = [1, 4, 5]");
        database.command("sql", "INSERT INTO doc SET nums = [2, 4, 5]");
      });

      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums CONTAINSALL [1, 2]");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(1);

        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE nums CONTAINSALL [1, 2]")
            .next()
            .getProperty("executionPlan")
            .toString();
        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");
        assertThat(explain).contains("FILTER ITEMS WHERE");
      });
    }

    // Issue #2774: BY-ITEM index continues to be selected when the type holds multiple documents
    @Test
    void indexUsageWithMultipleDocuments() {
      database.transaction(() -> {
        database.command("sql", "INSERT INTO doc SET nums = [4,5,6]");
        database.command("sql", "INSERT INTO doc SET nums = [7,8,9]");
        database.command("sql", "INSERT INTO doc SET nums = [1,10,11]");
      });

      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE nums CONTAINS 1")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums CONTAINS 1");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(2);
      });

      database.transaction(() -> {
        final String explain = database.query("sql",
                "EXPLAIN SELECT FROM doc WHERE 5 IN nums")
            .next()
            .getProperty("executionPlan")
            .toString();

        assertThat(explain).contains("FETCH FROM INDEX doc[numsbyitem]");

        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE 5 IN nums");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(1);
      });
    }
  }

  /**
   * Regression tests for #4448: REBUILD INDEX fails for indexes created with BY ITEM.
   */
  @Nested
  class Issue4448RebuildIndexByItem {
    private static final String DB_PATH = "target/databases/Issue4448RebuildIndexByItem";

    private Database database;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
      database = new DatabaseFactory(DB_PATH).create();
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    @Test
    void rebuildIndexWildcardDoesNotFailForByItemIndex() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Doc");
        database.command("sql", "CREATE PROPERTY Doc.lst LIST OF LONG");
        database.command("sql", "CREATE INDEX ON Doc(lst BY ITEM) NOTUNIQUE");
      });

      assertThatNoException().isThrownBy(() -> database.command("sql", "REBUILD INDEX *"));
    }

    @Test
    void rebuildIndexWildcardPreservesQueryabilityAfterRebuild() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Doc");
        database.command("sql", "CREATE PROPERTY Doc.lst LIST OF STRING");
        database.command("sql", "CREATE INDEX ON Doc(lst BY ITEM) NOTUNIQUE");
        database.command("sql", "INSERT INTO Doc SET lst = ['a', 'b', 'c']");
        database.command("sql", "INSERT INTO Doc SET lst = ['b', 'd', 'e']");
      });

      database.command("sql", "REBUILD INDEX *");

      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM Doc WHERE lst CONTAINS 'b'");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(2);
      });
    }

    @Test
    void rebuildSpecificByItemIndexByBucketName() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Doc");
        database.command("sql", "CREATE PROPERTY Doc.lst LIST OF STRING");
        database.command("sql", "CREATE INDEX ON Doc(lst BY ITEM) NOTUNIQUE");
        database.command("sql", "INSERT INTO Doc SET lst = ['x', 'y']");
      });

      // Find the underlying bucket-level index name (not the TypeIndex wrapper)
      final String bucketIndexName = Arrays.stream(database.getSchema().getIndexes())
          .filter(idx -> idx.isAutomatic() && !(idx instanceof TypeIndex))
          .filter(idx -> "Doc".equals(idx.getTypeName()))
          .findFirst()
          .map(idx -> idx.getName())
          .orElseThrow(() -> new AssertionError("No bucket-level index found for Doc"));

      assertThatNoException().isThrownBy(
          () -> database.command("sql", "REBUILD INDEX `" + bucketIndexName + "`"));
    }
  }

  /**
   * Regression tests for #2802: extended operator coverage for BY-ITEM indexes (CONTAINS, CONTAINSANY,
   * CONTAINSALL, IN, NOT IN) on both nested map-list properties and simple lists.
   */
  @Nested
  class Issue2802ByItemIndexOperators {
    private static final String DB_PATH = "target/databases/Issue2802ByItemIndexOperators";

    private Database database;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
      database = new DatabaseFactory(DB_PATH).create();
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE doc");
        database.command("sql", "CREATE PROPERTY doc.nums LIST OF MAP");
        database.command("sql", "CREATE INDEX ON doc (`nums.a` BY ITEM) NOTUNIQUE");
      });

      database.transaction(() -> {
        database.command("sql", "INSERT INTO doc SET nums = [{'a':1},{'a':2}]");
        database.command("sql", "INSERT INTO doc SET nums = [{'a':2},{'a':3}]");
        database.command("sql", "INSERT INTO doc SET nums = [{'a':3},{'a':4}]");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    // Issue #2802: CONTAINS on a nested map-list property must hit the BY-ITEM index
    @Test
    void containsOperatorUsesIndex() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums.a CONTAINS 2");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(2);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM doc WHERE nums.a CONTAINS 2")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }

    // Issue #2802: CONTAINSANY on a nested map-list property must hit the BY-ITEM index
    @Test
    void containsAnyOperatorUsesIndex() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums.a CONTAINSANY [1, 3]");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(3);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM doc WHERE nums.a CONTAINSANY [1, 3]")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }

    // Issue #2802: multi-value CONTAINSALL on a nested map-list preserves INTERSECTION semantics: since #10757 the index looks up
    // one item and the condition is re-checked on the rows it returns
    @Test
    void containsAllOperatorReturnsCorrectResults() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums.a CONTAINSALL [2, 3]");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(1);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM doc WHERE nums.a CONTAINSALL [2, 3]")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
        assertThat(explain).contains("FILTER ITEMS WHERE");
      });
    }

    // Issue #2802: single-value CONTAINSALL on a nested map-list hits the BY-ITEM index
    @Test
    void containsAllSingleValueUsesIndex() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE nums.a CONTAINSALL [2]");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(2);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM doc WHERE nums.a CONTAINSALL [2]")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }

    // Issue #2802: inverted IN on a nested map-list property must hit the BY-ITEM index
    @Test
    void inOperatorUsesIndex() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE 2 IN nums.a");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(2);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM doc WHERE 2 IN nums.a")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }

    // Issue #2802: NOT IN on a nested map-list property must execute without throwing
    @Test
    void notInOperatorExecutes() {
      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM doc WHERE 2 NOT IN nums.a");
        result.stream().count();
      });
    }

    // Issue #2802: multi-value CONTAINSALL on a simple list keeps INTERSECTION correctness (index on one item + re-check, #10757)
    @Test
    void containsAllSimpleListReturnsCorrectResults() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE simpleDoc");
        database.command("sql", "CREATE PROPERTY simpleDoc.tags LIST OF STRING");
        database.command("sql", "CREATE INDEX ON simpleDoc (tags BY ITEM) NOTUNIQUE");
      });

      database.transaction(() -> {
        database.command("sql", "INSERT INTO simpleDoc SET tags = ['apple', 'banana']");
        database.command("sql", "INSERT INTO simpleDoc SET tags = ['banana', 'cherry']");
        database.command("sql", "INSERT INTO simpleDoc SET tags = ['apple', 'cherry']");
      });

      database.transaction(() -> {
        ResultSet result = database.query("sql", "SELECT FROM simpleDoc WHERE tags CONTAINS 'apple'");
        long count = result.stream().count();
        assertThat(count).isEqualTo(2);

        String explain = database.query("sql", "EXPLAIN SELECT FROM simpleDoc WHERE tags CONTAINS 'apple'")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");

        result = database.query("sql", "SELECT FROM simpleDoc WHERE tags CONTAINSALL ['apple', 'banana']");
        count = result.stream().count();
        assertThat(count).isEqualTo(1);

        explain = database.query("sql", "EXPLAIN SELECT FROM simpleDoc WHERE tags CONTAINSALL ['apple', 'banana']")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
        assertThat(explain).contains("FILTER ITEMS WHERE");

        explain = database.query("sql", "EXPLAIN SELECT FROM simpleDoc WHERE tags CONTAINSALL ['apple']")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }

    // Issue #2802: inverted IN on a simple list property must hit the BY-ITEM index
    @Test
    void inSimpleListUsesIndex() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE simpleDoc2");
        database.command("sql", "CREATE PROPERTY simpleDoc2.tags LIST OF STRING");
        database.command("sql", "CREATE INDEX ON simpleDoc2 (tags BY ITEM) NOTUNIQUE");
      });

      database.transaction(() -> {
        database.command("sql", "INSERT INTO simpleDoc2 SET tags = ['apple', 'banana']");
        database.command("sql", "INSERT INTO simpleDoc2 SET tags = ['banana', 'cherry']");
      });

      database.transaction(() -> {
        final ResultSet result = database.query("sql", "SELECT FROM simpleDoc2 WHERE 'apple' IN tags");
        final long count = result.stream().count();
        assertThat(count).isEqualTo(1);

        final String explain = database.query("sql", "EXPLAIN SELECT FROM simpleDoc2 WHERE 'apple' IN tags")
            .next().getProperty("executionPlan").toString();
        assertThat(explain).contains("FETCH FROM INDEX");
      });
    }
  }

  /*
   * A BY ITEM / BY VALUE index over items of no declared type stores 1.0, 1, 1L and '1' as one key, and an update
   * diffed the old and the new items with Java equals(). An update from [1.0, 1] to [2, 1] removed the "gone" 1.0, which is the
   * entry the surviving 1 shares, and did not add the "new" 1: the record left the index under that key, and a UNIQUE index
   * accepted a second record with it.
   */

  // Regression: #14676
  @Test
  void itemThatStaysKeepsItsEntryWhenTheOldListHeldItInAnotherClass() {
    createType("T", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID doubleAndInt = insert("T", "l", new ArrayList<>(List.of(1.0d, 1)));
    final RID longAndInt = insert("T", "l", new ArrayList<>(List.of(1L, 1)));
    final RID stringAndInt = insert("T", "l", new ArrayList<>(List.of("1", 1)));

    update(doubleAndInt, "l", new ArrayList<>(List.of(2, 1)));
    update(longAndInt, "l", new ArrayList<>(List.of(1)));
    update(stringAndInt, "l", new ArrayList<>(List.of(1)));

    assertThat(lookup("T[lbyitem]", 1)).containsOnly(doubleAndInt, longAndInt, stringAndInt);
    assertThat(lookup("T[lbyitem]", 2)).containsOnly(doubleAndInt);
  }

  // Regression: #14676
  @Test
  void valueThatStaysKeepsItsEntryWhenTheOldMapHeldItInAnotherClass() {
    createType("M", "m MAP", "m BY VALUE", "NOTUNIQUE");
    final RID rid = insert("M", "m", Map.of("a", 5.0d, "b", 5));

    update(rid, "m", Map.of("b", 5));

    assertThat(lookup("M[mbyvalue]", 5)).containsOnly(rid);
  }

  // Regression: #14676
  @Test
  void longListsTakeTheHashedDiffAndKeepTheirEntries() {
    createType("LongList", "l LIST", "l BY ITEM", "NOTUNIQUE");
    // 40 x 40 tuple comparisons: past the linear probe limit, so the membership test is hashed
    final List<Object> before = new ArrayList<>();
    final List<Object> after = new ArrayList<>();
    for (int i = 0; i < 20; ++i) {
      before.add((double) i);
      before.add(i);
      after.add(i + 100);
      after.add(i);
    }
    final RID rid = insert("LongList", "l", before);

    update(rid, "l", after);

    for (int i = 0; i < 20; ++i) {
      assertThat(lookup("LongList[lbyitem]", i)).as("item " + i).containsOnly(rid);
      assertThat(lookup("LongList[lbyitem]", i + 100)).as("item " + (i + 100)).containsOnly(rid);
    }
  }

  // Regression: #14676
  @Test
  void uniqueIndexRefusesASecondRecordAfterTheUpdate() {
    createType("U", "l LIST", "l BY ITEM", "UNIQUE");
    final RID rid = insert("U", "l", new ArrayList<>(List.of(7.0d, 7)));

    update(rid, "l", new ArrayList<>(List.of(7)));

    assertThat(lookup("U[lbyitem]", 7)).containsOnly(rid);
    assertThatThrownBy(() -> insert("U", "l", new ArrayList<>(List.of(7)))).isInstanceOf(DuplicatedKeyException.class);
  }

  // Regression: #14676
  @Test
  void itemRemovedInEveryClassLeavesTheIndex() {
    createType("Gone", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Gone", "l", new ArrayList<>(List.of(1.0d, 1, 3)));

    update(rid, "l", new ArrayList<>(List.of(3)));

    assertThat(lookup("Gone[lbyitem]", 1)).isEmpty();
    assertThat(lookup("Gone[lbyitem]", 3)).containsOnly(rid);
  }

  // Regression: #14676
  @Test
  void caseInsensitiveItemThatStaysKeepsItsEntry() {
    createType("Ci", "l LIST", "l BY ITEM COLLATE ci", "NOTUNIQUE");
    final RID rid = insert("Ci", "l", new ArrayList<>(List.of("A", "a", "x")));

    update(rid, "l", new ArrayList<>(List.of("a")));

    assertThat(lookupOnType("Ci", "a")).containsOnly(rid);
    assertThat(lookupOnType("Ci", "A")).containsOnly(rid);
    assertThat(lookupOnType("Ci", "x")).isEmpty();
  }

  // Regression: #14676
  @Test
  void decimalItemThatStaysInAnotherScaleKeepsItsEntry() {
    createType("Dec", "l LIST OF DECIMAL", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Dec", "l", new ArrayList<>(List.of(new BigDecimal("1.10"), new BigDecimal("1.1"))));

    update(rid, "l", new ArrayList<>(List.of(new BigDecimal("2"), new BigDecimal("1.1"))));

    assertThat(lookupOnType("Dec", new BigDecimal("1.1"))).containsOnly(rid);
    assertThat(lookupOnType("Dec", new BigDecimal("2"))).containsOnly(rid);
  }

  // Regression: #14676
  @Test
  void decimalItemThatStaysInAnotherScaleKeepsItsEntryOnAHashIndex() {
    createType("DecHash", "l LIST OF DECIMAL", "l BY ITEM", "NOTUNIQUE_HASH");
    final RID rid = insert("DecHash", "l", new ArrayList<>(List.of(new BigDecimal("1.10"), new BigDecimal("1.1"))));

    update(rid, "l", new ArrayList<>(List.of(new BigDecimal("2"), new BigDecimal("1.1"))));

    assertThat(lookupOnType("DecHash", new BigDecimal("1.1"))).containsOnly(rid);
    assertThat(lookupOnType("DecHash", new BigDecimal("2"))).containsOnly(rid);
  }

  // Regression: #14676
  @Test
  void compositeKeyWithAnItemThatStaysKeepsItsEntry() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Comp");
      database.command("sql", "CREATE PROPERTY Comp.a STRING");
      database.command("sql", "CREATE PROPERTY Comp.l LIST");
      database.command("sql", "CREATE INDEX ON Comp (a, l BY ITEM) NOTUNIQUE");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Comp");
      doc.set("a", "k");
      doc.set("l", new ArrayList<>(List.of(1.0d, 1)));
      doc.save();
      rid[0] = doc.getIdentity();
    });

    update(rid[0], "l", new ArrayList<>(List.of(2, 1)));

    assertThat(lookupOnType("Comp", "k", 1)).containsOnly(rid[0]);
    assertThat(lookupOnType("Comp", "k", 2)).containsOnly(rid[0]);
  }

  // Regression: #14676
  /**
   * An index written before 26.9.1 keyed the item 1.0 by its text "1.0", and a seek of the integer 1 does not look under that text.
   * An update from [1.0] to [1] has to move the entry to the canonical key, although both items are one key today: left alone, the
   * record holding 1 is not found by a seek of 1 until REBUILD INDEX.
   */
  @Test
  void classOnlyChangeMovesALegacyEntryToTheCanonicalKey() throws IOException {
    createType("Legacy", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Legacy", "l", new ArrayList<>(List.of(1.0d)));
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Legacy[lbyitem]");
    database.transaction(() -> {
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
        if (bucketIndex.getAssociatedBucketId() == rid.getBucketId()) {
          bucketIndex.remove(new Object[] { 1.0d }, rid);
          bucketIndex.put(new Object[] { "1.0" }, new RID[] { rid });
        }
    });
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();
    assertThat(lookup("Legacy[lbyitem]", 1.0d)).containsOnly(rid);
    assertThat(lookup("Legacy[lbyitem]", 1)).as("the old text is found by the double only").isEmpty();

    update(rid, "l", new ArrayList<>(List.of(1)));

    assertThat(lookup("Legacy[lbyitem]", 1)).containsOnly(rid);
    assertThat(lookup("Legacy[lbyitem]", 1.0d)).containsOnly(rid);
    assertThat(indexKeys("Legacy[lbyitem]")).containsExactly("1");
  }

  private List<String> indexKeys(final String indexName) {
    final List<String> keys = new ArrayList<>();
    try (final IndexCursor cursor = ((TypeIndex) database.getSchema().getIndexByName(indexName)).iterator(true)) {
      while (cursor.hasNext()) {
        cursor.next();
        keys.add(String.valueOf(cursor.getKeys()[0]));
      }
    }
    return keys;
  }

  private List<RID> lookupOnType(final String type, final Object... key) {
    final List<RID> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getType(type).getAllIndexes(false).iterator().next().get(key);
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity());
    return rids;
  }

  private void createType(final String type, final String property, final String indexedProperty, final String uniqueness) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + "." + property);
      database.command("sql", "CREATE INDEX ON " + type + " (" + indexedProperty + ") " + uniqueness);
    });
  }

  private RID insert(final String type, final String property, final Object value) {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument(type);
      doc.set(property, value);
      doc.save();
      rid[0] = doc.getIdentity();
    });
    return rid[0];
  }

  private void update(final RID rid, final String property, final Object value) {
    database.transaction(() -> {
      final MutableDocument doc = database.lookupByRID(rid, true).asDocument().modify();
      doc.set(property, value);
      doc.save();
    });
  }

  private List<RID> lookup(final String indexName, final Object key) {
    final List<RID> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getIndexByName(indexName).get(new Object[] { key });
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity());
    return rids;
  }
}

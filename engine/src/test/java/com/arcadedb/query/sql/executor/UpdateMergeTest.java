package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Test UPDATE MERGE and UPDATE CONTENT operations.
 */
class UpdateMergeTest {
  private Database database;

  @BeforeEach
  void setup() {
    database = new DatabaseFactory("./target/test-databases/UpdateMergeTest").create();
    final DocumentType type = database.getSchema().createDocumentType("V");

    database.transaction(() -> {
      // Create document with existing fields
      database.newDocument("V")
          .set("name", "John")
          .set("age", 30)
          .set("city", "New York")
          .save();

      // Create another document
      database.newDocument("V")
          .set("name", "Jane")
          .set("age", 25)
          .save();
    });
  }

  @AfterEach
  void teardown() {
    if (database != null) {
      database.drop();
      database = null;
    }
    TestHelper.checkActiveDatabases();
  }

  @Test
  void updateMerge() {
    // UPDATE MERGE should merge new fields with existing ones
    database.transaction(() -> {
      ResultSet result = database.command("sql", "UPDATE V MERGE { \"status\": \"active\", \"email\": \"john@example.com\" } WHERE name = 'John'");
      assertThat(result.hasNext()).isTrue();
    });

    // Verify the update - original fields should still exist, plus new ones
    ResultSet result = database.query("sql", "SELECT name, age, city, status, email FROM V WHERE name = 'John'");
    assertThat(result.hasNext()).isTrue();
    Result row = result.next();
    assertThat(row.<String>getProperty("name")).isEqualTo("John");
    assertThat(row.<Integer>getProperty("age")).isEqualTo(30);
    assertThat(row.<String>getProperty("city")).isEqualTo("New York");
    assertThat(row.<String>getProperty("status")).isEqualTo("active");
    assertThat(row.<String>getProperty("email")).isEqualTo("john@example.com");
  }

  @Test
  void updateMergeWithNamedParameterMap() {
    // The JSON payload is supplied as a named parameter instead of being inlined in the query
    final Map<String, Object> payload = new HashMap<>();
    payload.put("status", "active");
    payload.put("email", "john@example.com");

    database.transaction(() -> {
      final ResultSet result = database.command("sql", "UPDATE V MERGE :payload WHERE name = 'John'", Map.of("payload", payload));
      assertThat(result.hasNext()).isTrue();
    });

    final ResultSet result = database.query("sql", "SELECT name, age, city, status, email FROM V WHERE name = 'John'");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<String>getProperty("name")).isEqualTo("John");
    assertThat(row.<Integer>getProperty("age")).isEqualTo(30);
    assertThat(row.<String>getProperty("city")).isEqualTo("New York");
    assertThat(row.<String>getProperty("status")).isEqualTo("active");
    assertThat(row.<String>getProperty("email")).isEqualTo("john@example.com");
  }

  @Test
  void updateMergeWithPositionalParameterMap() {
    final Map<String, Object> payload = new HashMap<>();
    payload.put("status", "archived");

    database.transaction(() -> {
      final ResultSet result = database.command("sql", "UPDATE V MERGE ? WHERE name = 'Jane'", (Object) payload);
      assertThat(result.hasNext()).isTrue();
    });

    final ResultSet result = database.query("sql", "SELECT name, age, status FROM V WHERE name = 'Jane'");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<Integer>getProperty("age")).isEqualTo(25);
    assertThat(row.<String>getProperty("status")).isEqualTo("archived");
  }

  @Test
  void updateMergeWithParameterAndUpsertInsertsNewRecord() {
    final Map<String, Object> payload = new HashMap<>();
    payload.put("name_norm", "Aspirin");
    payload.put("grounded", true);

    database.getSchema().getType("V").createProperty("canonical_id", Type.STRING);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "canonical_id");

    database.transaction(() -> {
      final ResultSet result = database.command("sql", "UPDATE V MERGE :payload UPSERT WHERE canonical_id = :id",
          Map.of("payload", payload, "id", "LOCAL_ENTITY:12345"));
      assertThat(result.hasNext()).isTrue();
    });

    final ResultSet result = database.query("sql", "SELECT canonical_id, name_norm, grounded FROM V WHERE canonical_id = 'LOCAL_ENTITY:12345'");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<String>getProperty("canonical_id")).isEqualTo("LOCAL_ENTITY:12345");
    assertThat(row.<String>getProperty("name_norm")).isEqualTo("Aspirin");
    assertThat(row.<Boolean>getProperty("grounded")).isTrue();
  }

  @Test
  void updateMergeWithDocumentParameterDoesNotLeakMetadata() {
    database.transaction(() -> {
      final Document source = (Document) database.query("sql", "SELECT FROM V WHERE name = 'John'").next().getElement().get();

      final ResultSet result = database.command("sql", "UPDATE V MERGE :payload WHERE name = 'Jane'", Map.of("payload", source));
      assertThat(result.hasNext()).isTrue();
    });

    final ResultSet result = database.query("sql", "SELECT FROM V WHERE city = 'New York' AND age = 30");
    // both John and the merged Jane now match
    assertThat(result.stream().count()).isEqualTo(2);

    final Result jane = database.query("sql", "SELECT FROM V WHERE city = 'New York'").next();
    assertThat(jane.getPropertyNames()).doesNotContain("@rid", "@type", "@cat");
  }

  @Test
  void updateMergeWithSubQueryDoesNotLeakMetadata() {
    database.transaction(() -> {
      final ResultSet result = database.command("sql",
          "UPDATE V MERGE (SELECT city, age FROM V WHERE name = 'John') WHERE name = 'Jane'");
      assertThat(result.hasNext()).isTrue();
    });

    final ResultSet result = database.query("sql", "SELECT FROM V WHERE name = 'Jane'");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(row.<String>getProperty("city")).isEqualTo("New York");
    assertThat(row.<Integer>getProperty("age")).isEqualTo(30);
    assertThat(row.getPropertyNames()).doesNotContain("@rid", "@type", "@cat");
  }

  @Test
  void updateMergeWithNonStringKeyMapFails() {
    final Map<Object, Object> payload = new HashMap<>();
    payload.put(42, "answer");

    database.transaction(() -> {
      assertThatThrownBy(() -> database.command("sql", "UPDATE V MERGE :payload WHERE name = 'John'", Map.of("payload", payload)))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("string keys")
          .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION));
    });
    assertJohnUnchanged();
  }

  @Test
  void updateMergeWithNonMapParameterFails() {
    database.transaction(() -> {
      assertThatThrownBy(() -> database.command("sql", "UPDATE V MERGE :payload WHERE name = 'John'", Map.of("payload", "not-a-map")))
          .isInstanceOf(CommandExecutionException.class);
    });
  }

  /**
   * Issue #14114: a literal MERGE payload that is not a map is the caller's mistake, refused before anything changes. It was a
   * plain command failure, which every protocol answered as a server fault (HTTP 500).
   */
  @Test
  void updateMergeWithLiteralThatIsNotAMapIsAClientError() {
    // A value of the wrong kind, a list of one included
    for (final String payload : new String[] { "5", "'x'", "[1]" })
      assertRefused(() -> database.command("sql", "UPDATE V MERGE " + payload + " WHERE name = 'John'").close(), payload,
          TypeMismatchException.class);

    // A list of other than one item: a wrong count rather than a wrong kind
    for (final String payload : new String[] { "[1, 2]", "[{\"a\": 1}, {\"a\": 2}]" })
      assertRefused(() -> database.command("sql", "UPDATE V MERGE " + payload + " WHERE name = 'John'").close(), payload,
          InvalidArgumentException.class);
  }

  /**
   * Issue #14114: the same refusals reached through a bound parameter, null included.
   */
  @Test
  void updateMergeWithParameterThatIsNotAMapIsAClientError() {
    final Map<String, Object> params = new HashMap<>();
    for (final Object payload : new Object[] { "x", 5, null }) {
      params.put("payload", payload);
      assertRefused(() -> database.command("sql", "UPDATE V MERGE :payload WHERE name = 'John'", params).close(),
          String.valueOf(payload), TypeMismatchException.class);
    }

    params.put("payload", List.of(Map.of("a", 1), Map.of("b", 2)));
    assertRefused(() -> database.command("sql", "UPDATE V MERGE :payload WHERE name = 'John'", params).close(), "two maps",
        InvalidArgumentException.class);
  }

  /**
   * Issue #14114: the refusal quotes the caller's value capped, never a whole large payload.
   */
  @Test
  void updateMergeRefusalDoesNotEchoALargePayloadInFull() {
    final String large = "x".repeat(10_000);
    final Throwable refusal = catchThrowable(
        () -> database.transaction(() -> database.command("sql", "UPDATE V MERGE :payload", Map.of("payload", large)).close()));

    assertThat(refusal).isInstanceOf(TypeMismatchException.class);
    assertThat(refusal.getMessage()).contains("UPDATE MERGE").contains("String").doesNotContain(large);
    assertThat(refusal.getMessage().length()).isLessThan(300);
  }

  /**
   * Issue #14114: MOVE VERTEX ... MERGE shares the step, and so the refusal.
   */
  @Test
  void moveVertexMergeWithParameterThatIsNotAMapIsAClientError() {
    database.getSchema().createVertexType("MoveFrom");
    database.getSchema().createVertexType("MoveTo");
    database.transaction(() -> database.newVertex("MoveFrom").set("k", 1).save());

    final Throwable refusal = catchThrowable(() -> database.transaction(
        () -> database.command("sql", "MOVE VERTEX (SELECT FROM MoveFrom) TO TYPE:MoveTo MERGE :payload", Map.of("payload", "x"))
            .close()));

    assertThat(refusal).isInstanceOf(TypeMismatchException.class).hasMessageContaining("UPDATE MERGE");
    assertThat(ErrorCategory.of(refusal)).isEqualTo(ErrorCategory.VALIDATION);
    // Record scans, not the cached bucket counters: the vertex is still where it was
    assertThat(scanCount("MoveFrom")).isEqualTo(1L);
    assertThat(scanCount("MoveTo")).isZero();
  }

  private long scanCount(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + type)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private void assertRefused(final Runnable update, final String payload, final Class<? extends Throwable> expected) {
    final Throwable refusal = catchThrowable(() -> database.transaction(update::run));

    assertThat(refusal).as(payload).isInstanceOf(expected).hasMessageContaining("UPDATE MERGE");
    assertThat(ErrorCategory.of(refusal)).as(payload).isEqualTo(ErrorCategory.VALIDATION);
    assertJohnUnchanged();
  }

  private void assertJohnUnchanged() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE name = 'John'")) {
      final Result row = rs.next();
      assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("name", "age", "city");
      assertThat(row.<Integer>getProperty("age")).isEqualTo(30);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void updateContent() {
    // UPDATE CONTENT should replace entire document content
    database.transaction(() -> {
      ResultSet result = database.command("sql", "UPDATE V CONTENT { \"name\": \"Replaced\", \"status\": \"inactive\" } WHERE name = 'Jane'");
      assertThat(result.hasNext()).isTrue();
    });

    // Verify the update - old fields should be gone
    ResultSet result = database.query("sql", "SELECT name, status, age FROM V WHERE name = 'Replaced'");
    assertThat(result.hasNext()).isTrue();
    Result row = result.next();
    assertThat(row.<String>getProperty("name")).isEqualTo("Replaced");
    assertThat(row.<String>getProperty("status")).isEqualTo("inactive");
    // Old field 'age' should not exist
    assertThat(row.<Integer>getProperty("age")).isNull();
  }
}

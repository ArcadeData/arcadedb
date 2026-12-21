package com.arcadedb.query.opencypher;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for CREATE clause in OpenCypher queries, including a CREATE of an edge to a vertex created in the same transaction
 * under concurrent retries.
 */
class OpenCypherCreateTest {
  private static final String CREATE_NODE         = "CREATE (n:A $p) RETURN n";
  private static final String CREATE_RELATIONSHIP = "CREATE (a:A)-[r:R $p]->(b:B) RETURN r";

  private Database database;
  private String databasePath;

  @BeforeEach
  void setUp(TestInfo testInfo) {
    // Use unique database path per test method to avoid parallel execution conflicts
    databasePath = "./target/databases/testopencypher-create-" + testInfo.getTestMethod().get().getName();
    final DatabaseFactory factory = new DatabaseFactory(databasePath);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    // Create schema
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Company");
    database.getSchema().createEdgeType("WORKS_AT");
    database.getSchema().createEdgeType("KNOWS");
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void createSingleVertex() {
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher", "CREATE (n:Person {name: 'Alice', age: 30}) RETURN n");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result r = result.next();
      final Object vertex = r.toElement();
      assertThat(vertex).isInstanceOf(Vertex.class);

      final Vertex v = (Vertex) vertex;
      assertThat(v.getTypeName()).isEqualTo("Person");
      assertThat((String) v.get("name")).isEqualTo("Alice");
      assertThat((Integer) v.get("age")).isEqualTo(30);
    });

    // Verify vertex was persisted
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'Alice'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
  }

  @Test
  void createMultipleVertices() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (a:Person {name: 'Alice'})");
      database.command("opencypher", "CREATE (b:Person {name: 'Bob'})");
      database.command("opencypher", "CREATE (c:Person {name: 'Charlie'})");
    });

    // Verify all vertices were created
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person) RETURN n");
    int count = 0;
    while (verify.hasNext()) {
      verify.next();
      count++;
    }
    assertThat(count).isEqualTo(3);
  }

  @Test
  void createVertexWithReturn() {
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "CREATE (n:Person {name: 'Alice', age: 30}) RETURN n.name, n.age");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result r = result.next();
      assertThat((String) r.getProperty("n.name")).isEqualTo("Alice");
      assertThat((Integer) r.getProperty("n.age")).isEqualTo(30);
    });
  }

  @Test
  void createRelationship() {
    database.transaction(() -> {
      // First create two vertices
      database.command("opencypher", "CREATE (a:Person {name: 'Alice'})");
      database.command("opencypher", "CREATE (b:Person {name: 'Bob'})");
    });

    database.transaction(() -> {
      // Then create a relationship between them
      final ResultSet result = database.command("opencypher",
          "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) CREATE (a)-[r:KNOWS]->(b) RETURN r");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result r = result.next();
      final Object edge = r.toElement();
      assertThat(edge).isInstanceOf(Edge.class);

      final Edge e = (Edge) edge;
      assertThat(e.getTypeName()).isEqualTo("KNOWS");
    });

    // Verify relationship was persisted
    final ResultSet verify = database.query("opencypher",
        "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) RETURN r");
    assertThat(verify.hasNext()).isTrue();
  }

  @Test
  void createPathWithProperties() {
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "CREATE (a:Person {name: 'Alice'})-[r:WORKS_AT {since: 2020}]->(c:Company {name: 'ArcadeDB'}) RETURN a, r, c");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result res = result.next();

      // Check person
      final Vertex person = (Vertex) res.getProperty("a");
      assertThat(person).isNotNull();
      assertThat((String) person.get("name")).isEqualTo("Alice");

      // Check relationship
      final Edge worksAt = (Edge) res.getProperty("r");
      assertThat(worksAt).isNotNull();
      assertThat((Integer) worksAt.get("since")).isEqualTo(2020);

      // Check company
      final Vertex company = (Vertex) res.getProperty("c");
      assertThat(company).isNotNull();
      assertThat((String) company.get("name")).isEqualTo("ArcadeDB");
    });
  }

  @Test
  void createChainedPath() {
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})-[:KNOWS]->(c:Person {name: 'Charlie'}) RETURN a, b, c");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result res = result.next();

      final Vertex alice = (Vertex) res.getProperty("a");
      final Vertex bob = (Vertex) res.getProperty("b");
      final Vertex charlie = (Vertex) res.getProperty("c");

      assertThat((String) alice.get("name")).isEqualTo("Alice");
      assertThat((String) bob.get("name")).isEqualTo("Bob");
      assertThat((String) charlie.get("name")).isEqualTo("Charlie");
    });

    // Verify the chain was created
    final ResultSet verify = database.query("opencypher",
        "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(b)-[:KNOWS]->(c:Person {name: 'Charlie'}) RETURN b");
    assertThat(verify.hasNext()).isTrue();
    final Vertex bob = (Vertex) verify.next().toElement();
    assertThat((String) bob.get("name")).isEqualTo("Bob");
  }

  @Test
  void createWithoutLabel() {
    database.transaction(() -> {
      // Create vertex without label: lands in the reserved sentinel rather than a name a query could also
      // have written as a real label (issue #6395), so labels(n) correctly answers [] for it too.
      final ResultSet result = database.command("opencypher", "CREATE (n {name: 'Test'}) RETURN n");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result r = result.next();
      final Vertex v = (Vertex) r.toElement();
      assertThat(v.getTypeName()).isEqualTo(Labels.NO_LABEL_TYPE);
      assertThat((String) v.get("name")).isEqualTo("Test");

      final ResultSet labels = database.query("opencypher",
          "MATCH (n {name: 'Test'}) RETURN labels(n) AS l");
      assertThat((List<Object>) labels.next().getProperty("l")).isEmpty();
    });
  }

  @Test
  void createWithMatchContext() {
    // Create a person first
    database.transaction(() ->
      database.command("opencypher", "CREATE (a:Person {name: 'Alice'})"));

    // Match the person and create a relationship to a new person
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (a:Person {name: 'Alice'}) CREATE (a)-[r:KNOWS]->(b:Person {name: 'Bob'}) RETURN a, r, b");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result res = result.next();

      final Vertex alice = (Vertex) res.getProperty("a");
      final Edge knows = (Edge) res.getProperty("r");
      final Vertex bob = (Vertex) res.getProperty("b");

      assertThat((String) alice.get("name")).isEqualTo("Alice");
      assertThat(knows.getTypeName()).isEqualTo("KNOWS");
      assertThat((String) bob.get("name")).isEqualTo("Bob");
    });
  }

  @Test
  void createWithParameterMapProperties() {
    database.getSchema().createVertexType("User");

    database.transaction(() -> {
      final Map<String, Object> props = new HashMap<>();
      props.put("name", "Alice");
      props.put("id", 42);
      props.put("userType", "ADMIN");

      final Map<String, Object> params = new HashMap<>();
      params.put("props", props);

      final ResultSet result = database.command("opencypher", "CREATE (n:User $props) RETURN n", params);

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat(v.getTypeName()).isEqualTo("User");
      assertThat((String) v.get("name")).isEqualTo("Alice");
      assertThat((Integer) v.get("id")).isEqualTo(42);
      assertThat((String) v.get("userType")).isEqualTo("ADMIN");
    });

    // Verify persistence
    final ResultSet verify = database.query("opencypher", "MATCH (n:User {name: 'Alice'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat((Integer) v.get("id")).isEqualTo(42);
    assertThat((String) v.get("userType")).isEqualTo("ADMIN");
  }

  @Test
  void createWithParameterMapAndIndividualParams() {
    database.getSchema().createVertexType("User");

    database.transaction(() -> {
      // Test using individual parameter references in map syntax
      final Map<String, Object> params = new HashMap<>();
      params.put("name", "Bob");
      params.put("age", 25);

      final ResultSet result = database.command("opencypher",
          "CREATE (n:User {name: $name, age: $age}) RETURN n", params);

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat((String) v.get("name")).isEqualTo("Bob");
      assertThat((Integer) v.get("age")).isEqualTo(25);
    });
  }

  @Test
  void createMultiplePathsInOneQuery() {
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "CREATE (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) RETURN a, b");

      assertThat((Object) result).isNotNull();
      assertThat(result.hasNext()).isTrue();

      final Result res = result.next();

      final Vertex alice = (Vertex) res.getProperty("a");
      final Vertex bob = (Vertex) res.getProperty("b");

      assertThat((String) alice.get("name")).isEqualTo("Alice");
      assertThat((String) bob.get("name")).isEqualTo("Bob");
    });

    // Verify both vertices were created
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person) RETURN n");
    int count = 0;
    while (verify.hasNext()) {
      verify.next();
      count++;
    }
    assertThat(count).isEqualTo(2);
  }

  // CREATE with a properties parameter bound to a value that is not a map (null, an integer, a list) created the element
  // with no properties and reported success. Neo4j refuses the statement, so a client that binds the wrong value by mistake
  // learns about it instead of committing a blank record.
  // Regression: #13288
  @Test
  void nodeWithIntegerParameterIsRefused() {
    assertRefused(CREATE_NODE, params(5), "expected Map but was INTEGER");
  }

  // Regression: #13288
  @Test
  void nodeWithNullParameterIsRefused() {
    assertRefused(CREATE_NODE, params(null), "instead got NO_VALUE");
  }

  // Regression: #13288
  @Test
  void nodeWithListParameterIsRefused() {
    assertRefused(CREATE_NODE, params(List.of(1)), "expected Map but was LIST<ANY>");
  }

  // Regression: #13288
  @Test
  void relationshipWithIntegerParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(5), "expected Map but was INTEGER");
  }

  // Regression: #13288
  @Test
  void relationshipWithNullParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(null), "instead got NO_VALUE");
  }

  // Regression: #13288
  @Test
  void relationshipWithListParameterIsRefused() {
    assertRefused(CREATE_RELATIONSHIP, params(List.of(1)), "expected Map but was LIST<ANY>");
  }

  // Regression: #13288
  @Test
  void mapParameterStillSetsTheProperties() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", CREATE_NODE, params(Map.of("name", "x", "k", 1)))) {
        final Vertex v = rs.next().<Vertex>getProperty("n");
        assertThat(v.getString("name")).isEqualTo("x");
        assertThat(v.getInteger("k")).isEqualTo(1);
      }
      try (final ResultSet rs = database.command("opencypher", CREATE_RELATIONSHIP, params(Map.of("w", 2)))) {
        final Result r = rs.next();
        assertThat(r.<Edge>getProperty("r").getInteger("w")).isEqualTo(2);
      }
    });
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("R")).isEqualTo(1);
  }

  // Regression: #13288
  @Test
  void emptyMapParameterStillCreatesTheElement() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", CREATE_NODE, params(Map.of()))) {
        assertThat(rs.next().<Vertex>getProperty("n").getPropertyNames()).isEmpty();
      }
      try (final ResultSet rs = database.command("opencypher", CREATE_RELATIONSHIP, params(Map.of()))) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
      }
    });
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("R")).isEqualTo(1);
  }

  private void assertRefused(final String query, final Map<String, Object> params, final String expectedMessagePart) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query, params)) {
        while (rs.hasNext())
          rs.next();
      }
    })).isInstanceOf(CommandExecutionException.class).hasMessageContaining("'p'").hasMessageContaining(expectedMessagePart);

    assertThat(count("A")).isZero();
    assertThat(count("B")).isZero();
    assertThat(count("R")).isZero();
  }

  private long count(final String type) {
    if (!database.getSchema().existsType(type))
      return 0;
    return database.countType(type, true);
  }

  private static Map<String, Object> params(final Object value) {
    final Map<String, Object> params = new HashMap<>();
    params.put("p", value);
    return params;
  }

  /*
   * Reproduction attempt for issue #661 / email #660:
   * "java.lang.IllegalArgumentException: Target vertex is not persistent. Call save() on vertex first"
   * thrown at GraphEngine.newEdge <- CreateStep.createEdge while executing the client's TRANSFER query:
   *
   * <pre>
   *   MATCH (src:Account {accountNumber: $debitAcct})
   *   MATCH (dst:Account {accountNumber: $creditAcct})
   *   WHERE NOT EXISTS { MATCH (src)-[t:TRANSFER {transactionId: $tranId}]->(dst) }
   *   CREATE (src)-[:TRANSFER {...}]->(dst)
   * </pre>
   *
   * Faithful to the reported environment: single node, 32 buckets on Account and TRANSFER, txRetries=3,
   * concurrent ingestion, each command wrapped in the client's own explicit transaction, and a
   * (possibly non-race-proof) get-or-create of Account by accountNumber running under contention.
   */
  private static final String TRANSFER_QUERY = """
      MATCH (src:Account {accountNumber: $debitAcct})
      MATCH (dst:Account {accountNumber: $creditAcct})
      WHERE NOT EXISTS {
          MATCH (src)-[t:TRANSFER {transactionId: $tranId}]->(dst)
      }
      CREATE (src)-[:TRANSFER {
          transactionId : $tranId,
          amountPaid    : $amount,
          isLaundering  : false
      }]->(dst)
      """;

  // Regression: #661
  /**
   * Models the client pipeline under concurrency: each worker, inside its own explicit transaction,
   * ensures both accounts exist (non-atomic get-or-create, like getOrGenAccount) and then runs the
   * exact TRANSFER command.
   * <p>
   * Key to reproducing "Target vertex is not persistent": the dst account is created FRESH inside the
   * same outer transaction as the TRANSFER (so it is an unsaved-on-rollback MutableVertex), while the
   * src is a shared hot hub account whose OUT edge-list collides under concurrency, raising a
   * ConcurrentModificationException. CreateStep runs the CREATE in a nested {@code transaction(block, true)}
   * that RETRIES on ConcurrentModificationException; because it joined the caller's transaction, that
   * retry rolls back the WHOLE outer transaction - resetting the freshly-created dst's RID to null - and
   * then re-runs the CREATE with the now-stale dst binding.
   */
  @Test
  void concurrentTransfersDoNotThrowTargetNotPersistent() throws Exception {
    createTransferSchema();
    final int threads = 8;
    final int iterations = 80;
    final int hubCount = 2; // few shared src hubs => heavy edge-list contention on src OUT head

    // Pre-create and COMMIT the hub (src) accounts so they are persistent immutable vertices.
    database.transaction(() -> {
      for (int h = 0; h < hubCount; h++)
        database.command("cypher", "CREATE (a:Account {accountNumber: $n})", Map.of("n", "HUB-" + h));
    });

    final AtomicLong success = new AtomicLong();
    final AtomicLong retriesExhausted = new AtomicLong();
    final ConcurrentLinkedQueue<Throwable> notPersistent = new ConcurrentLinkedQueue<>();
    final ConcurrentLinkedQueue<Throwable> otherErrors = new ConcurrentLinkedQueue<>();

    final CountDownLatch start = new CountDownLatch(1);
    final CountDownLatch done = new CountDownLatch(threads);

    for (int t = 0; t < threads; t++) {
      final int threadId = t;
      new Thread(() -> {
        try {
          start.await();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        for (int i = 0; i < iterations; i++) {
          final String debit = "HUB-" + (i % hubCount);           // shared hot src => edge-list collisions
          final String credit = "DST-" + threadId + "-" + i;      // brand-new dst, unique per transfer
          final String tranId = "TX-" + threadId + "-" + i;
          try {
            database.transaction(() -> {
              ensureAccount(debit);
              ensureAccount(credit); // creates dst FRESH inside this same outer transaction
              database.command("cypher", TRANSFER_QUERY,
                  Map.of("debitAcct", debit, "creditAcct", credit, "tranId", tranId, "amount", 100.0));
            });
            success.incrementAndGet();
          } catch (final Throwable e) {
            if (messageChainContains(e, "Target vertex is not persistent"))
              notPersistent.add(e);
            else if (messageChainContains(e, "concurrent") || e.getClass().getSimpleName().contains("NeedRetry")
                || e.getClass().getSimpleName().contains("ConcurrentModification"))
              retriesExhausted.incrementAndGet();
            else
              otherErrors.add(e);
          }
        }
        done.countDown();
      }, "worker-" + t).start();
    }

    start.countDown();
    done.await();

    // The engine must never hand an unsaved vertex to edge creation. Transient MVCC conflicts
    // (retriesExhausted / otherErrors) are an acceptable concurrency outcome the caller replays;
    // "Target vertex is not persistent" is data corruption and must never occur (issue #661).
    assertThat(notPersistent)
        .as("Target vertex is not persistent must never be thrown; "
            + "success=%d retriesExhausted(CME)=%d otherErrors=%d rootCause=%s",
            success.get(), retriesExhausted.get(), otherErrors.size(), rootCauseMessage(notPersistent.peek()))
        .isEmpty();
    // Sanity: at least some transfers must have committed, otherwise the scenario exercised nothing.
    assertThat(success.get()).isPositive();
  }

  private static String rootCauseMessage(Throwable e) {
    if (e == null)
      return "n/a";
    Throwable root = e;
    while (root.getCause() != null)
      root = root.getCause();
    return root.toString();
  }

  private void createTransferSchema() {
    database.transaction(() -> {
      final Schema schema = database.getSchema();
      // 32 buckets each, as confirmed by the client (issue #665/#667). No UNIQUE index on accountNumber -
      // the client has not confirmed one, matching Luca's "duplicate account" hypothesis (issue #674).
      final VertexType account = schema.createVertexType("Account", 32);
      account.createProperty("accountNumber", String.class);
      final EdgeType transfer = schema.createEdgeType("TRANSFER", 32);
      transfer.createProperty("transactionId", String.class);
    });
  }

  /** Non-atomic get-or-create of an Account by accountNumber, mirroring a non-race-proof getOrGenAccount. */
  private void ensureAccount(final String accountNumber) {
    try (final var rs = database.query("cypher", "MATCH (a:Account {accountNumber: $n}) RETURN a",
        Map.of("n", accountNumber))) {
      if (rs.hasNext())
        return;
    }
    database.command("cypher", "CREATE (a:Account {accountNumber: $n})", Map.of("n", accountNumber));
  }

  private static boolean messageChainContains(Throwable e, final String needle) {
    for (Throwable c = e; c != null; c = c.getCause()) {
      final String m = c.getMessage();
      if (m != null && m.contains(needle))
        return true;
    }
    return false;
  }
}

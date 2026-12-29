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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.*;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.gremlin.service.ArcadeServiceRegistry;
import com.arcadedb.gremlin.service.VectorNeighborsFactory;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.HostUtil;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.FileUtils;
import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.Customizer;
import org.apache.tinkerpop.gremlin.jsr223.DefaultGremlinScriptEngineManager;
import org.apache.tinkerpop.gremlin.jsr223.GremlinLangScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.ImportGremlinPlugin;
import org.apache.tinkerpop.gremlin.process.computer.GraphComputer;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategies;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.*;
import org.apache.tinkerpop.gremlin.structure.Transaction;
import org.apache.tinkerpop.gremlin.structure.io.Io;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.structure.service.ServiceRegistry;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.apache.tinkerpop.gremlin.structure.util.ElementHelper;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.codehaus.groovy.control.customizers.CompilationCustomizer;
import org.codehaus.groovy.control.customizers.SecureASTCustomizer;

import java.io.Closeable;
import java.io.File;
import java.util.*;
import java.util.function.UnaryOperator;
import java.util.logging.Level;

/**
 * Created by Enrico Risa on 30/07/2018.
 */

@Graph.OptIn(Graph.OptIn.SUITE_STRUCTURE_STANDARD)
@Graph.OptIn(Graph.OptIn.SUITE_STRUCTURE_INTEGRATE)
@Graph.OptIn(Graph.OptIn.SUITE_PROCESS_STANDARD)
@Graph.OptIn(Graph.OptIn.SUITE_PROCESS_COMPUTER)
@Graph.OptIn("com.arcadedb.gremlin.process.DebugProcessSuite")
@Graph.OptIn("com.arcadedb.gremlin.structure.DebugStructureSuite")
public class ArcadeGraph implements Graph, Closeable {

  public static final  String CONFIG_DIRECTORY    = "gremlin.arcadedb.directory";
  // TinkerPop's default, used only when neither the client setting nor the server names the Gremlin port
  private static final int    GREMLIN_SERVER_PORT = 8182;

  //private final   ArcadeVariableFeatures graphVariables = new ArcadeVariableFeatures();
  private final        ArcadeGraphTransaction      transaction;
  protected final      BasicDatabase               database;
  // SET ON THE FIRST ELEMENT REMOVED THROUGH THIS GRAPH, NEVER RESET (ISSUE #10196): SEE hasRemovedElements()
  private volatile     boolean                     elementsRemoved;
  private final        boolean                     sharedDatabase;
  protected final      BaseConfiguration           configuration  = new BaseConfiguration();
  private final static Iterator<Vertex>            EMPTY_VERTICES = Collections.emptyIterator();
  private final static Iterator<Edge>              EMPTY_EDGES    = Collections.emptyIterator();
  protected            Features                    features       = new ArcadeGraphFeatures();
  // NULL BUT FOR THE GRAPH AN IMPORT WRITES THROUGH: SEE openForImport()
  private final        UnaryOperator<Object>       importedValue;
  private              GremlinLangScriptEngine     gremlinJavaEngine;
  private              GremlinGroovyScriptEngine   gremlinGroovyEngine;
  private              ServiceRegistry             serviceRegistry;
  private volatile     GraphTraversalSource        traversal;
  private volatile     GraphTraversalSource        statementTraversal;
  private volatile     Cluster                     cluster;
  private volatile     boolean                     closed;
  private              ImportGremlinPlugin.Builder importPlugin;

  static {
    // ArcadeTraversalStrategies, NOT A PLAIN CLONE: IT KEEPS THE io() PERMISSION STRATEGY, THE ROW CAP OF THE USER'S
    // resultSetLimit, THE TIME LIMIT OF THE REGULAR EXPRESSIONS AND THE TERMINATE/TIME LIMIT CHECK OF THE LOOPS (WITH THE LIMIT ON
    // THEIR UNROLLING) AND THE LIMITS ON WHAT THE STEPS HOLD ON THE HEAP OUT OF THE CALLER'S REACH (withoutStrategies() IS A SOURCE
    // INSTRUCTION ANY REQUEST CAN CARRY)
    TraversalStrategies.GlobalCache.registerStrategies(ArcadeGraph.class,
        new ArcadeTraversalStrategies(TraversalStrategies.GlobalCache.getStrategies(Graph.class))//
            .addStrategies(//
                ArcadeIoRegistrationStrategy.instance(),//
                ArcadeResultSetLimitStrategy.instance(),//
                ArcadeRegexStrategy.instance(),//
                ArcadeLoopGuardStrategy.instance(),//
                ArcadeRepeatUnrollLimitStrategy.instance(),//
                ArcadeHeapLimitStrategy.instance(),//
                new ArcadeTraversalStrategy())//
    );
  }

  protected ArcadeGraph(final Configuration configuration) {
    this.configuration.copy(configuration);
    final String directory = this.configuration.getString(CONFIG_DIRECTORY);

    Database db = DatabaseFactory.getActiveDatabaseInstance(directory);
    if (db == null) {
      final DatabaseFactory factory = new DatabaseFactory(directory);
      if (!factory.exists())
        db = factory.create();
      else
        db = factory.open();
    }

    this.database = db;
    this.sharedDatabase = false;
    this.importedValue = null;

    this.transaction = new ArcadeGraphTransaction(this);
    init();
  }

  protected ArcadeGraph(final BasicDatabase database) {
    this(database, false);
  }

  protected ArcadeGraph(final BasicDatabase database, final boolean sharedDatabase) {
    this(database, sharedDatabase, new ArcadeGraphFeatures());
  }

  protected ArcadeGraph(final BasicDatabase database, final boolean sharedDatabase, final Features features) {
    this(database, sharedDatabase, features, null);
  }

  private ArcadeGraph(final BasicDatabase database, final boolean sharedDatabase, final Features features,
      final UnaryOperator<Object> importedValue) {
    this.database = database;
    this.sharedDatabase = sharedDatabase;
    this.features = features;
    this.importedValue = importedValue;
    this.transaction = new ArcadeGraphTransaction(this);
    init();
  }

  @Override
  public Features features() {
    return features;
  }

  public static ArcadeGraph open(final Configuration configuration) {
    if (null == configuration)
      throw Graph.Exceptions.argumentCanNotBeNull("configuration");
    if (!configuration.containsKey(CONFIG_DIRECTORY))
      throw new IllegalArgumentException("Arcade configuration requires that the %s be set".formatted(CONFIG_DIRECTORY));
    return new ArcadeGraph(configuration);
  }

  public static ArcadeGraph open(final String directory) {
    final Configuration config = new BaseConfiguration();
    config.setProperty(CONFIG_DIRECTORY, directory);
    return open(config);
  }

  public static ArcadeGraph open(final BasicDatabase database) {
    return new ArcadeGraph(database);
  }

  /**
   * Opens a graph that writes into the transaction the database's caller already holds and leaves it for the caller to
   * resolve (issue #9783). Its {@code features().graph().supportsTransactions()} answers {@code false}, which is what
   * TinkerPop's bulk readers ({@code GraphMLReader}, {@code GraphSONReader}) read before every {@code graph.tx().commit()}
   * they issue - per batch and at the end. A plain graph JOINS an active transaction (see
   * {@link ArcadeGraphTransaction#isOpen()}), so those commits would publish the caller's own pending work and leave them no
   * transaction to commit or roll back. The database's lifecycle is the caller's too: closing the graph does not close it.
   */
  public static ArcadeGraph openInCallerTransaction(final BasicDatabase database) {
    return new ArcadeGraph(database, true, new ArcadeGraphFeatures(false));
  }

  /**
   * Opens the graph one of TinkerPop's bulk readers writes an import through: {@link #open(BasicDatabase)}, or
   * {@link #openInCallerTransaction} when {@code inCallerTransaction} is set, that stores every property value the reader sets as
   * {@code importedValue} answers it (issue #15684). The reader hands a vertex or an edge the values it decoded from the file and
   * leaves no other place to turn one into what the export wrote it from, such as the embedded documents of a list. No other graph
   * has such a function, so a value set by a traversal is stored as it is given.
   *
   * @param importedValue the value to store for a value read from the file, or null to store it as it is
   */
  public static ArcadeGraph openForImport(final BasicDatabase database, final boolean inCallerTransaction,
      final UnaryOperator<Object> importedValue) {
    // AS open() AND openInCallerTransaction() BUILD THEIRS: A GRAPH IN ITS CALLER'S TRANSACTION DECLARES NO TRANSACTION SUPPORT AND
    // LEAVES THE DATABASE TO ITS CALLER ON close()
    return new ArcadeGraph(database, inCallerTransaction, new ArcadeGraphFeatures(!inCallerTransaction), importedValue);
  }

  /** The value a vertex or an edge of this graph stores for the property value {@code value} it was given. */
  Object storedValue(final Object value) {
    return importedValue == null ? value : importedValue.apply(value);
  }

  /**
   * Opens a graph backed by a database whose lifecycle is managed externally (e.g. by ArcadeDBServer).
   * Closing this graph will NOT close the underlying database, preventing unintended shutdown of a
   * shared server-managed database.
   */
  public static ArcadeGraph openShared(final BasicDatabase database) {
    return new ArcadeGraph(database, true);
  }


  public ArcadeGremlin gremlin(final String query) {
    return new ArcadeGremlin(this, query);
  }

  /**
   * Returns a Gremlin traversal. This traversal is executed outside the database's transaction if any.
   * <p>
   * The resolved traversal is cached for the lifetime of this instance. When the remote cluster topology is
   * unknown at the time of the first call (no leader and no replicas, e.g. mid-failover), the slower embedded
   * fallback is cached: callers that need to re-resolve the topology after a failover must recreate the
   * {@code ArcadeGraph} instance.
   * <p>
   * A pooled instance is reused rather than recreated, so one that first resolved its traversal during a failover
   * keeps the embedded fallback for the rest of the pool's life, even once the cluster is back. Recreating the pool
   * is what re-resolves it.
   */
  public GraphTraversalSource traversal() {
    GraphTraversalSource result = traversal;
    if (result == null) {
      // DOUBLE-CHECKED LOCKING, AS FOR THE SCRIPT ENGINES BELOW: TWO THREADS RACING HERE WOULD EACH BUILD THEIR OWN
      // DRIVER Cluster, AND THE LOSER'S WOULD BE ORPHANED WITH NOTHING LEFT HOLDING A REFERENCE TO CLOSE IT (#6822).
      synchronized (this) {
        if (closed)
          // A CALLER THAT REACHED THE MONITOR BEHIND close() WOULD OTHERWISE BUILD A Cluster AFTER THE CLEANUP THAT
          // WAS SUPPOSED TO RELEASE IT, WHICH IS THE #6822 LEAK AGAIN AND A TRAVERSAL OVER A CLOSED GRAPH.
          throw new IllegalStateException("Graph is closed");

        result = traversal;
        if (result == null)
          traversal = result = buildTraversal();
      }
    }
    return result;
  }

  /**
   * The traversal source a statement of the query engine is evaluated with: {@link #traversal()} of a local database, with the
   * strategy that keeps an {@code io().read()} from committing the transaction the statement runs in (issue #13162, see
   * {@link ArcadeIoRegistrationStrategy#forStatement()}). Cached as {@link #traversal()} is: building it sorts the strategies.
   */
  GraphTraversalSource statementTraversal() {
    GraphTraversalSource result = statementTraversal;
    if (result == null) {
      synchronized (this) {
        if (closed)
          throw new IllegalStateException("Graph is closed");

        result = statementTraversal;
        if (result == null)
          statementTraversal = result = new GraphTraversalSource(this,
              traversal().getStrategies().clone().addStrategies(ArcadeIoRegistrationStrategy.forStatement()));
      }
    }
    return result;
  }

  /**
   * Resolves the traversal source, going through the TinkerPop driver when the remote cluster topology is known and
   * falling back to the embedded implementation otherwise. A {@link RemoteDatabase} opened by https always uses the
   * embedded implementation, which works over the database's own https connection: there the writes of a traversal are
   * part of the graph's transaction and {@code tx().commit()} makes them durable. Always called under the lock held by
   * {@link #traversal()}.
   */
  private GraphTraversalSource buildTraversal() {
    if (!(database instanceof RemoteDatabase remoteDatabase))
      return Graph.super.traversal();

    // THE DRIVER'S CONNECTION IS NOT AN https ONE: A DATABASE OPENED BY https SENDS EVERYTHING THROUGH ITS OWN CONNECTION
    if (remoteDatabase.isHttps()) {
      LogManager.instance().log(this, Level.INFO,
          "Database '%s' is opened by https: traversals use the HTTP API and not the Gremlin Server", null, database.getName());
      return Graph.super.traversal();
    }

    // OUTSIDE THE try: A MISCONFIGURED PORT IS THE CALLER'S ERROR, NOT "GREMLIN NOT AVAILABLE ON THE SERVER"
    final int gremlinPort = resolveRemoteGremlinPort(remoteDatabase);

    try {
      final List<String> remoteAddresses = new ArrayList<>();

      final String leaderAddress = remoteDatabase.getLeaderAddress();
      if (leaderAddress != null)
        remoteAddresses.add(leaderAddress);
      remoteAddresses.addAll(remoteDatabase.getReplicaAddresses());

      if (remoteAddresses.isEmpty())
        // No leader and no replicas are known (e.g. non-HA server or mid-failover): fall back to the
        // slower remote implementation rather than building a cluster with no contact points.
        return Graph.super.traversal();

      final String[] hosts = new String[remoteAddresses.size()];
      for (int i = 0; i < remoteAddresses.size(); i++)
        hosts[i] = HostUtil.parseHostAddress(remoteAddresses.get(i), "" + gremlinPort)[0];

      final GraphBinaryMessageSerializerV1 serializer = new GraphBinaryMessageSerializerV1(
          new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()));

      // KEEP THE CLUSTER IN A FIELD: IT OWNS A NETTY EVENT-LOOP GROUP, A SCHEDULED EXECUTOR AND A CONNECTION POOL,
      // AND DriverRemoteConnection.using(Cluster, String) DOES NOT TAKE OWNERSHIP OF IT, SO ONLY close() CAN
      // RELEASE THOSE RESOURCES (ISSUE #6822).
      cluster = Cluster.build().enableSsl(false).addContactPoints(hosts).port(gremlinPort)
          .credentials(remoteDatabase.getUserName(), remoteDatabase.getUserPassword()).serializer(serializer).create();

      // Use database name as the traversal source alias (dynamically registered by ArcadeGraphManager)
      return AnonymousTraversalSource.traversal().withRemote(DriverRemoteConnection.using(cluster, database.getName()));
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "GremlinServer plugin not available on ArcadeDB server(s). Using slower remote implementation.");
      // THE EMBEDDED FALLBACK HAS NO USE FOR A CLUSTER BUILT BEFORE THE FAILURE: RELEASE IT INSTEAD OF LEAVING DEAD
      // STATE BEHIND UNTIL close().
      closeCluster();
      return Graph.super.traversal();
    }
  }

  /**
   * The port of the Gremlin Server the remote driver connects to (issue #8578): the client setting
   * {@link GlobalConfiguration#GREMLIN_CLIENT_PORT} when it is set, because only the client knows a port mapping the
   * server cannot see; else the port the server advertises for its Gremlin plugin; else TinkerPop's default. One port
   * for every contact point: the advertised value is the one of the node that answered, so Gremlin is assumed to listen
   * on the same port on every node of a cluster (set the client setting when it does not).
   */
  private static int resolveRemoteGremlinPort(final RemoteDatabase remoteDatabase) {
    final int configured = remoteDatabase.getClientConfiguration().getValueAsInteger(GlobalConfiguration.GREMLIN_CLIENT_PORT);
    if (configured < 0 || configured > 65535)
      throw new IllegalArgumentException(GlobalConfiguration.GREMLIN_CLIENT_PORT.getKey() + " must be a TCP port (1-65535), or 0 for unset, found "
          + configured);
    if (configured > 0)
      return configured;
    final int advertised = remoteDatabase.getAdvertisedPort("gremlin");
    if (advertised > 0)
      return advertised;
    // NEITHER SAID: A GREMLIN SERVER ON ANOTHER PORT IS THEN UNREACHABLE, AND THE FALLBACK TO THE EMBEDDED TRAVERSAL HIDES IT
    LogManager.instance().log(ArcadeGraph.class, Level.INFO,
        "No Gremlin port configured or advertised by the server: using the default %d", null, GREMLIN_SERVER_PORT);
    return GREMLIN_SERVER_PORT;
  }

  public ArcadeSQL sql(final String query) {
    return new ArcadeSQL(this, query);
  }

  @Override
  public ArcadeVertex addVertex(final String label) {
    return (ArcadeVertex) Graph.super.addVertex(label);
  }

  @Override
  public ArcadeVertex addVertex(final Object... keyValues) {
    ElementHelper.legalPropertyKeyValueArray(keyValues);
    if (ElementHelper.getIdValue(keyValues).isPresent())
      throw Vertex.Exceptions.userSuppliedIdsNotSupported();
    this.tx().readWrite();

    final String label = ElementHelper.getLabelValue(keyValues).orElse(Vertex.DEFAULT_LABEL);
    // A 'bucket:' LABEL NAMING A BUCKET THAT DOES NOT EXIST, OR THAT NO TYPE OWNS, IS REFUSED BY NAME (#10763)
    final String bucketName = ArcadeLabels.bucketName(label);
    final String typeName = ArcadeLabels.typeNameForWrite(database.getSchema(), label);

    // getOrCreate: two traversals adding the first vertex of a label concurrently both end with the type (issue #10145)
    if (!this.database.getSchema().existsType(typeName))
      this.database.getSchema().getOrCreateVertexType(typeName);
    else if (!(this.database.getSchema().getType(typeName) instanceof VertexType))
      throw new IllegalArgumentException("Type '" + typeName + "' is not a vertex");

    final MutableVertex modifiableVertex = this.database.newVertex(typeName);
    final ArcadeVertex vertex = new ArcadeVertex(this, modifiableVertex, keyValues);

    // After attachProperties in the constructor, the vertex's baseElement might be different from modifiableVertex
    // We need to save the actual baseElement, not the original modifiableVertex reference
    final MutableVertex vertexToSave = (MutableVertex) vertex.getBaseElement();

    // Always save the vertex to assign it an ID
    if (bucketName != null)
      vertexToSave.save(bucketName);
    else
      vertexToSave.save();
    return vertex;
  }

  @Override
  public <C extends GraphComputer> C compute(final Class<C> graphComputerClass) throws IllegalArgumentException {
    throw Graph.Exceptions.graphComputerNotSupported();
  }

  @Override
  public GraphComputer compute() throws IllegalArgumentException {
    throw Graph.Exceptions.graphComputerNotSupported();
  }

  @Override
  public Iterator<Vertex> vertices(final Object... vertexIds) {
    tx().readWrite();

    if (vertexIds.length == 0) {
      final Collection<? extends DocumentType> types = this.database.getSchema().getTypes();
      final Set<Bucket> buckets = new HashSet<>();
      for (final DocumentType t : types)
        if (t instanceof VertexType)
          buckets.addAll(t.getBuckets(true));

      if (buckets.isEmpty())
        return EMPTY_VERTICES;

      // BUILD THE QUERY
      final StringBuilder query = new StringBuilder("select from bucket:[");
      int i = 0;
      for (final Bucket b : buckets) {
        if (i > 0)
          query.append(", ");
        query.append(Identifier.quote(b.getName()));
        ++i;
      }
      query.append("]");

      final ResultSet resultset = this.database.query("sql", query.toString());
      final Iterator<Vertex> base = resultset.stream()
          .filter(a -> a.getIdentity().isEmpty() || database.existsRecord(a.getIdentity().get()))
          .map(result -> (Vertex) new ArcadeVertex(this, (com.arcadedb.graph.Vertex) (result.toElement())))
          .iterator();
      return closingIterator(base, resultset);
    }

    final List<Vertex> resultSet = new ArrayList<>(vertexIds.length);

    for (final Object o : vertexIds) {
      final RID rid;
      switch (o) {
        case RID iD -> rid = iD;
        case Vertex vertex -> {
          final Object objectId = vertex.id();
          if (objectId != null)
            rid = objectId instanceof RID rid1 ? rid1 : new RID(objectId.toString());
          else
            continue;
        }
        case String string -> rid = new RID(string);
        case null, default -> {
          continue;
        }
      }

      try {
        final Record r = database.lookupByRID(rid, true);
        if (r instanceof com.arcadedb.graph.Vertex vertex) {
          resultSet.add(new ArcadeVertex(this, vertex));
        }
      } catch (final RecordNotFoundException e) {
        // NP, IGNORE IT
      }
    }

    return resultSet.iterator();
  }

  @Override
  public Iterator<Edge> edges(final Object... edgeIds) {
    tx().readWrite();

    if (edgeIds.length == 0) {

      final Collection<? extends DocumentType> types = this.database.getSchema().getTypes();
      final Set<Bucket> buckets = new HashSet<>();
      for (final DocumentType t : types)
        if (t instanceof EdgeType)
          buckets.addAll(t.getBuckets(true));

      if (buckets.isEmpty()) {
        final CloseableIterator<Edge> lightweight = lightweightEdges();
        return lightweight != null ? lightweight : EMPTY_EDGES;
      }

      // BUILD THE QUERY
      final StringBuilder query = new StringBuilder("select from bucket:[");
      int i = 0;
      for (final Bucket b : buckets) {
        if (i > 0)
          query.append(", ");
        query.append(Identifier.quote(b.getName()));
        ++i;
      }
      query.append("]");

      final ResultSet resultSet = this.database.query("sql", query.toString());
      final Iterator<Edge> base = resultSet.stream()
          .filter(a -> a.getIdentity().isEmpty() || database.existsRecord(a.getIdentity().get()))
          .map(result -> (Edge) new ArcadeEdge(this, (com.arcadedb.graph.Edge) result.toElement()))
          .iterator();
      return concat(closingIterator(base, resultSet), lightweightEdges());

    }

    final List<Edge> resultSet = new ArrayList<>(edgeIds.length);

    for (final Object o : edgeIds) {
      final RID rid;
      switch (o) {
        case RID iD -> rid = iD;
        case Edge edge -> {
          final Object objectId = edge.id();
          if (objectId != null)
            rid = objectId instanceof RID rid1 ? rid1 : new RID(objectId.toString());
          else
            continue;
        }
        case String string -> rid = new RID(string);
        case null, default -> {
          continue;
        }
      }

      try {
        final Record r = database.lookupByRID(rid, true);
        if (r instanceof com.arcadedb.graph.Edge edge)
          resultSet.add(new ArcadeEdge(this, edge));
      } catch (final RecordNotFoundException e) {
        // NP, IGNORE IT
      }
    }

    return resultSet.iterator();
  }

  @Override
  public <I extends Io> I io(final Io.Builder<I> builder) {
    return (I) Graph.super.io(builder.onMapper(mb -> mb.addRegistry(new ArcadeIoRegistry(this.database))));
  }

  @Override
  public Transaction tx() {
    return transaction;
  }

  @Override
  public void close() {
    gremlinJavaEngine = null;
    if (gremlinGroovyEngine != null) {
      gremlinGroovyEngine.reset();
      gremlinGroovyEngine = null;
    }

    releaseTraversal();

    if (this.database != null) {
      if (sharedDatabase) {
        // THE DATABASE LIFECYCLE IS MANAGED EXTERNALLY, SO DO NOT CLOSE IT - AND ROLL BACK RATHER THAN GO THROUGH THE
        // CONFIGURED CLOSE BEHAVIOUR. CLOSING A SERVER-MANAGED GRAPH IS A TEARDOWN, NOT THE END OF A UNIT OF WORK:
        // SESSIONS COMMIT THROUGH ArcadeGraphManager, AND THIS GRAPH IS ONE LONG-LIVED INSTANCE SHARED BY ALL OF THEM
        // WITH NO BORROW BOUNDARY TO RESET ITS TRANSACTION. LETTING A COMMIT RUN HERE IS WHAT LEFT THE WAL
        // INCONSISTENT WHEN THE GREMLIN STOP THREAD RACED THE HA STATE MACHINE AT SHUTDOWN (ArcadeGraphSharedDatabaseIT).
        if (this.database.isTransactionActive())
          this.database.rollback();
        return;
      }

      RuntimeException failure = null;
      try {
        // END AN IN-FLIGHT UNIT OF WORK THROUGH THE TRANSACTION'S CONFIGURED CLOSE BEHAVIOUR, WHOSE DEFAULT IS
        // ROLLBACK: CLOSING A GRAPH IS NOT A COMMIT, SO WORK THAT NEVER REACHED commit() MUST NOT BECOME DURABLE
        // (ISSUE #6820). tx().close() ALSO CLEARS THE THREAD-LOCAL STATE OF AbstractThreadLocalTransaction.
        if (this.database.isTransactionActive())
          this.transaction.close();
      } catch (final RuntimeException e) {
        // A FAILED COMMIT-ON-CLOSE MUST NOT COST THE CALLER THE DATABASE HANDLE: HOLD IT UNTIL THE HANDLE IS GONE.
        failure = e;
      }

      try {
        this.database.close();
      } catch (final RuntimeException e) {
        if (failure == null)
          throw e;
        // THE COMMIT FAILURE IS THE ONE THE CALLER NEEDS TO SEE, SO CARRY THIS ONE ALONGSIDE RATHER THAN OVER IT.
        failure.addSuppressed(e);
      }

      if (failure != null)
        throw failure;
    }
  }

  /**
   * Drops the underlying database. Refused when the database lifecycle is managed externally - a pooled instance over
   * the factory's local database, or a server-managed one opened with {@link #openShared} - because other holders
   * still point at it and dropping it from one borrowed handle would delete it under all of them (issue #6821).
   */
  public void drop() {
    if (sharedDatabase)
      throw new UnsupportedOperationException(
          "Cannot drop a database whose lifecycle is managed externally (server-managed, or shared by a pool): drop it through its owner");

    gremlinJavaEngine = null;
    if (gremlinGroovyEngine != null) {
      gremlinGroovyEngine.reset();
      gremlinGroovyEngine = null;
    }

    releaseTraversal();

    if (this.database != null) {
      if (!this.database.isOpen())
        FileUtils.deleteRecursively(new File(this.database.getDatabasePath()));
      else {
        if (this.database.isTransactionActive())
          this.database.rollback();
        this.database.drop();
      }
    }
  }

  /**
   * Releases the cached traversal source and, when the traversal goes through the TinkerPop driver, the
   * {@link Cluster} built for it. The cluster owns a Netty event-loop group, a scheduled executor and a connection
   * pool: nothing else closes them, so leaving them behind leaked those per graph instance (issue #6822).
   * <p>
   * Takes the same monitor as {@link #traversal()}: without it a concurrent close could null and shut down the
   * cluster field between the two statements that build and then use it, handing a dead cluster to the remote
   * connection and leaving the one built after the close with nothing left to release it.
   */
  private synchronized void releaseTraversal() {
    // TERMINAL: BOTH CALLERS (close() AND drop()) END THE GRAPH, AND traversal() READS THIS UNDER THE SAME MONITOR.
    closed = true;

    if (traversal != null) {
      try {
        traversal.close();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error on closing the Gremlin traversal source", e);
      }
      traversal = null;
    }
    // BOUND TO NO CONNECTION: NOTHING TO CLOSE
    statementTraversal = null;

    closeCluster();
  }

  private void closeCluster() {
    if (cluster != null) {
      try {
        cluster.close();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error on closing the Gremlin driver cluster", e);
      }
      cluster = null;
    }
  }

  /**
   * Returns the TinkerPop driver {@link Cluster} backing {@link #traversal()}, or {@code null} when the traversal is
   * executed embedded. Visible for testing the cluster lifecycle.
   */
  Cluster getCluster() {
    return cluster;
  }

  @Override
  public Variables variables() {
    throw Graph.Exceptions.variablesNotSupported();
  }

  @Override
  public Configuration configuration() {
    return configuration;
  }

  /** Whether an element was ever removed through this graph: until then no element read asks the transaction (issue #10196). */
  boolean hasRemovedElements() {
    return elementsRemoved;
  }

  protected void deleteElement(final ArcadeElement element) {
    elementsRemoved = true;
    // A LIGHTWEIGHT EDGE HAS NO RECORD TO DELETE: IT IS REMOVED FROM THE TWO VERTICES THAT LIST IT (#9142)
    if (element.getBaseElement() instanceof LightEdge edge)
      edge.delete();
    else {
      // REMOVING AN ELEMENT THAT IS ALREADY GONE IS A NO-OP, AS IT IS IN TINKERGRAPH: A TRAVERSAL REACHES THE SAME ELEMENT MORE THAN ONCE
      // (out() from two vertices that share a neighbour, parallel edges, a self-loop, bothE() meeting every edge from both ends) AND
      // drop() REMOVES IT EACH TIME. A VERTEX DELETE ALSO TAKES ITS EDGES WITH IT, SO AN EDGE CAN BE GONE WITHOUT ITS OWN remove() (#9145)
      // A REMOTE DATABASE HAS NO LOCAL TRANSACTION TO ASK: THE SERVER APPLIES THE SAME RULE
      final RID rid = element.getBaseElement().getIdentity();
      if (rid != null && database instanceof DatabaseInternal internal && internal.getTransaction().isDeletedInTransaction(rid))
        return;
      database.deleteRecord(element.getBaseElement().getRecord());
    }
  }

  /** The LIGHTWEIGHT edges of the database, which no bucket holds (#9142). The scans open as the iterator is read. */
  private CloseableIterator<Edge> lightweightEdges() {
    if (!LightweightEdges.exist(database))
      return null;

    final CloseableIterator<com.arcadedb.graph.Edge> edges = LightweightEdges.all(database);
    return new CloseableIterator<>() {
      @Override
      public boolean hasNext() {
        return edges.hasNext();
      }

      @Override
      public Edge next() {
        return new ArcadeEdge(ArcadeGraph.this, edges.next());
      }

      @Override
      public void close() {
        edges.close();
      }
    };
  }

  private static <T> Iterator<T> concat(final CloseableIterator<T> first, final CloseableIterator<T> second) {
    if (second == null)
      return first;
    return new CloseableIterator<>() {
      @Override
      public boolean hasNext() {
        return first.hasNext() || second.hasNext();
      }

      @Override
      public T next() {
        return first.hasNext() ? first.next() : second.next();
      }

      @Override
      public void close() {
        first.close();
        second.close();
      }
    };
  }

  public BasicDatabase getDatabase() {
    return database;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final ArcadeGraph that = (ArcadeGraph) o;
    return Objects.equals(database, that.database);
  }

  @Override
  public int hashCode() {
    return Objects.hash(database);
  }

  @Override
  public String toString() {
    return StringFactory.graphString(this, database.getName());
  }

  /** How many neighbours an adjacency step walks between two checks of the statement's termination. */
  static final int TERMINATION_CHECK_INTERVAL = 4096;

  /**
   * Fails the traversal if the statement it runs for was terminated (issue #9689). The traversal's scans already check
   * through the SQL steps that feed {@code g.V()} and {@code g.E()}; this is for the work they do not see, the adjacency
   * steps ({@code out()}, {@code bothE()}, ...) and the iteration of the result, which a deep or repeated traversal
   * spends all its time in. Cooperative, like every other check: {@code Thread.interrupt()} would close the database
   * files of a thread caught doing I/O.
   */
  static void checkNotTerminated() {
    final RunningQuery runningQuery = RunningQuery.current();
    if (runningQuery != null)
      runningQuery.checkNotTerminated("the gremlin traversal");
  }

  public static com.arcadedb.graph.Vertex.DIRECTION mapDirection(final Direction direction) {
    return switch (direction) {
      case OUT -> com.arcadedb.graph.Vertex.DIRECTION.OUT;
      case IN -> com.arcadedb.graph.Vertex.DIRECTION.IN;
      case BOTH -> com.arcadedb.graph.Vertex.DIRECTION.BOTH;
    };
  }

  public GremlinLangScriptEngine getGremlinJavaEngine() {
    return gremlinJavaEngine;
  }

  public boolean isGremlinGroovyEngineUsed() {
    return gremlinGroovyEngine != null;
  }

  public GremlinGroovyScriptEngine getGremlinGroovyEngine() {
    if (gremlinGroovyEngine == null) {
      synchronized (this) {
        if (gremlinGroovyEngine == null) {
          // INITIALIZE GROOVY ENGINE (with attempted security restrictions - STILL VULNERABLE)
          LogManager.instance().log(this, Level.WARNING,
              """
              ===== CRITICAL SECURITY WARNING =====
              Initializing Groovy Gremlin engine which is VULNERABLE to Remote Code Execution (RCE) attacks.
              Despite security restrictions, authenticated users can execute arbitrary OS commands.
              DO NOT USE GROOVY ENGINE IN PRODUCTION OR WITH UNTRUSTED USERS.
              Use the secure Java engine (arcadedb.gremlin.engine=java) instead.
              ======================================\
              """);
          gremlinGroovyEngine = createSecureGroovyEngine(importPlugin);
          gremlinGroovyEngine.getFactory().setCustomizerManager(new DefaultGremlinScriptEngineManager());
        }
      }
    }
    return gremlinGroovyEngine;
  }

  @Override
  public ServiceRegistry getServiceRegistry() {
    return serviceRegistry;
  }

  public ArcadeVertex getVertexFromRecord(final Identifiable record) {
    return new ArcadeVertex(this, record.asVertex());
  }

  public ArcadeEdge getEdgeFromRecord(final Identifiable record) {
    return new ArcadeEdge(this, record.asEdge());
  }

  private void init() {
    // INITIALIZE CYPHER
    importPlugin = ImportGremlinPlugin.build();
    importPlugin.classImports(Math.class);
    importPlugin.methodImports(List.of("java.lang.Math#*"));

    // INITIALIZE JAVA ENGINE (secure by design)
    gremlinJavaEngine = new GremlinLangScriptEngine(importPlugin.create().getCustomizers().get());
    gremlinJavaEngine.getFactory().setCustomizerManager(new DefaultGremlinScriptEngineManager());

    serviceRegistry = new ArcadeServiceRegistry(this);
    serviceRegistry.registerService(new VectorNeighborsFactory(this));
  }

  /**
   * Creates a Groovy engine with ATTEMPTED security restrictions to prevent RCE attacks.
   * WARNING: Despite these restrictions, the Groovy engine remains VULNERABLE to RCE attacks.
   * SecureASTCustomizer has inherent limitations and cannot adequately sandbox Groovy scripts.
   * This method attempts to block dangerous classes like Runtime, ProcessBuilder, and File I/O,
   * but these restrictions can be bypassed. DO NOT RELY ON THIS FOR SECURITY.
   */
  private GremlinGroovyScriptEngine createSecureGroovyEngine(final ImportGremlinPlugin.Builder importPlugin) {
    // Create security customizer
    final SecureASTCustomizer secureCustomizer = new SecureASTCustomizer();

    // Enable indirect import checking (critical for security)
    secureCustomizer.setIndirectImportCheckEnabled(true);

    // Use whitelist approach for star imports (more secure than blacklist)
    // Only allow safe packages to be imported with *
    secureCustomizer.setStarImportsWhitelist(List.of());  // Block all star imports

    // Whitelist only safe specific imports (empty = allow none by default, rely on java.lang auto-import)
    secureCustomizer.setImportsWhitelist(List.of());

    // Use whitelist approach for receivers - ONLY allow safe classes for method calls
    // This is more secure than blacklist because it blocks everything except what's explicitly allowed
    secureCustomizer.setReceiversWhiteList(List.of(
        // Allow Gremlin/TinkerPop classes
        "org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource",
        "org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal",
        "org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__",
        "org.apache.tinkerpop.gremlin.structure.Vertex",
        "org.apache.tinkerpop.gremlin.structure.Edge",
        "org.apache.tinkerpop.gremlin.structure.Property",
        "org.apache.tinkerpop.gremlin.structure.VertexProperty",
        // Allow safe Java classes
        "java.lang.String",
        "java.lang.Integer",
        "java.lang.Long",
        "java.lang.Double",
        "java.lang.Float",
        "java.lang.Boolean",
        "java.lang.Number",
        "java.lang.Math",
        "java.util.List",
        "java.util.Map",
        "java.util.Set",
        "java.util.Collection",
        "java.util.Iterator",
        "java.util.stream.Stream",
        // Allow Groovy closures
        "groovy.lang.Closure"
    ));

    // Block dangerous class types from being used as constants/literals
    // This blocks code like: Runtime.getRuntime() or new File("/tmp/owned")
    final List<Class> blockedClasses = new ArrayList<>();
    try {
      blockedClasses.add(Runtime.class);
      blockedClasses.add(Class.forName("java.lang.ProcessBuilder"));
      blockedClasses.add(File.class);
      blockedClasses.add(Class.forName("java.lang.reflect.Method"));
      blockedClasses.add(Class.forName("java.lang.reflect.Field"));
      blockedClasses.add(Class.forName("java.lang.reflect.Constructor"));
      blockedClasses.add(ClassLoader.class);
      blockedClasses.add(Class.forName("java.net.URL"));
      blockedClasses.add(Class.forName("java.net.Socket"));
    } catch (ClassNotFoundException e) {
      // Class not available, skip
    }
    secureCustomizer.setConstantTypesClassesBlackList(blockedClasses);

    // Block all static imports for security
    secureCustomizer.setStaticStarImportsWhitelist(List.of());

    // Create a compilation customizer plugin that wraps the security customizer
    final Customizer securityCustomizer =
        new Customizer() {
          public CompilationCustomizer create() {
            return secureCustomizer;
          }
        };

    // Add security customizer to the plugin customizers
    final ImportGremlinPlugin securePlugin = importPlugin.create();
    final Customizer[] baseCustomizers = securePlugin.getCustomizers().get();
    final Customizer[] allCustomizers =
        new Customizer[baseCustomizers.length + 1];
    System.arraycopy(baseCustomizers, 0, allCustomizers, 0, baseCustomizers.length);
    allCustomizers[baseCustomizers.length] = securityCustomizer;

    // Return secured engine
    return new GremlinGroovyScriptEngine(allCustomizers);
  }

  /**
   * Wraps a delegate iterator so the backing {@link ResultSet} is closed either when the iterator
   * is fully drained OR when TinkerPop's traversal machinery closes the iterator early
   * (e.g. {@code g.V().limit(10)}, filtered traversals, or any short-circuited step). Implements
   * TinkerPop's {@link CloseableIterator} so {@code GraphStep.close()} -&gt;
   * {@code CloseableIterator.closeIterator()} can find it via {@code instanceof AutoCloseable}.
   * Plain {@code Iterator<T>} returns are silently skipped by that path, which would leak the
   * underlying execution plan on every bounded traversal (issue #4197 audit follow-up).
   */
  private static <T> CloseableIterator<T> closingIterator(final Iterator<T> delegate, final ResultSet resultSet) {
    return new CloseableIterator<T>() {
      private boolean closed = false;

      @Override
      public boolean hasNext() {
        if (closed)
          return false;
        if (delegate.hasNext())
          return true;
        close();
        return false;
      }

      @Override
      public T next() {
        return delegate.next();
      }

      @Override
      public void close() {
        if (closed)
          return;
        closed = true;
        resultSet.close();
      }
    };
  }
}

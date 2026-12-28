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
package com.arcadedb.server.gremlin;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.gremlin.ArcadeGraph;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.security.ServerSecurityUser;
import org.apache.tinkerpop.gremlin.groovy.engine.GremlinExecutor;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptChecker;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.GremlinScriptEngineManager;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalSource;
import org.apache.tinkerpop.gremlin.server.GraphManager;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.Transaction;
import org.apache.tinkerpop.gremlin.util.Tokens;
import org.apache.tinkerpop.gremlin.util.message.RequestMessage;

import javax.script.Bindings;
import javax.script.ScriptContext;
import javax.script.SimpleBindings;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Custom GraphManager for ArcadeDB that supports dynamic, on-demand registration
 * of databases as Gremlin graphs. When a client requests a graph/traversal source
 * by database name, this manager checks if the database exists in ArcadeDBServer
 * and automatically registers it.
 * <p>
 * This enables ArcadeDB's multi-database architecture to work seamlessly with
 * Gremlin Server without requiring static configuration of each database.
 */
public class ArcadeGraphManager implements GraphManager {

  /** The traversal source name that stands for the default database, see {@link #resolveDatabaseName(String)}. */
  private static final String DEFAULT_SOURCE   = Tokens.VAL_TRAVERSAL_SOURCE_ALIAS;
  /** The database the default source stands for when the server has one by this name. */
  private static final String DEFAULT_DATABASE = "graph";
  /** How many times a lookup follows an alias that moves to another database while it runs, which bounds the lookup. */
  private static final int    ALIAS_LOOKUP_RETRIES = 2;

  private static ArcadeDBServer serverInstance;

  // THE QUERY ADMISSION SLOT (ISSUE #9518) OF THE REQUEST THE CURRENT gremlinPool THREAD EVALUATES. TINKERPOP CALLS
  // beforeQueryStart, onQuerySuccess AND onQueryError ON THAT THREAD, AROUND THE EVALUATION
  private static final ThreadLocal<QueryAdmissionGate.Ticket> ADMISSION = new ThreadLocal<>();
  /** The registry entry of the request this thread evaluates (issue #9689). */
  private static final ThreadLocal<RunningQuery>              RUNNING   = new ThreadLocal<>();
  /** Who sent the request this thread evaluates, published by {@link GremlinPrincipalPropagatingExecutorService}. */
  private static final ThreadLocal<String>                    USER      = new ThreadLocal<>();

  // THE GLOBAL BINDINGS OF THE GREMLIN EXECUTOR, ONCE THE SERVER HAS BUILT THEM (#9147)
  private volatile    Bindings               scriptGlobals;
  private final Map<String, Graph>           graphs           = new ConcurrentHashMap<>();
  private final Map<String, TraversalSource> traversalSources = new ConcurrentHashMap<>();
  // Targets the 'g' alias has already been announced for, see announceAliasMappingLevel().
  private final Set<String>                  announcedAliasTargets = ConcurrentHashMap.newKeySet();
  private final Settings                     settings;

  public ArcadeGraphManager(final Settings settings) {
    this.settings = settings;
    // Settings can define pre-configured graphs, but we primarily use dynamic registration
    if (settings.graphs != null) {
      settings.graphs.forEach((name, path) ->
        // For pre-configured graphs, we'll create them on first access
        LogManager.instance().log(this, Level.INFO,
            "Graph '%s' configured in settings - will be created on first access", name));
    }
  }

  /**
   * Sets the ArcadeDBServer instance to be used for database lookups.
   * This must be called before the GraphManager is used.
   */
  public static void setServer(final ArcadeDBServer server) {
    serverInstance = server;
  }

  @Override
  public Set<String> getGraphNames() {
    return graphs.keySet();
  }

  @Override
  public Graph getGraph(final String graphName) {
    Graph graph = graphs.get(graphName);
    if (graph == null || isStale(graph)) {
      graph = getOrCreateArcadeGraph(graphName);
    }
    bindRequestPrincipal(graph);
    return graph;
  }

  /**
   * The request this thread runs reaches {@code graph}: its principal is bound on the graph's database, which may have been opened
   * after the request started (issue #11068), by this request or by another one. A no-op for a database already bound.
   */
  private static void bindRequestPrincipal(final Graph graph) {
    if (graph instanceof ArcadeGraph arcadeGraph && arcadeGraph.getDatabase() instanceof DatabaseInternal database)
      GremlinPrincipalPropagatingExecutorService.bindRequestPrincipal(database);
  }

  @Override
  public void putGraph(final String graphName, final Graph graph) {
    graphs.put(graphName, graph);
    syncScriptGlobal(graphName);
  }

  @Override
  public Set<String> getTraversalSourceNames() {
    // Return both registered traversal sources and available databases
    // This is needed because validateTraversalSourceAlias checks this set
    // before calling getTraversalSource. Open or not (issue #11068): a database closed for idleness, or not opened at
    // startup, is opened by getTraversalSource, and 'g' keeps naming the same database whichever databases are open now
    final Set<String> names = new HashSet<>(traversalSources.keySet());
    if (serverInstance != null) {
      names.addAll(serverInstance.getAvailableDatabaseNames());
      // Also include "g" alias for script-based queries
      if (!serverInstance.getAvailableDatabaseNames().isEmpty()) {
        names.add("g");
      }
    }
    return names;
  }

  /**
   * Resolves a Gremlin traversal-source alias to the actual ArcadeDB database name. The special alias
   * {@code "g"} maps to the default database ("graph" if present, otherwise the first available one),
   * mirroring {@link #getTraversalSource(String)}. Any other alias is the database name itself. This is
   * the single source of truth for alias resolution so the authorization gate
   * ({@code ArcadeGremlinAuthorizer}) and the graph lookup always agree on the target database.
   */
  public static String resolveDatabaseName(final String traversalSourceName) {
    if (DEFAULT_SOURCE.equals(traversalSourceName) && serverInstance != null) {
      // THE COMMON CASE, A DATABASE NAMED 'graph', IS ANSWERED WITHOUT BUILDING THE SET OF NAMES: THE SAME ANSWER, AS A NAME IS IN THAT SET
      // WHEN IT IS AVAILABLE
      if (serverInstance.isDatabaseAvailable(DEFAULT_DATABASE))
        return DEFAULT_DATABASE;
      final Set<String> dbNames = serverInstance.getAvailableDatabaseNames();
      if (!dbNames.isEmpty())
        return dbNames.iterator().next();
    }
    return traversalSourceName;
  }

  /**
   * The level the {@code 'g'} alias mapping is announced at: {@link Level#INFO} the first time this manager resolves
   * the alias onto {@code dbName}, {@link Level#FINE} for every later query that resolves onto the same database.
   * <p>
   * The mapping is a property of the deployment, not of the request: a driver whose {@code traversal_source} is left
   * at the gremlinpython default resolves it identically on every single query, so announcing it per query turned a
   * one-off "this is where 'g' points" note into an INFO line per query and flooded the server log (issue #7230).
   * The first occurrence is still the useful one - it is what tells an operator which database an unqualified
   * traversal reaches - so it keeps INFO rather than the DEBUG the report asked for, and only the repetitions are
   * demoted.
   * <p>
   * Keyed on the resolved database rather than latched once, so a mapping that later resolves ONTO A DIFFERENT
   * database - the default database was dropped, or a database sorting ahead of it was created - is announced again
   * instead of changing silently. The set is bounded by the number of databases the server hosts.
   */
  Level announceAliasMappingLevel(final String dbName) {
    return announcedAliasTargets.add(dbName) ? Level.INFO : Level.FINE;
  }

  @Override
  public TraversalSource getTraversalSource(final String traversalSourceName) {
    return getTraversalSource(traversalSourceName, resolveDatabaseName(traversalSourceName));
  }

  /**
   * The traversal source of {@code dbName}, the database {@code traversalSourceName} was resolved to. The source is the one
   * registered under the database, never an entry kept under the alias: the database an alias resolves to changes when a database
   * is created or dropped, and an entry kept under the alias would go on serving the database it first resolved to, while the
   * request is checked against the one it resolves to now. An alias that moves while the lookup runs is looked up again, so the
   * caller gets the source of the current database, and finds it in the executor's bindings under the alias.
   */
  TraversalSource getTraversalSource(final String traversalSourceName, final String dbName) {
    // THE DEFAULT SOURCE IS PUBLISHED BY EVERY LOOKUP OF IT, ALSO WHEN IT RESOLVES TO A DATABASE NAMED 'g' (ISSUE #15377): THAT IS NO
    // ALIAS MAPPING, BUT THE BINDING MAY HAVE BEEN TAKEN OUT WHILE 'g' STOOD FOR ANOTHER DATABASE, AND THE CACHED SOURCE OF THE
    // DATABASE 'g' IS RETURNED WITHOUT REGISTERING IT AGAIN
    final boolean defaultSource = DEFAULT_SOURCE.equals(traversalSourceName) && serverInstance != null;
    String target = dbName;
    for (int retries = 0; ; retries++) {
      if (!target.equals(traversalSourceName))
        LogManager.instance().log(this, announceAliasMappingLevel(target), "Mapping 'g' alias to database '%s'", target);

      final TraversalSource ts = getDatabaseTraversalSource(target);
      if (!defaultSource || publishAliasSource(traversalSourceName, target, ts) || retries == ALIAS_LOOKUP_RETRIES)
        return ts;

      target = resolveDatabaseName(traversalSourceName);
    }
  }

  /** The traversal source registered under {@code dbName}, built when there is none; {@code null} when there is no such database. */
  private TraversalSource getDatabaseTraversalSource(final String dbName) {
    // Return the cached traversal source only when the graph it wraps is still open. If the
    // underlying database was closed and reopened (see getOrCreateArcadeGraph) the cached source
    // targets a closed LocalDatabase and every traversal would fail with DatabaseIsClosedException,
    // so it must be rebuilt against the reopened database (issue #5307).
    TraversalSource ts = traversalSources.get(dbName);
    if (ts != null && !isStale(ts.getGraph()) && !isStale(graphs.get(dbName))) {
      bindRequestPrincipal(ts.getGraph());
      return ts;
    }

    // Try to (re)create from database
    final Graph graph = getOrCreateArcadeGraph(dbName);
    if (graph == null)
      return null;
    ts = graph.traversal();
    traversalSources.put(dbName, ts);
    syncScriptGlobal(dbName);
    bindRequestPrincipal(graph);
    return ts;
  }

  /**
   * Mirrors into the executor's own copy of the global bindings the source of {@code dbName}, the database {@code alias} was
   * resolved to, or takes the alias out of it when there is none: a lambda bytecode request reads its traversal source from that
   * copy, by the name the request gave, after asking this manager for it.
   *
   * @return {@code false} when {@code alias} resolves to another database by now: the copy is not left over {@code dbName}, and the
   * lookup is to be repeated
   */
  private boolean publishAliasSource(final String alias, final String dbName, final TraversalSource ts) {
    final Bindings copy = scriptGlobals;
    if (copy == null)
      return true;
    if (ts == null)
      copy.remove(alias);
    else if (copy.get(alias) == ts)
      return true;
    else
      copy.put(alias, ts);

    // THE DATABASE THIS LOOKUP RESOLVED TO MAY HAVE BEEN LEFT BEHIND BY A REGISTRATION THAT TOOK EFFECT BEFORE THE PUT AND DROPPED
    // WHAT WAS PUBLISHED THEN: CHECKED AGAIN, ONLY WHEN THE COPY CHANGES, SO IT ENDS UP MATCHING WHAT IS RESOLVED NOW
    if (dbName.equals(resolveDatabaseName(alias)))
      return true;
    dropMovedDefaultSource();
    return false;
  }

  @Override
  public void putTraversalSource(final String tsName, final TraversalSource ts) {
    traversalSources.put(tsName, ts);
    syncScriptGlobal(tsName);
  }

  @Override
  public TraversalSource removeTraversalSource(final String tsName) {
    final TraversalSource removed = traversalSources.remove(tsName);
    syncScriptGlobal(tsName);
    return removed;
  }

  @Override
  public Graph removeGraph(final String graphName) {
    final Graph graph = graphs.remove(graphName);
    traversalSources.remove(graphName);
    syncScriptGlobal(graphName);
    unpublishDefaultSource(graph);
    // A database that goes away takes its announcement with it, so should 'g' ever be resolved back onto a database
    // by this name again it is announced rather than mapped silently (issue #7230).
    announcedAliasTargets.remove(graphName);
    if (graph instanceof ArcadeGraph) {
      try {
        ((ArcadeGraph) graph).close();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING,
            "Error closing ArcadeGraph for '%s': %s", graphName, e.getMessage());
      }
    }
    return graph;
  }

  @Override
  public Bindings getAsBindings() {
    final Bindings bindings = new SimpleBindings();
    graphs.forEach(bindings::put);
    traversalSources.forEach(bindings::put);

    // Ensure 'g' is available for script-based queries: the source of the database it resolves to now
    if (serverInstance != null && !serverInstance.getAvailableDatabaseNames().isEmpty()) {
      final TraversalSource defaultSource = getTraversalSource(DEFAULT_SOURCE);
      if (defaultSource != null)
        bindings.put(DEFAULT_SOURCE, defaultSource);
    }
    return bindings;
  }

  /**
   * The value a script sees for a global name, read when the script runs (issue #9147): the traversal source registered under
   * the name, else the graph, with {@code g} registered on first use once a database exists. A graph or traversal source whose
   * database is no longer open is replaced, or dropped when the database is gone. {@code g} is the source of the database it
   * resolves to at the time of the lookup, see {@link #resolveDatabaseName(String)}; no allocation for any other name.
   */
  Object getScriptBinding(final String name) {
    TraversalSource ts;
    if (DEFAULT_SOURCE.equals(name) && serverInstance != null)
      // 'g' is the source of the database it resolves to now, not the one an earlier script found it resolving to
      ts = getTraversalSource(name, resolveDatabaseName(name));
    else {
      ts = traversalSources.get(name);
      if (ts != null && isStale(ts.getGraph()))
        ts = null;
    }
    if (ts != null) {
      bindRequestPrincipal(ts.getGraph());
      return ts;
    }

    final Graph graph = graphs.get(name);
    if (graph == null || isStale(graph))
      return null;
    bindRequestPrincipal(graph);
    return graph;
  }

  /** The names a script can see: every registered graph and traversal source, and {@code g} once a database exists. */
  Set<String> getScriptBindingNames() {
    final Set<String> names = new HashSet<>(graphs.keySet());
    names.addAll(traversalSources.keySet());
    if (getScriptBinding("g") != null)
      names.add("g");
    return names;
  }

  /** Mirrors the registration state of a name into the executor's own copy of the global bindings, which lambda bytecode requests read. */
  private void syncScriptGlobal(final String name) {
    final Bindings copy = scriptGlobals;
    if (copy == null)
      return;
    Object value = traversalSources.get(name);
    if (value == null)
      value = graphs.get(name);
    if (value != null)
      copy.put(name, value);
    else if (!DEFAULT_SOURCE.equals(name))
      // THE DEFAULT SOURCE IS NOT A REGISTRATION: IT IS PUBLISHED, AND TAKEN OUT, BY WHAT IT RESOLVES TO (publishAliasSource)
      copy.remove(name);
  }

  /**
   * A database was registered with the server, which may change the database {@code g} resolves to. The bindings of a script
   * request start as a copy of the executor's own global bindings, taken before the manager is asked for anything, and what they
   * hold for {@code g} wins over the live bindings of the script engine: {@code g} leaves that copy when it is over another
   * database than the one it resolves to now, and the live bindings then give the request the right one. What the registration
   * changes is read from the server, so {@code databaseName} is not needed to decide.
   */
  void onDatabaseRegistered(final String databaseName) {
    dropMovedDefaultSource();
  }

  /** Takes the default source out of the executor's own copy of the global bindings when it is over a database {@code g} no longer resolves to. */
  private void dropMovedDefaultSource() {
    final Bindings copy = scriptGlobals;
    if (copy != null && serverInstance != null && copy.get(DEFAULT_SOURCE) instanceof TraversalSource published
        && published.getGraph() instanceof ArcadeGraph arcadeGraph
        && !arcadeGraph.getDatabase().getName().equals(resolveDatabaseName(DEFAULT_SOURCE)))
      copy.remove(DEFAULT_SOURCE, published);
  }

  /** Takes the default source out of the executor's own copy of the global bindings when it is over {@code graph}, which is leaving. */
  private void unpublishDefaultSource(final Graph graph) {
    final Bindings copy = scriptGlobals;
    if (copy != null && copy.get(DEFAULT_SOURCE) instanceof TraversalSource published && published.getGraph() == graph)
      copy.remove(DEFAULT_SOURCE);
  }

  /**
   * Replaces the global bindings of the given script engines with {@link LiveScriptBindings}, so a script sees the databases
   * created after the server started (issue #9147). TinkerPop evaluates every script against a copy of {@link #getAsBindings()}
   * taken once, while the server starts, and that copy stays the executor's own: a lambda bytecode request still reads its
   * traversal source from it. It is kept current from here on, as graphs are registered and removed.
   */
  public void bindScriptEnginesLive(final GremlinExecutor executor, final Collection<String> engineNames) {
    final GremlinScriptEngineManager manager = executor.getScriptEngineManager();
    final Bindings base = manager.getBindings();
    final Bindings live = new LiveScriptBindings(base, this);
    scriptGlobals = base;
    for (final String name : getAsBindings().keySet())
      syncScriptGlobal(name);
    manager.setBindings(live);
    for (final String engineName : engineNames) {
      final GremlinScriptEngine engine = manager.getEngineByName(engineName);
      if (engine != null)
        engine.setBindings(live, ScriptContext.GLOBAL_SCOPE);
    }
  }

  @Override
  public void rollbackAll() {
    graphs.values().forEach(graph -> {
      if (graph.features().graph().supportsTransactions() && graph.tx().isOpen()) {
        graph.tx().rollback();
      }
    });
  }

  @Override
  public void rollback(final Set<String> graphSourceNamesToCloseTxOn) {
    closeTx(graphSourceNamesToCloseTxOn, Transaction.Status.ROLLBACK);
  }

  @Override
  public void commitAll() {
    graphs.values().forEach(graph -> {
      if (graph.features().graph().supportsTransactions() && graph.tx().isOpen()) {
        graph.tx().commit();
      }
    });
  }

  @Override
  public void commit(final Set<String> graphSourceNamesToCloseTxOn) {
    closeTx(graphSourceNamesToCloseTxOn, Transaction.Status.COMMIT);
  }

  @Override
  public Graph openGraph(final String graphName, final Function<String, Graph> supplier) {
    Graph graph = graphs.get(graphName);
    if (graph != null) {
      return graph;
    }

    // First try our dynamic creation
    graph = getOrCreateArcadeGraph(graphName);
    if (graph != null) {
      return graph;
    }

    // Fall back to supplier if provided
    if (supplier != null) {
      graph = supplier.apply(graphName);
      if (graph != null) {
        graphs.put(graphName, graph);
      }
    }
    return graph;
  }

  /**
   * Creates or retrieves an ArcadeGraph for the given database name.
   */
  private synchronized Graph getOrCreateArcadeGraph(final String databaseName) {
    if (serverInstance == null) {
      LogManager.instance().log(this, Level.WARNING,
          "ArcadeDBServer not set in ArcadeGraphManager. Cannot dynamically register database '%s'", databaseName);
      return null;
    }

    // Check if already created
    Graph graph = graphs.get(databaseName);
    if (graph != null) {
      if (!isStale(graph))
        return graph;

      // The cached ArcadeGraph wraps a ServerDatabase whose LocalDatabase has been closed and
      // reopened by ArcadeDBServer.getDatabase() (which swaps in a brand new ServerDatabase). Evict
      // the stale wrapper - along with any traversal source derived from it - so it is rebuilt below
      // against the reopened database instead of failing forever with DatabaseIsClosedException.
      LogManager.instance().log(this, Level.INFO,
          "Evicting stale Gremlin graph for database '%s' after its underlying database was reopened", databaseName);
      evictGraph(databaseName, graph);
    }

    // Check if database exists, open or not (issue #11068): one closed for idleness, or not opened at startup, is opened below
    if (!serverInstance.isDatabaseAvailable(databaseName)) {
      LogManager.instance().log(this, Level.FINE,
          "Database '%s' does not exist in ArcadeDBServer", databaseName);
      return null;
    }

    try {
      // Create ArcadeGraph wrapper for the database.
      // Use openShared so that ArcadeGraph.close() does not close the server-managed database.
      // The graph a Gremlin client names is resolved for the client, like every other protocol (issue #10802): a name an operator
      // has taken away (a 'close database', a restore in progress) is not opened for it
      final ArcadeGraph arcadeGraph = ArcadeGraph.openShared(serverInstance.getDatabaseForClient(databaseName));
      graphs.put(databaseName, arcadeGraph);
      traversalSources.put(databaseName, arcadeGraph.traversal());
      syncScriptGlobal(databaseName);

      LogManager.instance().log(this, Level.INFO,
          "Dynamically registered database '%s' as Gremlin graph", databaseName);

      return arcadeGraph;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Failed to create ArcadeGraph for database '%s': %s", databaseName, e.getMessage());
      return null;
    }
  }

  /**
   * The server deregistered {@code databaseName} - closed for idleness, by {@code close database}, dropped (issue #11068): its
   * graph and every traversal source over it, the {@code g} alias included, leave the manager AND the executor's own copy of the
   * global bindings. That copy is what a script request's bindings are built from, ahead of the live ones, so a traversal source
   * left in it over the closed instance answered every later script with the closed database's error instead of letting the
   * live bindings open the database again. The database itself is not touched: a graph a client names next is built again on
   * whatever instance the server then opens. Only a stale graph is evicted: the callback can arrive after the database was
   * opened again, and the graph built on the new instance then stays.
   */
  void onDatabaseUnregistered(final String databaseName) {
    final Graph graph = graphs.get(databaseName);
    if (graph != null && isStale(graph))
      evictGraph(databaseName, graph);
    dropMovedDefaultSource();
  }

  /** Removes {@code graph}, registered under {@code databaseName}, and the traversal sources over it, from here and from the executor's bindings. */
  private void evictGraph(final String databaseName, final Graph graph) {
    graphs.remove(databaseName, graph);
    final Set<String> evicted = new HashSet<>();
    traversalSources.entrySet().removeIf(e -> {
      if (e.getValue().getGraph() != graph)
        return false;
      evicted.add(e.getKey());
      return true;
    });
    syncScriptGlobal(databaseName);
    evicted.forEach(this::syncScriptGlobal);
    unpublishDefaultSource(graph);
  }

  /**
   * A cached {@link ArcadeGraph} is stale when the database it wraps is no longer open. This happens
   * when {@code ArcadeDBServer.getDatabase()} closes and reopens the underlying {@code LocalDatabase}
   * (e.g. triggered by concurrent DDL) and swaps in a fresh {@code ServerDatabase}: the {@code ArcadeGraph}
   * still references the old, now-closed instance. See issue #5307.
   */
  private static boolean isStale(final Graph graph) {
    return graph instanceof ArcadeGraph && !((ArcadeGraph) graph).getDatabase().isOpen();
  }

  private void closeTx(final Set<String> graphSourceNamesToCloseTxOn, final Transaction.Status status) {
    graphSourceNamesToCloseTxOn.forEach(name -> {
      final Graph graph = graphs.get(name);
      if (graph != null && graph.features().graph().supportsTransactions() && graph.tx().isOpen()) {
        if (status == Transaction.Status.COMMIT) {
          graph.tx().commit();
        } else {
          graph.tx().rollback();
        }
      }
    });
  }

  /**
   * Waits for the query admission gate (issue #9518) before a script or a traversal is evaluated, like the requests of
   * every other protocol. Called by Gremlin Server on the thread that then evaluates the request, inside the error handling
   * that answers the client: a refused request is answered with the refusal, nothing of it having run. A slot left by a
   * request whose end was not reported is given back first, so it cannot be mistaken for the slot of an enclosing query.
   * A request that asks for a longer evaluation than the server's {@code evaluationTimeout} is held to the server value
   * ({@link GremlinEvaluationDeadline}).
   */
  @Override
  public void beforeQueryStart(final RequestMessage msg) {
    releaseAdmission();
    final long timeout = timeoutToEnforce(msg);
    final boolean bytecode = msg.getArgs().get(Tokens.ARGS_GREMLIN) instanceof Bytecode;
    // A REQUEST THAT ALREADY WAITED LONGER THAN THAT TAKES NO ADMISSION SLOT
    if (timeout > 0 && GremlinEvaluationDeadline.isExpired(timeout)) {
      GremlinEvaluationDeadline.arm(timeout, bytecode);
      return;
    }
    ADMISSION.set(QueryAdmissionGate.getInstance().admit());
    // Once admitted, listed by "list queries" / SHOW TRANSACTIONS and stopped by a terminate (issue #9689): the traversal's
    // scans and its adjacency steps check the entry. The script or bytecode is described only if somebody lists it
    final ArcadeDBServer server = serverInstance;
    if (server != null) {
      // The connection, carried to this thread with the user (issue #9962): published by the channelizer's own handler, or, with
      // any other channelizer, by the authorizer from the connection's authenticated user (issue #10105). A session never gets
      // here: the authorizer refuses it, as its pool is not the one that binds the principal (GHSA-c287-v325-j5jx). None only
      // for a request that carries no authenticated user of this server's, which authentication being required rules out
      final RunningQuery.Client client = GremlinAuthContext.getClient();
      final RunningQuery runningQuery = server.getRunningQueries()
          .register(databaseOf(msg), USER.get(), "gremlin", null, null, client != null ? client : RunningQuery.Client.NONE);
      runningQuery.setStatement("gremlin", () -> String.valueOf(msg.getArgs().get(Tokens.ARGS_GREMLIN)));
      RUNNING.set(runningQuery);
    }
    // ARMED AFTER THE ADMISSION, WHOSE WAIT HAS A TIMEOUT OF ITS OWN AND COUNTS AGAINST THIS ONE
    if (timeout > 0)
      GremlinEvaluationDeadline.arm(timeout, bytecode);
  }

  /**
   * The server's {@code evaluationTimeout} when this request has to be held to it here, or 0 when it does not: the server sets
   * no timeout, the user is the server administrator, or the request asks for no more than the server value, which TinkerPop's
   * own timer then applies. The requested value is read the way TinkerPop reads it: a timeout in the text of a script wins over
   * the request argument.
   */
  private long timeoutToEnforce(final RequestMessage msg) {
    final long serverTimeout = settings.getEvaluationTimeout();
    if (serverTimeout <= 0)
      return 0;
    final String user = USER.get();
    if (user != null && ServerSecurityUser.isServerAdministrator(user))
      return 0;

    long requested = msg.getArgs().get(Tokens.ARGS_EVAL_TIMEOUT) instanceof Number argument ? argument.longValue() : serverTimeout;
    if (msg.getArgs().get(Tokens.ARGS_GREMLIN) instanceof String script)
      requested = GremlinScriptChecker.parse(script).getTimeout().orElse(requested);
    return requested <= 0 || requested > serverTimeout ? serverTimeout : 0;
  }

  /** The graph a request addresses: the target of its traversal-source alias, when it names one. */
  static String databaseOf(final RequestMessage msg) {
    if (msg.getArgs().get(Tokens.ARGS_ALIASES) instanceof Map<?, ?> aliases && !aliases.isEmpty()) {
      final Object target = aliases.values().iterator().next();
      return target != null ? resolveDatabaseName(target.toString()) : null;
    }
    return null;
  }

  /** Publishes, for the evaluation about to run on this thread, who sent the request; {@code null} clears it. */
  static void setRequestUser(final String user) {
    if (user != null)
      USER.set(user);
    else
      USER.remove();
  }

  @Override
  public void onQuerySuccess(final RequestMessage msg) {
    releaseAdmission();
  }

  @Override
  public void onQueryError(final RequestMessage msg, final Throwable error) {
    releaseAdmission();
  }

  /**
   * Gives back the admission slot the current thread holds for a Gremlin request, if any. Also called once the gremlinPool
   * task that evaluated a request ends, so a slot cannot outlive its request whatever path the evaluation took.
   */
  static void releaseAdmission() {
    // The deadline of the request ends with it, so it cannot reach the next request of the thread
    GremlinEvaluationDeadline.disarm();
    try {
      final QueryAdmissionGate.Ticket admission = ADMISSION.get();
      if (admission != null) {
        ADMISSION.remove();
        admission.close();
      }
    } finally {
      // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER (issue #9689)
      final RunningQuery runningQuery = RUNNING.get();
      if (runningQuery != null) {
        RUNNING.remove();
        runningQuery.close();
      }
    }
  }

  /**
   * Closes all dynamically created ArcadeGraph instances.
   */
  public void closeAll() {
    for (final Map.Entry<String, Graph> entry : graphs.entrySet()) {
      if (entry.getValue() instanceof ArcadeGraph) {
        try {
          ((ArcadeGraph) entry.getValue()).close();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.WARNING,
              "Error closing ArcadeGraph for '%s': %s", entry.getKey(), e.getMessage());
        }
      }
    }
    graphs.clear();
    traversalSources.clear();
    final Bindings copy = scriptGlobals;
    if (copy != null)
      copy.clear();
  }
}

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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.gremlin.ArcadeGraph;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.ServerPlugin;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.server.channel.WebSocketChannelizer;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

public class GremlinServerPlugin implements ServerPlugin {
  private static final long                 START_TIMEOUT_SECONDS      = 60;
  private static final String               CONFIG_GREMLIN_SERVER_YAML = "gremlin-server.yaml";
  private static final String               IO_REGISTRIES_KEY          = "ioRegistries";
  private static final String               ARCADE_IO_REGISTRY         = ArcadeIoRegistry.class.getName();

  // SERIALIZERS CONFIGURED WHEN NONE ARE DECLARED IN gremlin-server.yaml. THEY MIRROR THE SHIPPED CONFIGURATION SO THAT
  // ARCADEDB TYPES (VERTICES, EDGES AND RAW RIDs - SEE ISSUE #5309) ARE ALWAYS SERIALIZABLE, EVEN WITH DEFAULT SETTINGS.
  private static final String[]             DEFAULT_SERIALIZERS        = {
      "org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1",
      "org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV3",
      "org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV2" };
  private              ArcadeDBServer       server;
  private              ContextConfiguration configuration;
  private              GremlinServer        gremlinServer;
  private              ExecutorService      gremlinExecutorService;
  private volatile     int                  boundPort;
  // The configured channelizer when it cannot conceal engine error text, from the moment it is chosen until the Gremlin
  // Server built with it has stopped; null otherwise. A runtime switch to production mode is refused while it is set
  private volatile     String               nonConcealingChannelizer;

  @Override
  public void configure(final ArcadeDBServer arcadeDBServer, final ContextConfiguration configuration) {
    this.server = arcadeDBServer;
    this.configuration = configuration;
  }

  @Override
  public void startService() {
    // Set the server instance for dynamic database registration
    ArcadeGraphManager.setServer(server);

    Settings settings = null;
    // Issue #7415: read from the server configuration directory, which is not necessarily <root>/config.
    final File confFile = new File(server.getConfigPath(), CONFIG_GREMLIN_SERVER_YAML);
    if (confFile.exists()) {
      try (final FileInputStream is = new FileInputStream(confFile.getAbsolutePath())) {
        settings = ArcadeDBGremlinSettings.read(is);
      } catch (final Exception e) {
        LogManager.instance()
            .log(this, Level.INFO, "Error on loading Gremlin Server configuration file '%s'. Using default configuration", confFile);
      }
    } else
      LogManager.instance()
          .log(this, Level.INFO, "Cannot find Gremlin Server configuration file '%s'. Using default configuration", confFile);

    if (settings == null)
      // DEFAULT CONFIGURATION
      settings = new Settings();

    // Use ArcadeDB's custom GraphManager for dynamic database registration
    settings.graphManager = ArcadeGraphManager.class.getName();

    // A session processor named in the settings is dropped. The one TinkerPop loads by itself stays in its processor table,
    // and install() makes it serve the server administrator only (SessionRestrictingOpProcessor)
    if (settings.processors != null)
      settings.processors.removeIf(p -> p.className != null && p.className.toLowerCase(Locale.ENGLISH).contains("session"));
    SessionRestrictingOpProcessor.install();

    // OVERWRITE AUTHENTICATION USING THE SERVER SECURITY
    settings.authentication = new Settings.AuthenticationSettings();
    settings.authentication.authenticator = GremlinServerAuthenticator.class.getName();
    settings.authentication.config = new HashMap<>(1);
    settings.authentication.config.put("server", server);

    // ENFORCE PER-DATABASE AUTHORIZATION (canAccessToDatabase). Authentication alone validates the
    // credential; without this gate any valid credential could reach ANY database by naming it as the
    // traversal-source alias (GHSA-c287-v325-j5jx).
    settings.authorization = new Settings.AuthorizationSettings();
    settings.authorization.authorizer = ArcadeGremlinAuthorizer.class.getName();
    settings.authorization.config = new HashMap<>(1);
    settings.authorization.config.put("server", server);

    for (final String key : configuration.getContextKeys())
      if (key.startsWith("gremlin."))
        applyServerSetting(settings, key.substring("gremlin.".length()), configuration.getValue(key, null));

    // Production mode conceals the text of an engine failure on every surface (issues #9317, #9639)
    settings.channelizer = resolveChannelizer(settings.channelizer, server.isProductionMode());
    // Set before the server is built, so a switch to production mode is refused for as long as it could be serving with
    // this channelizer (issue #9749). The plugin starts before the HTTP listener, so no runtime switch races the read above
    nonConcealingChannelizer = ConcealingWebSocketChannelizer.class.getName().equals(settings.channelizer) ? null : settings.channelizer;

    // GremlinServer cannot report an OS-chosen port, so a configured 0 becomes a concrete free port here
    if (settings.port == 0)
      settings.port = findFreePort(settings.host);

    // Ensure databases referenced in the graphs section of gremlin-server.yaml are created/opened.
    // This restores the pre-2026.2.1 behaviour where a static `graphs:` entry in gremlin-server.yaml
    // would cause ArcadeGraph to create the database on first access (issue #3661).
    initPreConfiguredDatabases(settings);

    // GUARANTEE THAT ARCADEDB TYPES (VERTICES, EDGES AND RAW RIDs) CAN BE SERIALIZED REGARDLESS OF THE (POSSIBLY
    // ABSENT OR CUSTOM) gremlin-server.yaml, BY ENSURING ArcadeIoRegistry IS REGISTERED ON EVERY SERIALIZER (#5309).
    ensureArcadeIoRegistry(settings);

    // THE VARIABLES OF A gremlin-lang SCRIPT RESOLVE TO THE VALUES OF THE REQUEST: THE GRAPHS AND TRAVERSAL SOURCES REGISTERED UNDER A DATABASE NAME ARE NOT VALUES
    GremlinLangVariableResolverPlugin.registerIn(settings);

    // Supply the Gremlin execution pool ourselves so we can bind the authenticated principal into the
    // engine on the worker thread that actually runs each traversal (both bytecode and script paths use
    // this single pool). This is what makes ArcadeDB's per-user ACLs enforce for Gremlin (GHSA-c287).
    final int poolSize = settings.gremlinPool > 0 ? settings.gremlinPool : Runtime.getRuntime().availableProcessors();
    gremlinExecutorService = new GremlinPrincipalPropagatingExecutorService(newGremlinPool(poolSize, settings.maxWorkQueueSize),
        server);

    gremlinServer = new GremlinServer(settings, gremlinExecutorService);
    try {
      // start() only reports a failure of the bootstrap itself: the bind is asynchronous, and an address already in use
      // arrives as an exceptional completion of the returned future. Waiting on it makes a failed bind fail the start
      // like the Bolt, Postgres, Redis, MongoDB and HTTP listeners do, instead of leaving the plugin "started" and its
      // port advertised with nothing listening on it (issue #9319).
      within(gremlinServer::start);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      releaseAfterFailedStart();
      throw new ServerException("Interrupted while starting the GremlinServer plugin", e);
    } catch (final ExecutionException e) {
      releaseAfterFailedStart();
      final Throwable cause = e.getCause() != null ? e.getCause() : e;
      throw new ServerException("Error on starting GremlinServer plugin on " + settings.host + ":" + settings.port + ": "
          + cause.getMessage(), cause);
    } catch (final TimeoutException e) {
      releaseAfterFailedStart();
      throw new ServerException("The GremlinServer plugin did not finish starting on " + settings.host + ":" + settings.port
          + " within " + START_TIMEOUT_SECONDS + " seconds", e);
    } catch (final Exception e) {
      releaseAfterFailedStart();
      throw new ServerException("Error on starting GremlinServer plugin", e);
    }
    boundPort = settings.port;

    // SCRIPTS MUST SEE THE DATABASES CREATED AFTER THE START, NOT ONLY THE ONES THERE WHEN THE EXECUTOR WAS BUILT (#9147)
    if (gremlinServer.getServerGremlinExecutor().getGraphManager() instanceof ArcadeGraphManager arcadeGraphManager) {
      final Set<String> engineNames = new HashSet<>(Set.of("gremlin-groovy", "gremlin-lang"));
      if (settings.scriptEngines != null)
        engineNames.addAll(settings.scriptEngines.keySet());
      arcadeGraphManager.bindScriptEnginesLive(gremlinServer.getServerGremlinExecutor().getGremlinExecutor(), engineNames);
    }
  }

  /**
   * A database was registered: the one the traversal source {@code g} resolves to may now be another, and the manager lets go of
   * the {@code g} it handed to the executor's bindings, so the next request is given the one of the database it resolves to.
   */
  @Override
  public void onDatabaseRegistered(final String databaseName) {
    final GremlinServer server = gremlinServer;
    if (server != null && server.getServerGremlinExecutor() != null
        && server.getServerGremlinExecutor().getGraphManager() instanceof ArcadeGraphManager arcadeGraphManager)
      arcadeGraphManager.onDatabaseRegistered(databaseName);
  }

  /**
   * A database left the registry - closed for idleness (issue #11068), by {@code close database}, dropped: the graph manager lets
   * go of its graph and traversal sources, so the next script opens the database again instead of running on the closed instance.
   */
  @Override
  public void onDatabaseUnregistered(final String databaseName) {
    final GremlinServer server = gremlinServer;
    if (server != null && server.getServerGremlinExecutor() != null
        && server.getServerGremlinExecutor().getGraphManager() instanceof ArcadeGraphManager arcadeGraphManager)
      arcadeGraphManager.onDatabaseUnregistered(databaseName);
  }

  /**
   * The channelizer the Gremlin Server is built with. The default WebSocket channelizer (or none) becomes
   * {@link ConcealingWebSocketChannelizer}, which rewrites every server-failure answer in production mode.
   * <p>
   * A channelizer that is not a WebSocket one fails the start in every mode ({@link #requireWebSocketChannelizer}). A custom
   * subclass of {@link WebSocketChannelizer} answers with {@code Throwable.getMessage()}, which for a duplicated key is the
   * customer's stored key values: in production mode it fails the start, like an invalid {@code gremlin.*} setting does,
   * instead of serving that text under a setting that promises otherwise (issue #9639). Outside production mode it is used as
   * configured, with a WARNING that production mode will refuse it.
   */
  static String resolveChannelizer(final String configured, final boolean productionMode) {
    final String channelizer = configured != null ? configured.trim() : "";
    final String concealing = ConcealingWebSocketChannelizer.class.getName();
    if (channelizer.isEmpty() || channelizer.equals(WebSocketChannelizer.class.getName()) || channelizer.equals(concealing))
      return concealing;
    requireWebSocketChannelizer(channelizer);
    if (productionMode)
      throw new ServerException("Gremlin Server channelizer '" + channelizer + "' (selected by 'channelizer' in gremlin-server.yaml"
          + " or the 'gremlin.channelizer' setting) cannot conceal engine error messages, which 'arcadedb.server.mode=production'"
          + " requires: use the default channelizer (" + WebSocketChannelizer.class.getName() + ") or run the server in another mode");
    LogManager.instance().log(GremlinServerPlugin.class, Level.WARNING,
        "Gremlin Server channelizer '%s' does not conceal engine error messages: the server will refuse to start with it in production mode, and to switch to production mode while it runs",
        null, channelizer);
    return channelizer;
  }

  /**
   * The port of the Gremlin Server serves the WebSocket protocol only. The class is checked by what it extends rather than by
   * its name: {@link WebSocketChannelizer} or a subclass of it. TinkerPop's {@code HttpChannelizer}, {@code WsAndHttpChannelizer} and
   * {@code UnifiedChannelizer} (which answers HTTP requests through the same handler as the second one) are not, and neither is
   * a custom channelizer built from scratch, whose protocol cannot be told from its class. Gremlin over HTTP is served by the
   * HTTP server of ArcadeDB.
   */
  private static void requireWebSocketChannelizer(final String channelizer) {
    final Class<?> type;
    try {
      // From the class loader the Gremlin Server loads it with, and without initializing it
      type = Class.forName(channelizer, false, GremlinServer.class.getClassLoader());
    } catch (final ClassNotFoundException | LinkageError e) {
      throw new ServerException("Cannot load the Gremlin Server channelizer '" + channelizer
          + "' (selected by 'channelizer' in gremlin-server.yaml or the 'gremlin.channelizer' setting): " + e, e);
    }
    if (!WebSocketChannelizer.class.isAssignableFrom(type))
      throw new ServerException("Gremlin Server channelizer '" + channelizer + "' (selected by 'channelizer' in gremlin-server.yaml"
          + " or the 'gremlin.channelizer' setting) is not supported: the Gremlin Server serves WebSocket only. Remove the setting to use"
          + " the default channelizer (" + WebSocketChannelizer.class.getName() + "). To execute Gremlin over HTTP, use the HTTP API of the"
          + " server: POST /api/v1/command/{database} with \"language\": \"gremlin\"");
  }

  /**
   * A free port for a configured port of {@code 0}. GremlinServer never reports the port it bound when it was asked for
   * an OS-chosen one (and offers no public way to read it), so the port is chosen here, before the server is built, and
   * configured like any other: the advertised port is then the one the server listens on, and a port taken in the
   * meantime fails the start loudly like any other bind failure.
   */
  private static int findFreePort(final String host) {
    try (final ServerSocket probe = new ServerSocket(0, 1, host != null && !host.isBlank() ? InetAddress.getByName(host) : null)) {
      return probe.getLocalPort();
    } catch (final IOException e) {
      throw new ServerException("Cannot find a free port for the Gremlin Server on '" + host + "': " + e.getMessage(), e);
    }
  }

  /**
   * Runs a lifecycle operation of the Gremlin Server and waits for its future, the whole of it under one deadline: in
   * TinkerPop 3.8.2 {@code start()} and {@code stop()} run hooks and close processors before they return the future, so a
   * deadline applied only to the future never starts counting if the call itself blocks.
   */
  private static <T> T within(final Callable<CompletableFuture<T>> operation)
      throws InterruptedException, ExecutionException, TimeoutException {
    final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
      final Thread thread = new Thread(runnable, "arcadedb-gremlin-lifecycle");
      thread.setDaemon(true);
      return thread;
    });
    try {
      final Future<T> future = executor.submit(() -> operation.call().get());
      try {
        return future.get(START_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      } catch (final TimeoutException e) {
        future.cancel(true);
        throw e;
      } catch (final ExecutionException e) {
        // the operation's own failure arrives wrapped once by each future
        Throwable cause = e;
        while (cause instanceof ExecutionException && cause.getCause() != null)
          cause = cause.getCause();
        throw new ExecutionException(cause);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /** The failed start leaves nothing running: the half-started server and its executor are stopped here, not left to the caller. */
  private void releaseAfterFailedStart() {
    try {
      stopService();
    } catch (final Exception e) {
      // BEST EFFORT: THE START FAILURE IS WHAT THE CALLER MUST SEE
      LogManager.instance().log(this, Level.WARNING, "Error releasing the Gremlin Server after a failed start: %s", null,
          e.toString());
    }
  }

  /**
   * Refuses a runtime switch of {@code arcadedb.server.mode} to {@code production} while the Gremlin Server runs with a
   * channelizer that cannot conceal engine error text (issue #9749). The channelizer is fixed once the server listens, so
   * the switch would otherwise leave it answering with {@code Throwable.getMessage()} - stored duplicated-key values
   * included - under a setting every other surface honours per request. The start refuses the same combination
   * (issue #9639); the default channelizer conceals per message and accepts the switch.
   */
  @Override
  public void checkServerSettingChange(final GlobalConfiguration setting, final Object value) {
    final String channelizer = nonConcealingChannelizer;
    if (channelizer != null && setting == GlobalConfiguration.SERVER_MODE && "production".equals(value))
      throw new IllegalArgumentException("Cannot switch '" + GlobalConfiguration.SERVER_MODE.getKey()
          + "' to production while the Gremlin Server runs with channelizer '" + channelizer
          + "', which cannot conceal engine error messages: restart the server in production mode with the default channelizer ("
          + WebSocketChannelizer.class.getName() + ")");
  }

  /** Active only while the Gremlin Server is listening, so a plugin whose bind failed is not reported as started. */
  @Override
  public boolean isActive() {
    return boundPort > 0;
  }

  /**
   * The port the Gremlin Server listens on (issue #8578), so the remote {@code ArcadeGraph} reaches it wherever it was
   * configured instead of assuming TinkerPop's default.
   */
  @Override
  public Map<String, Integer> getAdvertisedPorts() {
    final int port = boundPort;
    return port > 0 ? Map.of("gremlin", port) : Map.of();
  }

  /**
   * Copies one {@code gremlin.*} server-configuration key onto the Gremlin Server settings. A name that is not a setting
   * is ignored, as the same keys are shared with other configuration. A value that cannot be converted to the setting's
   * type fails the start: a mistyped port or listener setting must not leave the server on the default, where it would
   * also be advertised to clients.
   */
  static void applyServerSetting(final Settings settings, final String name, final Object value) {
    final Field field;
    try {
      field = settings.getClass().getField(name);
    } catch (final NoSuchFieldException e) {
      // NOT A GREMLIN SERVER SETTING
      return;
    }
    try {
      field.set(settings, coerce(field.getType(), value));
    } catch (final IllegalAccessException | IllegalArgumentException e) {
      if (!isScalar(field.getType())) {
        // A TEXT VALUE FOR A LIST, MAP OR NESTED SETTING CANNOT BE EXPRESSED AS A FLAT KEY: IT WAS ALWAYS SKIPPED
        LogManager.instance().log(GremlinServerPlugin.class, Level.WARNING,
            "Ignoring the Gremlin Server setting 'gremlin.%s': a value of type %s cannot be set from a flat key", null, name,
            field.getType().getSimpleName());
        return;
      }
      throw new ServerException("Invalid Gremlin Server setting 'gremlin." + name + "' with value '" + value + "': " + e.getMessage(),
          e);
    }
  }

  private static boolean isScalar(final Class<?> type) {
    return type.isPrimitive() || Number.class.isAssignableFrom(type) || type == Boolean.class || type == String.class;
  }

  /**
   * A {@code gremlin.*} server setting reaches this plugin as text when it comes from a system property or the
   * command line, and {@link Field#set} refuses to store text into an {@code int} field: the setting was then dropped
   * without a trace and the server started on the default. Numbers and booleans are converted to the field's type.
   */
  private static Object coerce(final Class<?> fieldType, final Object value) {
    if (!(value instanceof String text))
      return value;
    if (fieldType == int.class || fieldType == Integer.class)
      return Integer.valueOf(text.trim());
    if (fieldType == long.class || fieldType == Long.class)
      return Long.valueOf(text.trim());
    if (fieldType == short.class || fieldType == Short.class)
      return Short.valueOf(text.trim());
    if (fieldType == double.class || fieldType == Double.class)
      return Double.valueOf(text.trim());
    if (fieldType == float.class || fieldType == Float.class)
      return Float.valueOf(text.trim());
    if (fieldType == boolean.class || fieldType == Boolean.class) {
      // Boolean.valueOf() turns "yes" or "1" into false without a word: only the two spellings are a boolean
      final String trimmed = text.trim();
      if (!"true".equalsIgnoreCase(trimmed) && !"false".equalsIgnoreCase(trimmed))
        throw new IllegalArgumentException("'" + text + "' is neither true nor false");
      return Boolean.valueOf(trimmed);
    }
    return value;
  }

  /**
   * The Gremlin execution pool: {@code poolSize} threads and a work queue of at most {@code maxWorkQueueSize} tasks, the
   * {@code maxWorkQueueSize} setting of the Gremlin Server. A task that finds every thread busy and the queue full is refused
   * with a {@link RejectedExecutionException}, which TinkerPop answers with its "too many requests" status instead of keeping
   * the request in memory. This is the pool TinkerPop builds itself when none is supplied, and the one this plugin replaces to
   * bind the principal, so the same bound applies.
   */
  static ThreadPoolExecutor newGremlinPool(final int poolSize, final int maxWorkQueueSize) {
    if (maxWorkQueueSize <= 0)
      throw new ServerException("Invalid Gremlin Server setting 'maxWorkQueueSize' with value '" + maxWorkQueueSize
          + "': it must be greater than zero");
    return new ThreadPoolExecutor(poolSize, poolSize, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(maxWorkQueueSize),
        newGremlinThreadFactory(), new ThreadPoolExecutor.AbortPolicy());
  }

  private static ThreadFactory newGremlinThreadFactory() {
    final AtomicInteger counter = new AtomicInteger();
    return runnable -> {
      final Thread thread = new Thread(runnable, "arcadedb-gremlin-exec-" + counter.incrementAndGet());
      thread.setDaemon(true);
      return thread;
    };
  }

  /**
   * Ensures that {@link ArcadeIoRegistry} is registered on every configured serializer so that ArcadeDB types
   * (vertices, edges and raw RIDs) round-trip correctly. When {@code gremlin-server.yaml} declares no serializers, the
   * shipped default set (GraphBinary v1, GraphSON v3, GraphSON v2) is installed; when it does, each entry is augmented
   * with the registry if missing. Without this, a traversal result carrying a raw RID (e.g. the value of a LINK
   * property) fails to be serialized with "Serializer for type com.arcadedb.database.DatabaseRID not found" (#5309).
   */
  private void ensureArcadeIoRegistry(final Settings settings) {
    if (settings.serializers == null || settings.serializers.isEmpty()) {
      final List<Settings.SerializerSettings> serializers = new ArrayList<>(DEFAULT_SERIALIZERS.length);
      for (final String className : DEFAULT_SERIALIZERS) {
        final Settings.SerializerSettings serializer = new Settings.SerializerSettings();
        serializer.className = className;
        serializer.config = new HashMap<>();
        addArcadeIoRegistry(serializer);
        serializers.add(serializer);
      }
      settings.serializers = serializers;
    } else {
      for (final Settings.SerializerSettings serializer : settings.serializers)
        addArcadeIoRegistry(serializer);
    }
  }

  @SuppressWarnings("unchecked")
  private void addArcadeIoRegistry(final Settings.SerializerSettings serializer) {
    if (serializer.config == null)
      serializer.config = new HashMap<>();

    final Object existing = serializer.config.get(IO_REGISTRIES_KEY);
    final List<Object> registries = existing instanceof List ? new ArrayList<>((List<Object>) existing) : new ArrayList<>();

    if (!registries.contains(ARCADE_IO_REGISTRY))
      registries.add(ARCADE_IO_REGISTRY);

    serializer.config.put(IO_REGISTRIES_KEY, registries);
  }

  /**
   * For every graph declared in the Gremlin settings' {@code graphs} section, reads the matching
   * {@code .properties} file, extracts {@value ArcadeGraph#CONFIG_DIRECTORY}, and makes sure the
   * database is registered with (and, if absent, created by) ArcadeDBServer before the Gremlin
   * server starts.
   */
  private void initPreConfiguredDatabases(final Settings settings) {
    if (settings.graphs == null || settings.graphs.isEmpty())
      return;

    for (final Map.Entry<String, String> entry : settings.graphs.entrySet()) {
      final String graphName = entry.getKey();
      final String propertiesPath = entry.getValue();

      try {
        final String resolvedPath = resolveConfigPath(server.getRootPath(), propertiesPath);
        final File propertiesFile = new File(resolvedPath);
        if (!propertiesFile.exists()) {
          LogManager.instance().log(this, Level.WARNING,
              "Gremlin graph '%s': properties file '%s' not found — skipping database init", graphName, resolvedPath);
          continue;
        }

        final Properties props = new Properties();
        try (final FileInputStream fis = new FileInputStream(propertiesFile)) {
          props.load(fis);
        }

        final String dbDirectory = props.getProperty(ArcadeGraph.CONFIG_DIRECTORY);
        if (dbDirectory == null) {
          LogManager.instance().log(this, Level.WARNING,
              "Gremlin graph '%s': property '%s' not found in '%s' — skipping database init",
              graphName, ArcadeGraph.CONFIG_DIRECTORY, resolvedPath);
          continue;
        }

        // Derive the database name from the last path component (e.g. "./databases/graph" → "graph")
        final String dbName = new File(dbDirectory.replaceAll("/+$", "")).getName();
        if (dbName.isEmpty()) {
          LogManager.instance().log(this, Level.WARNING,
              "Gremlin graph '%s': cannot derive database name from directory '%s' — skipping",
              graphName, dbDirectory);
          continue;
        }

        if (!server.existsDatabase(dbName)) {
          // createIfNotExists=true: creates the database if it doesn't exist yet
          server.getDatabase(dbName, true, true);
          LogManager.instance().log(this, Level.INFO,
              "Gremlin graph '%s': created/opened database '%s'", graphName, dbName);
        }
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Gremlin graph '%s': error initializing database", e, graphName);
      }
    }
  }

  private static String resolveConfigPath(final String rootPath, final String path) {
    final File f = new File(path);
    if (f.isAbsolute())
      return path;
    return new File(rootPath, path).getPath();
  }

  @Override
  public void stopService() {
    boundPort = 0;
    if (gremlinServer != null) {
      // Close all dynamically created ArcadeGraph instances
      final var graphManager = gremlinServer.getServerGremlinExecutor().getGraphManager();
      if (graphManager instanceof ArcadeGraphManager) {
        ((ArcadeGraphManager) graphManager).closeAll();
      }
      boolean stopped = false;
      try {
        // Bounded like the start: a server whose bind failed must not be able to hang the shutdown
        within(gremlinServer::stop);
        stopped = true;
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (final ExecutionException | TimeoutException e) {
        LogManager.instance().log(this, Level.SEVERE,
            "Error or timeout stopping the Gremlin Server, which may still be running and holding its port: %s", null,
            e.toString());
      }
      // A server that did not confirm its stop keeps its handle, so a later stopService() can try again
      if (stopped)
        gremlinServer = null;
    }
    // Only a server that confirmed its stop no longer serves with the channelizer
    if (gremlinServer == null)
      nonConcealingChannelizer = null;
    if (gremlinExecutorService != null) {
      gremlinExecutorService.shutdownNow();
      gremlinExecutorService = null;
    }
  }
}

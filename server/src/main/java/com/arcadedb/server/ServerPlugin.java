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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.PluginRoutes;

import java.util.Map;

import static com.arcadedb.server.ServerPlugin.PluginInstallationPriority.BEFORE_HTTP_ON;

public interface ServerPlugin {
  enum PluginInstallationPriority {BEFORE_HTTP_ON, AFTER_HTTP_ON, AFTER_DATABASES_OPEN}

  default String getName() {
    return this.getClass().getSimpleName();
  }

  default void configure(ArcadeDBServer arcadeDBServer, ContextConfiguration configuration) {
    // DEFAULT IMPLEMENTATION
  }

  void startService();

  default void stopService() {
    // DEFAULT IMPLEMENTATION
  }

  /**
   * Declares the plugin's HTTP routes, each with its method ({@code routes.post(path, handler)}). Any method a route does
   * not declare is answered {@code 405} with an {@code Allow} header before the plugin's handler runs (issues #10157,
   * #10296).
   */
  default void registerAPI(final HttpServer httpServer, final PluginRoutes routes) {
    // DEFAULT IMPLEMENTATION
  }

  default PluginInstallationPriority getInstallationPriority() {
    return BEFORE_HTTP_ON;
  }

  default boolean isActive() {
    return true;
  }

  /**
   * The network ports this plugin listens on for clients, by service name (e.g. {@code gremlin}), once it is started.
   * Published by {@code GET /api/v1/server?mode=cluster}, so a remote client that must reach the plugin's own listener
   * learns the port from the server instead of assuming the protocol's well-known default (issue #8578). Only ports a
   * client is expected to connect to belong here. Service names are unique across plugins: when two plugins advertise
   * the same name, the first one wins and the other is logged and ignored.
   *
   * @return the service name to bound port map, empty by default and while the plugin is not listening
   */
  default Map<String, Integer> getAdvertisedPorts() {
    return Map.of();
  }

  /**
   * Describes a thread this plugin accepts client connections on that has terminated while the plugin is still meant to
   * be listening, or {@code null} while every such thread is alive, and while the plugin is not started or stopped (issue
   * #12552). An {@code OutOfMemoryError} can end a listener thread and leave the rest of the server up, answering on its
   * other protocols, with nothing on its own port: the readiness probe reads this so such a node leaves the Service.
   */
  default String getListenerFailure() {
    return null;
  }

  /**
   * Invoked with every database this server creates, opens or is given, right before it enters the registry (issue #12592): what has to
   * be in place on the instance before any protocol writes to it is set here, where {@link #onDatabaseRegistered(String)} would leave a
   * window for a concurrent request. A database registered before the server starts is handed over during the start, right after the
   * plugins are discovered and before any listener is up.
   * <p>
   * Unlike that callback it is also delivered BEFORE {@link #configure}, for the databases opened at startup: an implementation reads
   * no state of the plugin. Called under the server's database lock: it only sets something on the instance, and never blocks, reads a
   * record or resolves a database. Any exception thrown here is logged and swallowed.
   *
   * @param database the instance, open and not reachable through the server yet
   */
  default void onDatabaseOpening(final DatabaseInternal database) {
    // DEFAULT IMPLEMENTATION
  }

  /**
   * Invoked right after a database entered the server registry: created at runtime, restored, imported, opened on
   * demand or re-registered by the HA snapshot installer. A plugin that keeps per-database state (a schedule, a
   * cache, a listener) uses this to pick up a database that did not exist when the plugin started.
   * <p>
   * Delivered only between {@link #configure} and {@link #stopService}: outside that window a plugin does not hold the
   * server it would have to reconcile against, and a plugin of the {@code AFTER_DATABASES_OPEN} priority is installed
   * long before the databases it will manage are opened (issue #6852). Everything that existed at
   * {@link #startService} time is the plugin's own job to pick up there.
   * <p>
   * Called on the thread that performed the registration, which may still hold the server's database lock, so the
   * implementation has to be short and non-blocking. The callback is dispatched after the registry mutation rather
   * than under its lock, so two concurrent mutations of the same name can deliver their callbacks in either order:
   * reconcile against the registry as it is now (see {@link ArcadeDBServer#existsDatabase}) instead of assuming the
   * event order. Any exception thrown here is logged and swallowed: a misbehaving plugin must not fail the operation
   * that created the database.
   *
   * @param databaseName name of the database that has just been registered
   */
  default void onDatabaseRegistered(final String databaseName) {
    // DEFAULT IMPLEMENTATION
  }

  /**
   * Invoked right after a database left the server registry: dropped, explicitly closed, or removed by the HA
   * apply/snapshot-install paths. A plugin that keeps per-database state must release it here, otherwise the state
   * outlives its database - a scheduled task, for instance, would keep firing against a name that is either gone or
   * that the operator explicitly closed (issue #6752).
   * <p>
   * Called on the thread that performed the removal, which may still hold the server's database lock, so the
   * implementation has to be short and non-blocking. The same out-of-order delivery caveat as
   * {@link #onDatabaseRegistered(String)} applies. Any exception thrown here is logged and swallowed: a misbehaving
   * plugin must not fail the drop/close.
   *
   * @param databaseName name of the database that has just been unregistered
   */
  default void onDatabaseUnregistered(final String databaseName) {
    // DEFAULT IMPLEMENTATION
  }

  /**
   * Invoked before an operator changes a declared server setting while the server runs ({@code set server setting}
   * over HTTP and gRPC, the {@code set_server_setting} MCP tool), with the value already parsed to the setting's type.
   * A plugin whose running state is incompatible with the new value refuses it by throwing
   * {@link IllegalArgumentException} with a message the operator can act on: nothing is stored, and every transport
   * answers the refusal as a rejected argument. The server re-types the exception as a {@link ServerSettingRefusedException}
   * (still an {@link IllegalArgumentException}) so a surface can tell a refusal from an error of the store; throwing that type
   * directly is equivalent.
   * <p>
   * This exists for a decision a plugin can only take at start: the Gremlin Server's channelizer is fixed once it
   * listens, so a runtime switch of {@code arcadedb.server.mode} to {@code production} would otherwise leave a
   * channelizer that cannot conceal engine error text serving it under a setting that promises otherwise (issue #9749).
   * <p>
   * Only those operator surfaces ask, and only for a DECLARED setting: a key that names no {@link GlobalConfiguration} is
   * stored without asking, and code embedding the server that writes its {@code ContextConfiguration} (or a
   * {@code GlobalConfiguration}) directly bypasses the hook. A new runtime writer of server settings has to store through
   * {@link ArcadeDBServer#storeOperatorSetting}, which asks the plugins, stores and records that an operator set the
   * setting (the support diagnostics report it as customised only then).
   * <p>
   * Called on the request thread, so the implementation has to be short and non-blocking.
   *
   * @param setting the setting about to change
   * @param value   its new value, coerced to the setting's type
   *
   * @throws IllegalArgumentException to refuse the change
   */
  default void checkServerSettingChange(final GlobalConfiguration setting, final Object value) {
    // DEFAULT IMPLEMENTATION: EVERY CHANGE IS ACCEPTED
  }

  /**
   * Whether this plugin activates on classpath presence alone, without an entry in {@code SERVER_PLUGINS}.
   * <p>
   * The default is {@code false}: a plugin is opt-in and a deployment names it explicitly. A plugin that is
   * part of the standard distribution and must keep answering after an upgrade returns {@code true} instead,
   * so excluding it from a custom build is the only thing that removes it. Owning the rule here rather than
   * in the plugin manager is what lets that manager stay ignorant of plugin identities.
   */
  default boolean isAutoDiscovered(final ContextConfiguration configuration) {
    return false;
  }
}

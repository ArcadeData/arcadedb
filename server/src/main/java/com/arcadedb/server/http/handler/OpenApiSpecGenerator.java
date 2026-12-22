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
package com.arcadedb.server.http.handler;

import com.arcadedb.Constants;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.IdempotencyCache;
import com.arcadedb.server.http.handler.openapi.AiApiSpec;
import com.arcadedb.server.http.handler.openapi.AuthApiSpec;
import com.arcadedb.server.http.handler.openapi.CoreApiSpec;
import com.arcadedb.server.http.handler.openapi.GrafanaApiSpec;
import com.arcadedb.server.http.handler.openapi.McpApiSpec;
import com.arcadedb.server.http.handler.openapi.OpenApiContributor;
import com.arcadedb.server.http.handler.openapi.PluginApiSpec;
import com.arcadedb.server.http.handler.openapi.PrometheusApiSpec;
import com.arcadedb.server.http.handler.openapi.SecurityAdminApiSpec;
import com.arcadedb.server.http.handler.openapi.SpecBuilders;
import com.arcadedb.server.http.handler.openapi.SupportApiSpec;
import com.arcadedb.server.http.handler.openapi.TimeSeriesApiSpec;
import com.arcadedb.server.http.handler.openapi.VectorApiSpec;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.Paths;
import io.swagger.v3.oas.models.headers.Header;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.parameters.Parameter;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import io.swagger.v3.oas.models.tags.Tag;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

/**
 * Generates the OpenAPI 3.0 specification for the ArcadeDB HTTP API. The document is assembled by
 * a fixed list of {@link OpenApiContributor}s, one per API domain: this class owns only the
 * document-level parts, so adding endpoints never grows it.
 * <p>
 * Security is declared once at the root as basicAuth or bearerAuth, because
 * {@code AbstractServerHttpHandler} accepts both on every authenticated route. Operations that
 * deviate override it themselves.
 */
public class OpenApiSpecGenerator {

  // Referenced from components.headers by every response (see declareRequestIdHeaderOnEveryResponse).
  private static final String REQUEST_ID_HEADER_COMPONENT = "RequestIdHeader";
  // Referenced by every POST operation that replays a retry (see declareRequestReplayOnPostOperations).
  private static final String REQUEST_ID_PARAM_COMPONENT  = "RequestIdParam";
  private static final String RETRY_AFTER_HEADER_COMPONENT = "RetryAfterHeader";
  private static final String IN_FLIGHT_DESCRIPTION        = """
      An identical request with the same '%s' is still executing. It was NOT executed again: retry it \
      later with the same id, after 'Retry-After' seconds, to receive the result of the execution in \
      progress. The body names RequestStillInFlightException.""".formatted(IdempotencyCache.HEADER_REQUEST_ID);
  // POST routes whose body never reaches the replay key, so an X-Request-Id gives them no replay protection: the
  // bulk-load route streams its body instead of buffering it (issue #7381). Its own description says so.
  private static final Set<String>  NOT_REPLAYED_POST_PATHS     = Set.of("/api/v1/batch/{database}");

  // A contributor absent from this list never reaches the served document: its paths and schemas
  // are silently omitted, with no compile error and no other signal. Order affects nothing but the
  // key order of the emitted paths object.
  private static final List<OpenApiContributor> CONTRIBUTORS = List.of(//
      new CoreApiSpec(), //
      new AuthApiSpec(), //
      new SecurityAdminApiSpec(), //
      new TimeSeriesApiSpec(), //
      new VectorApiSpec(), //
      new GrafanaApiSpec(), //
      new PrometheusApiSpec(), //
      new AiApiSpec(), //
      new McpApiSpec(), //
      new SupportApiSpec(), //
      new PluginApiSpec());

  /**
   * The contributors that assemble the served document, in registration order. Public so the sweeps over the contributors, in the
   * {@code openapi} package, range over this list rather than over a copy of it that can miss one.
   */
  public static List<OpenApiContributor> contributors() {
    return CONTRIBUTORS;
  }

  public OpenApiSpecGenerator(final HttpServer httpServer) {
  }

  public OpenAPI generateSpec() {
    final OpenAPI openAPI = new OpenAPI();
    openAPI.setOpenapi("3.0.3");
    openAPI.setInfo(createApiInfo());
    openAPI.setServers(createServers());
    openAPI.setTags(createTags());
    openAPI.setComponents(createComponents());
    openAPI.setPaths(new Paths());
    openAPI.setSecurity(List.of(//
        new SecurityRequirement().addList("basicAuth"), //
        new SecurityRequirement().addList("bearerAuth")));

    // Four registered routes are deliberately absent from this document.
    //
    // GET /api/v1/openapi.json serves this document. Describing its own retrieval gives a
    //   generated client no capability it does not already have by construction.
    // GET /api/v1/docs serves the Swagger UI page. It is HTML for a human, not an API operation.
    // /ws is a WebSocket upgrade. OpenAPI 3.0 cannot express a bidirectional stream under any
    //   encoding; AsyncAPI is the IDL that would, and adopting it is not in scope here. That is also
    //   why the duplex insert session of issue #7382 (start / chunk / commit / rollback) lives there
    //   rather than behind an HTTP route: its control frames need the client to react to what the
    //   server said and change what it sends next INSIDE the same session, which is the half of the
    //   gRPC InsertBidirectional shape a request/response exchange cannot carry. See
    //   com.arcadedb.server.http.ws.insert.WebSocketInsertProtocol for the frame reference.
    // / is the Studio static-content fallback, registered only outside production mode or when
    //   STUDIO_ENABLED is set. Assets, not an API.
    //
    // Adding a route to this list is a decision, not a shortcut: OpenApiSpecGenerationIT asserts
    // the exact operation inventory, so an accidental omission fails the build instead.
    for (final OpenApiContributor contributor : CONTRIBUTORS)
      contributor.contribute(openAPI);

    declareRequestReplayOnPostOperations(openAPI);
    declareRequestIdHeaderOnEveryResponse(openAPI);

    return openAPI;
  }

  /**
   * Every POST route that {@code AbstractServerHttpHandler} runs through the idempotency cache takes an optional
   * {@code X-Request-Id} that makes a retry safe to send verbatim, and can answer {@code 409} with
   * {@code Retry-After} while an identical request is still executing (issue #8324). Neither was in the document, so
   * a client generated from it knew of neither (issue #8344). Applied here, once, for the same reason as the response
   * header: it is a property of the handler base class, not of any one contributor's route.
   * <p>
   * An operation that already declares a 409 for another reason keeps it, with the in-flight case added to its
   * description.
   */
  private void declareRequestReplayOnPostOperations(final OpenAPI openAPI) {
    final Parameter requestIdRef = new Parameter().$ref("#/components/parameters/" + REQUEST_ID_PARAM_COMPONENT);
    final Header retryAfterRef = new Header().$ref("#/components/headers/" + RETRY_AFTER_HEADER_COMPONENT);
    for (final Map.Entry<String, PathItem> entry : openAPI.getPaths().entrySet()) {
      final Operation post = entry.getValue().getPost();
      if (post == null || NOT_REPLAYED_POST_PATHS.contains(entry.getKey()))
        continue;
      post.addParametersItem(requestIdRef);
      final ApiResponse existing = post.getResponses().get("409");
      if (existing == null)
        post.getResponses().addApiResponse("409",
            SpecBuilders.errorResponse(IN_FLIGHT_DESCRIPTION).addHeaderObject("Retry-After", retryAfterRef));
      // A 409 declared by $ref cannot take sibling keys in OpenAPI 3.0: it is left as is, loudly, since the operation
      // then does not document the in-flight case. No contributor declares one
      else if (existing.get$ref() != null)
        LogManager.instance().log(this, Level.WARNING,
            "OpenAPI: POST %s declares its 409 by $ref, so the in-flight retry answer is not documented on it", entry.getKey());
      else {
        existing.setDescription(existing.getDescription() + ". Also: " + IN_FLIGHT_DESCRIPTION);
        existing.addHeaderObject("Retry-After", retryAfterRef);
      }
    }
  }

  /**
   * {@code AbstractServerHttpHandler} sets {@code X-Request-Id} on every response it writes,
   * generating a value when the caller sent none, so a generated client needs it declared on every
   * response to see it exists (#6563). That makes it a document-level concern like the root security
   * declaration rather than something each contributor should remember to add per response, so it is
   * applied here, once, after every contributor has added its paths.
   * <p>
   * Skips a response declared as {@code $ref} to a shared component: per OpenAPI 3.0.x (the version
   * this document declares), sibling keys next to {@code $ref} are ignored by spec-compliant tooling,
   * so adding a header there would silently do nothing. No contributor declares a whole response by
   * {@code $ref} today, only inline objects, but the check keeps a future one from losing the header
   * with no test pointing at why.
   */
  private void declareRequestIdHeaderOnEveryResponse(final OpenAPI openAPI) {
    final Header headerRef = new Header().$ref("#/components/headers/" + REQUEST_ID_HEADER_COMPONENT);
    for (final PathItem pathItem : openAPI.getPaths().values())
      for (final Operation operation : pathItem.readOperations())
        for (final ApiResponse response : operation.getResponses().values())
          if (response.get$ref() == null)
            response.addHeaderObject(IdempotencyCache.HEADER_REQUEST_ID, headerRef);
  }

  private Info createApiInfo() {
    final Info info = new Info();
    info.setTitle("ArcadeDB HTTP API");
    info.setDescription(
        "Multi-Model DBMS HTTP API for Graph, Document, Key/Value, Search Engine, Time Series, and Vector Embedding operations");
    info.setVersion(Constants.getRawVersion());

    final Contact contact = new Contact();
    contact.setName("Arcade Data Ltd");
    contact.setEmail("info@arcadedata.com");
    contact.setUrl("https://arcadedb.com");
    info.setContact(contact);

    final License license = new License();
    license.setName("Apache 2.0");
    license.setUrl("https://www.apache.org/licenses/LICENSE-2.0");
    info.setLicense(license);

    return info;
  }

  private List<Server> createServers() {
    final Server server = new Server();
    server.setUrl("http://localhost:2480");
    server.setDescription("ArcadeDB Server");
    return List.of(server);
  }

  /**
   * The tag vocabulary is a public contract: client generators derive an API class per tag, so a
   * renamed or invented tag renames a generated class. Keep this list closed.
   */
  private List<Tag> createTags() {
    return List.of(//
        tag("Server", "Server information and administrative commands"), //
        tag("Health", "Liveness and readiness probes"), //
        tag("Database", "Database existence and enumeration"), //
        tag("Query", "Read-only query execution"), //
        tag("Command", "Data and schema modification"), //
        tag("Transaction", "Explicit transaction lifecycle"), //
        tag("Batch", "Streaming bulk ingestion"), //
        tag("Auth", "Session login, logout, and enumeration"), //
        tag("Security", "Users, groups, and API tokens"), //
        tag("Vector", "Vector, hybrid and full-text retrieval"), //
        tag("TimeSeries", "Time-series ingestion and querying"), //
        tag("Grafana", "Grafana data source endpoints"), //
        tag("Prometheus", "Prometheus remote read and write"), //
        tag("PromQL", "Prometheus-compatible query API"), //
        tag("AI", "AI assistant configuration and chat"), //
        tag("MCP", "Model Context Protocol endpoint and configuration"), //
        tag("Support", "Registration with the ArcadeData customer portal, redacted diagnostics bundles and support issues"), //
        tag("Cluster", "Raft high-availability cluster management"), //
        tag("Metrics", "Metrics scrape endpoints"));
  }

  private Tag tag(final String name, final String description) {
    final Tag tag = new Tag();
    tag.setName(name);
    tag.setDescription(description);
    return tag;
  }

  private Components createComponents() {
    final Components components = new Components();

    final SecurityScheme basicAuth = new SecurityScheme();
    basicAuth.setType(SecurityScheme.Type.HTTP);
    basicAuth.setScheme("basic");
    basicAuth.setDescription("Basic HTTP authentication with username and password");
    components.addSecuritySchemes("basicAuth", basicAuth);

    // One scheme covers both token kinds: an API token ('at-' prefix, minted at
    // POST /api/v1/server/api-tokens) and a session token ('AU-' prefix, minted at
    // POST /api/v1/login). OpenAPI cannot distinguish two http/bearer schemes, so the
    // distinction lives in the description.
    //
    // X-ArcadeDB-Cluster-Token is deliberately not declared. It is cluster-internal
    // peer-to-peer authentication paired with X-ArcadeDB-Forwarded-User, not a scheme a
    // client should ever present.
    final SecurityScheme bearerAuth = new SecurityScheme();
    bearerAuth.setType(SecurityScheme.Type.HTTP);
    bearerAuth.setScheme("bearer");
    bearerAuth.setDescription("""
        Token authentication. Accepts an API token prefixed 'at-', created at \
        POST /api/v1/server/api-tokens, or a session token prefixed 'AU-', returned by \
        POST /api/v1/login.""");
    components.addSecuritySchemes("bearerAuth", bearerAuth);

    components.addHeaders(REQUEST_ID_HEADER_COMPONENT, SpecBuilders.stringHeader("""
        Correlates this response with a server log line. Echoes the caller's own \
        '%s' request header when present; otherwise the server generates one. Set unconditionally \
        on every response.""".formatted(IdempotencyCache.HEADER_REQUEST_ID)));
    components.addHeaders(RETRY_AFTER_HEADER_COMPONENT, SpecBuilders.stringHeader("""
        Seconds to wait before retrying the request with the same '%s'.""".formatted(IdempotencyCache.HEADER_REQUEST_ID)));

    components.addParameters(REQUEST_ID_PARAM_COMPONENT, SpecBuilders.headerParam(IdempotencyCache.HEADER_REQUEST_ID, """
        Correlation id, echoed on the response and logged with the request. On this POST route it also makes a retry \
        safe to send verbatim: a successful (2xx) response is kept for up to the milliseconds set by the '%s' server \
        setting, keyed by this id together with the method, path, database and body and bound to the authenticated \
        user, and an identical retry is answered from it instead of executing again. The cache is also bounded by \
        entry count and total size, so under pressure a completed response can be evicted before its TTL, and a retry \
        then executes again. A failed request is not kept, so its retry executes afresh. While the first request is \
        still executing, an identical retry waits briefly for it and then answers 409 with Retry-After rather than \
        executing a second time. Not replayed: a request inside a client-managed transaction (it carries 'arcadedb- \
        session-id'), a request asking for an NDJSON stream, and a response larger than the bytes set by the '%s' \
        server setting. A restore or import asked for as an SSE stream is replayed as a one-event stream carrying its \
        'completed' event. Use a new id for every distinct request.""".formatted(
        GlobalConfiguration.HA_IDEMPOTENCY_CACHE_TTL_MS.getKey(), GlobalConfiguration.HA_IDEMPOTENCY_CACHE_MAX_BODY_BYTES.getKey()),
        false));

    return components;
  }
}

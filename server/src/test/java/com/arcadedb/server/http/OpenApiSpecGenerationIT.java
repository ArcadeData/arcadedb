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
package com.arcadedb.server.http;

import com.arcadedb.Constants;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;
import com.arcadedb.server.http.handler.OpenApiSpecGenerator;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.headers.Header;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.responses.ApiResponses;
import io.swagger.v3.oas.models.tags.Tag;
import io.swagger.v3.parser.OpenAPIV3Parser;
import io.swagger.v3.parser.core.models.ParseOptions;
import io.swagger.v3.parser.core.models.SwaggerParseResult;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Integration test for OpenAPI specification generation and validation.
 * This test follows TDD principles by testing the expected behavior before implementation.
 *
 * The test verifies that:
 * 1. An OpenAPI spec endpoint is available at /api/v1/openapi.json
 * 2. The spec includes all discovered HTTP endpoints
 * 3. The spec is valid OpenAPI 3.0+ format
 * 4. The spec includes proper request/response models
 *
 * Expected endpoints to be documented:
 * - GET /api/v1/server (server information)
 * - GET /api/v1/ready (readiness check)
 * - GET /api/v1/databases (list databases)
 * - GET /api/v1/exists/{database} (check database existence)
 * - GET /api/v1/query/{database}/{language}/{command} (query via GET)
 * - POST /api/v1/query/{database} (query via POST)
 * - POST /api/v1/command/{database} (execute command)
 * - POST /api/v1/begin/{database} (begin transaction)
 * - POST /api/v1/commit/{database} (commit transaction)
 * - POST /api/v1/rollback/{database} (rollback transaction)
 * - POST /api/v1/server (server commands)
 */
class OpenApiSpecGenerationIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  /**
   * Base URL of the server this test started, taken from the port it actually bound rather than from the bottom
   * of the configured range.
   * <p>
   * {@code SERVER_HTTP_INCOMING_PORT} defaults to the range 2480-2489, so the server takes the first free port
   * in it. Pinning 2480 in the URL therefore does not address "the test server": it addresses whatever holds
   * 2480, which on a developer machine running a local ArcadeDB is that other server. The requests then fail as
   * 403 / "Too many failed authentication attempts", or - worse for this test - succeed against a different
   * build and compare this branch's route inventory against someone else's specification.
   */
  private String baseUrl() {
    return "http://localhost:" + getServer(0).getHttpServer().getPort() + "/api/v1";
  }

  @Test
  void openApiSpecEndpointIsAccessible() throws Exception {
    // Test that the OpenAPI spec endpoint exists and returns valid JSON
    HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(baseUrl() + "/openapi.json"))
        .GET()
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();

    HttpResponse<String> response = client.send(request, BodyHandlers.ofString());

    assertThat(response.statusCode())
        .as("OpenAPI spec endpoint should be accessible")
        .isEqualTo(200);

    assertThat(response.headers().firstValue("Content-Type").orElse(""))
        .as("OpenAPI spec should return JSON content type")
        .contains("application/json");

    // Verify the response body is valid JSON
    JSONObject specJson = new JSONObject(response.body());
    assertThat(specJson)
        .as("OpenAPI spec should be valid JSON")
        .isNotNull();
  }

  @Test
  void openApiSpecIsValidOpenApi30Format() throws Exception {
    // Retrieve the OpenAPI spec
    String specContent = getOpenApiSpec();

    // Parse and validate the OpenAPI spec using the official parser
    OpenAPIV3Parser parser = new OpenAPIV3Parser();
    ParseOptions options = new ParseOptions();
    options.setResolve(true);
    options.setValidateExternalRefs(false);

    SwaggerParseResult result = parser.readContents(specContent, null, options);

    assertThat(result.getMessages())
        .as("OpenAPI spec should not have parsing errors: %s", result.getMessages())
        .isEmpty();

    OpenAPI openAPI = result.getOpenAPI();
    assertThat(openAPI)
        .as("OpenAPI spec should be parseable")
        .isNotNull();

    // Verify OpenAPI version
    assertThat(openAPI.getOpenapi())
        .as("OpenAPI spec should be version 3.0+")
        .startsWith("3.");

    // Verify basic info is present
    Info info = openAPI.getInfo();
    assertThat(info)
        .as("OpenAPI spec should have info section")
        .isNotNull();

    assertThat(info.getTitle())
        .as("OpenAPI spec should have a title")
        .isNotBlank();

    assertThat(info.getVersion())
        .as("OpenAPI spec should have a version")
        .isNotBlank();
  }

  @Test
  void openApiSpecIncludesAllExpectedEndpoints() throws Exception {
    // Retrieve and parse the OpenAPI spec
    String specContent = getOpenApiSpec();
    OpenAPI openAPI = new OpenAPIV3Parser().readContents(specContent).getOpenAPI();

    assertThat(openAPI)
        .as("OpenAPI spec should be parseable")
        .isNotNull();

    Map<String, PathItem> paths = openAPI.getPaths();
    assertThat(paths)
        .as("OpenAPI spec should have paths defined")
        .isNotNull()
        .isNotEmpty();

    // Define expected endpoints with their HTTP methods
    Set<String> expectedGetEndpoints = Set.of(
        "/api/v1/server",
        "/api/v1/ready",
        "/api/v1/health",
        "/api/v1/databases",
        "/api/v1/exists/{database}",
        "/api/v1/query/{database}/{language}/{command}"
    );

    Set<String> expectedPostEndpoints = Set.of(
        "/api/v1/query/{database}",
        "/api/v1/command/{database}",
        "/api/v1/begin/{database}",
        "/api/v1/commit/{database}",
        "/api/v1/rollback/{database}",
        "/api/v1/server"
    );

    // Verify all expected GET endpoints are documented
    for (String expectedPath : expectedGetEndpoints) {
      assertThat(paths)
          .as("OpenAPI spec should include GET endpoint: %s", expectedPath)
          .containsKey(expectedPath);

      PathItem pathItem = paths.get(expectedPath);
      assertThat(pathItem.getGet())
          .as("GET operation should be defined for path: %s", expectedPath)
          .isNotNull();
    }

    // Verify all expected POST endpoints are documented
    for (String expectedPath : expectedPostEndpoints) {
      assertThat(paths)
          .as("OpenAPI spec should include POST endpoint: %s", expectedPath)
          .containsKey(expectedPath);

      PathItem pathItem = paths.get(expectedPath);
      assertThat(pathItem.getPost())
          .as("POST operation should be defined for path: %s", expectedPath)
          .isNotNull();
    }
  }

  @Test
  void openApiSpecIncludesProperRequestResponseModels() throws Exception {
    // Retrieve and parse the OpenAPI spec
    String specContent = getOpenApiSpec();
    OpenAPI openAPI = new OpenAPIV3Parser().readContents(specContent).getOpenAPI();

    assertThat(openAPI)
        .as("OpenAPI spec should be parseable")
        .isNotNull();

    Map<String, PathItem> paths = openAPI.getPaths();

    // Verify that operations have proper responses defined
    for (Map.Entry<String, PathItem> pathEntry : paths.entrySet()) {
      String path = pathEntry.getKey();
      PathItem pathItem = pathEntry.getValue();

      // Check GET operations
      if (pathItem.getGet() != null) {
        Operation getOp = pathItem.getGet();
        assertThat(getOp.getResponses())
            .as("GET operation for %s should have responses defined", path)
            .isNotNull()
            .isNotEmpty();

        // Should at least have a success response (200 or 204)
        ApiResponses responses = getOp.getResponses();
        boolean hasSuccessResponse = responses.get("200") != null || responses.get("204") != null;
        assertThat(hasSuccessResponse)
            .as("GET operation for %s should have success response (200 or 204)", path)
            .isTrue();
      }

      // Check POST operations
      if (pathItem.getPost() != null) {
        Operation postOp = pathItem.getPost();
        assertThat(postOp.getResponses())
            .as("POST operation for %s should have responses defined", path)
            .isNotNull()
            .isNotEmpty();

        // Should at least have a success response (200, 201, or 204)
        ApiResponses responses = postOp.getResponses();
        boolean hasSuccessResponse = responses.get("200") != null || responses.get("201") != null
            || responses.get("204") != null;
        assertThat(hasSuccessResponse)
            .as("POST operation for %s should have success response (200, 201, or 204)", path)
            .isTrue();
      }
    }
  }

  @Test
  void openApiSpecIncludesSecurityInformation() throws Exception {
    // Retrieve and parse the OpenAPI spec
    String specContent = getOpenApiSpec();
    OpenAPI openAPI = new OpenAPIV3Parser().readContents(specContent).getOpenAPI();

    assertThat(openAPI)
        .as("OpenAPI spec should be parseable")
        .isNotNull();

    // Verify that security schemes are defined (since ArcadeDB uses Basic Auth)
    assertThat(openAPI.getComponents())
        .as("OpenAPI spec should have components section")
        .isNotNull();

    if (openAPI.getComponents().getSecuritySchemes() != null) {
      assertThat(openAPI.getComponents().getSecuritySchemes())
          .as("OpenAPI spec should define security schemes")
          .isNotEmpty();
    }
  }

  @Test
  void openApiSpecGeneratorClassExists() {
    // This test verifies that the OpenApiSpecGenerator class can be instantiated
    // The class requires an HttpServer instance which we get from the test server
    try {
      Class<?> generatorClass = Class.forName("com.arcadedb.server.http.handler.OpenApiSpecGenerator");
      assertThat(generatorClass)
          .as("OpenApiSpecGenerator class should exist")
          .isNotNull();

      // Get the HttpServer from the test server instance
      HttpServer httpServer = getServer(0).getHttpServer();
      assertThat(httpServer)
          .as("HttpServer should be available from test server")
          .isNotNull();

      // Instantiate the generator with the HttpServer dependency
      OpenApiSpecGenerator generator = new OpenApiSpecGenerator(httpServer);
      assertThat(generator)
          .as("OpenApiSpecGenerator should be instantiable with HttpServer")
          .isNotNull();

      // Verify it can generate a spec
      OpenAPI spec = generator.generateSpec();
      assertThat(spec)
          .as("OpenApiSpecGenerator should generate OpenAPI spec")
          .isNotNull();

    } catch (ClassNotFoundException e) {
      fail("OpenApiSpecGenerator class not found. Expected at: com.arcadedb.server.http.handler.OpenApiSpecGenerator");
    } catch (Exception e) {
      fail("Failed to instantiate OpenApiSpecGenerator: " + e.getMessage());
    }
  }

  @Test
  void rootSecurityDeclaresBasicAndBearer() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    assertThat(openAPI.getSecurity())
        .as("root security should offer basicAuth and bearerAuth as alternatives")
        .hasSize(2);
    assertThat(openAPI.getSecurity().stream().flatMap(r -> r.keySet().stream()).toList())
        .containsExactlyInAnyOrder("basicAuth", "bearerAuth");
  }

  @Test
  void specDeclaresTheRunningServerVersion() throws Exception {
    final String specContent = getOpenApiSpec();
    final SwaggerParseResult result = new OpenAPIV3Parser().readContents(specContent, null, new ParseOptions());
    final Info info = result.getOpenAPI().getInfo();

    assertThat(info.getVersion())
        .as("a generated client must record which server release produced its types, as the bare version")
        .isEqualTo(Constants.getRawVersion());

    assertThat(info.getVersion())
        .as("a build stamp is not a release identity; publish-contract.yml compares this to the bare tag")
        .doesNotContain(" (build ");

    assertThat(info.getVersion())
        .as("the placeholder must be gone, not merely coincidentally equal")
        .isNotEqualTo("1.0.0");
  }

  @Test
  void livenessAndReadinessAreDeclaredPublic() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    for (final String path : List.of("/api/v1/health", "/api/v1/ready")) {
      assertThat(openAPI.getPaths().get(path).getGet().getSecurity())
          .as("%s requires no authentication, so it must override root security with an empty list", path)
          .isNotNull()
          .isEmpty();
    }
  }

  @Test
  void apiTokenAuthenticatesAgainstTheDeclaredBearerScheme() throws Exception {
    // Mint a real API token through the documented endpoint.
    final HttpRequest createToken = HttpRequest.newBuilder()
        .uri(new URI(baseUrl() + "/server/api-tokens"))
        .header("Content-Type", "application/json")
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .POST(HttpRequest.BodyPublishers.ofString("{\"name\":\"openapi-bearer-test\"}"))
        .build();

    final HttpResponse<String> created = client.send(createToken, BodyHandlers.ofString());
    assertThat(created.statusCode())
        .as("token creation should succeed: %s", created.body())
        .isIn(200, 201);

    // PostApiTokenHandler wraps the token payload under a "result" object rather than
    // returning it at the top level.
    final String token = new JSONObject(created.body()).getJSONObject("result").getString("token");
    assertThat(token).startsWith("at-");

    // The server accepts it as a bearer token on an ordinary documented operation.
    final HttpRequest listDatabases = HttpRequest.newBuilder()
        .uri(new URI(baseUrl() + "/databases"))
        .GET()
        .setHeader("Authorization", "Bearer " + token)
        .build();

    final HttpResponse<String> listed = client.send(listDatabases, BodyHandlers.ofString());
    assertThat(listed.statusCode())
        .as("an 'at-' API token must authenticate as a bearer token: %s", listed.body())
        .isEqualTo(200);

    // And the spec says so: root security offers bearerAuth, and this operation does not override it.
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();
    assertThat(openAPI.getComponents().getSecuritySchemes().get("bearerAuth").getScheme())
        .isEqualTo("bearer");
    assertThat(openAPI.getPaths().get("/api/v1/databases").getGet().getSecurity())
        .as("listDatabases must inherit root security rather than override it")
        .isNull();
    assertThat(openAPI.getSecurity().stream().flatMap(r -> r.keySet().stream()).toList())
        .contains("bearerAuth");
  }

  /**
   * Every core/AI operation the specification must document, as "METHOD path" - everything
   * registered through {@code HttpServer.setupRoutes()}'s own {@code RoutingHandler}s. Verified
   * directly against the server's actual registered routes in
   * {@link #coreOperationsMatchTheServersActualRegisteredRoutes()} (issue #4896); this hand-written
   * list still backs the broader spec self-consistency check below it.
   */
  private static final List<String> EXPECTED_CORE_OPERATIONS = List.of(
      // Core
      "GET /api/v1/server", "POST /api/v1/server",
      "GET /api/v1/server/backups/{database}/{archive}", "DELETE /api/v1/server/backups/{database}/{archive}",
      "GET /api/v1/ready", "HEAD /api/v1/ready", "GET /api/v1/health", "HEAD /api/v1/health",
      "GET /api/v1/databases", "GET /api/v1/exists/{database}",
      "GET /api/v1/query/{database}/{language}/{command}", "POST /api/v1/query/{database}",
      "POST /api/v1/command/{database}", "POST /api/v1/batch/{database}",
      "GET /api/v1/progress/{database}",
      "POST /api/v1/begin/{database}", "POST /api/v1/commit/{database}",
      "POST /api/v1/rollback/{database}",
      // Vector, hybrid and full-text retrieval (issue #7306)
      "POST /api/v1/vector/{database}/search", "POST /api/v1/vector/{database}/hybrid",
      "POST /api/v1/vector/{database}/fulltext",
      // Auth
      "POST /api/v1/login", "POST /api/v1/logout", "GET /api/v1/sessions",
      "POST /api/v1/cluster/auth-session",
      // Security admin
      "GET /api/v1/server/users", "POST /api/v1/server/users",
      "PUT /api/v1/server/users", "DELETE /api/v1/server/users",
      "GET /api/v1/server/groups", "POST /api/v1/server/groups", "DELETE /api/v1/server/groups",
      "GET /api/v1/server/api-tokens", "POST /api/v1/server/api-tokens",
      "DELETE /api/v1/server/api-tokens",
      "GET /api/v1/server/security/export", "POST /api/v1/server/security/import",
      // Support (Studio "Support" tab)
      "GET /api/v1/server/support", "POST /api/v1/server/support/register", "DELETE /api/v1/server/support/register",
      "POST /api/v1/server/support/installation",
      "POST /api/v1/server/support/connect", "GET /api/v1/server/support/connect", "DELETE /api/v1/server/support/connect",
      "GET /api/v1/server/support/peers", "POST /api/v1/server/support/peer-query",
      "POST /api/v1/server/support/preview", "POST /api/v1/server/support/bundle",
      "GET /api/v1/server/support/issues", "POST /api/v1/server/support/issues",
      "GET /api/v1/server/support/issues/{number}", "PUT /api/v1/server/support/issues/{number}",
      "POST /api/v1/server/support/issues/{number}/comments", "POST /api/v1/server/support/issues/{number}/attachments",
      "POST /api/v1/server/support/issues/{number}/requests/{requestId}/response", "POST /api/v1/server/support/issues/{number}/responses",
      "POST /api/v1/server/support/screenshots", "DELETE /api/v1/server/support/screenshots/{id}",
      // Time-series
      "POST /api/v1/ts/{database}/write", "POST /api/v1/ts/{database}/query",
      "GET /api/v1/ts/{database}/latest",
      // Grafana
      "GET /api/v1/ts/{database}/grafana/health", "GET /api/v1/ts/{database}/grafana/metadata",
      "POST /api/v1/ts/{database}/grafana/query",
      // Prometheus and PromQL
      "POST /api/v1/ts/{database}/prom/write", "POST /api/v1/ts/{database}/prom/read",
      "GET /api/v1/ts/{database}/prom/api/v1/query",
      "GET /api/v1/ts/{database}/prom/api/v1/query_range",
      "GET /api/v1/ts/{database}/prom/api/v1/labels",
      "GET /api/v1/ts/{database}/prom/api/v1/label/{name}/values",
      "GET /api/v1/ts/{database}/prom/api/v1/series",
      // AI
      "GET /api/v1/ai/config", "POST /api/v1/ai/activate", "POST /api/v1/ai/chat",
      "POST /api/v1/ai/chat/stream",
      "POST /api/v1/ai/analyze-profiler", "GET /api/v1/ai/chats",
      "GET /api/v1/ai/chats/{id}", "PUT /api/v1/ai/chats/{id}", "DELETE /api/v1/ai/chats/{id}");

  /**
   * Operations contributed by plugins that register routes directly on the outer {@code PathHandler}
   * rather than through a {@code RoutingHandler} (MCP, ha-raft, metrics). Forward drift (a real
   * registered route missing from here) is verified per-plugin-module instead, because ha-raft and
   * metrics are not even loaded by this test server - see
   * {@code RaftHAPluginRegisteredRoutesMatchApiSpecTest},
   * {@code PrometheusMetricsPluginRegisteredRoutesMatchApiSpecTest},
   * {@code MCPPluginRegisteredRoutesMatchApiSpecTest}.
   */
  private static final List<String> EXPECTED_MCP_AND_PLUGIN_OPERATIONS = List.of(
      // MCP
      "POST /api/v1/mcp", "GET /api/v1/mcp/config", "POST /api/v1/mcp/config",
      // Plugin-contributed
      "GET /prometheus",
      "GET /api/v1/cluster", "POST /api/v1/cluster/peer", "DELETE /api/v1/cluster/peer/{peerId}",
      "POST /api/v1/cluster/leader", "POST /api/v1/cluster/stepdown", "POST /api/v1/cluster/leave",
      "POST /api/v1/cluster/verify/{database}", "POST /api/v1/cluster/resync/{database}",
      "POST /api/v1/cluster/accept-copy/{database}", "POST /api/v1/cluster/accept-diverged/{database}",
      "POST /api/v1/cluster/accept-stale-snapshot",
      "POST /api/v1/cluster/bootstrap-state", "POST /api/v1/cluster/capabilities",
      "POST /api/v1/cluster/security-seed",
      "GET /api/v1/ha/snapshot/{database}", "GET /api/v1/ha/snapshot/{database}/checksums");

  private static final List<String> EXPECTED_OPERATIONS =
      Stream.concat(EXPECTED_CORE_OPERATIONS.stream(), EXPECTED_MCP_AND_PLUGIN_OPERATIONS.stream()).toList();

  private static List<String> declaredOperations(final OpenAPI openAPI) {
    final List<String> declared = new ArrayList<>();
    openAPI.getPaths().forEach((path, item) -> {
      if (item.getGet() != null)
        declared.add("GET " + path);
      if (item.getPost() != null)
        declared.add("POST " + path);
      if (item.getPut() != null)
        declared.add("PUT " + path);
      if (item.getDelete() != null)
        declared.add("DELETE " + path);
      if (item.getPatch() != null)
        declared.add("PATCH " + path);
      if (item.getHead() != null)
        declared.add("HEAD " + path);
      if (item.getOptions() != null)
        declared.add("OPTIONS " + path);
    });
    return declared;
  }

  @Test
  void specDocumentsExactlyTheExpectedOneHundredOperations() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();
    final List<String> declared = declaredOperations(openAPI);

    assertThat(EXPECTED_OPERATIONS)
        .as("the inventory itself must hold no duplicate")
        .doesNotHaveDuplicates()
        .hasSize(100);

    assertThat(declared)
        .as("operations missing from the specification")
        .containsAll(EXPECTED_OPERATIONS);

    assertThat(declared)
        .as("operations in the specification with no registered handler: reverse drift")
        .containsExactlyInAnyOrderElementsOf(EXPECTED_OPERATIONS);
  }

  /**
   * Structural anti-drift check (issue #4896): compares the server's ACTUAL registered core routes
   * against the live spec directly, not a second hand-maintained list. A route added to
   * HttpServer.setupRoutes() without a matching *ApiSpec entry fails this test even if
   * EXPECTED_CORE_OPERATIONS above is never touched - the gap the hand-list-only version of this
   * check could not catch, because two independently hand-maintained lists can stay in sync with
   * each other while both silently omit a real route.
   */
  @Test
  void coreOperationsMatchTheServersActualRegisteredRoutes() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    // MCP, ha-raft and metrics register directly on the outer PathHandler rather than through a
    // RoutingHandler, and ha-raft/metrics are not even loaded by this test server - they are
    // verified separately, per-plugin-module. Excluded by exact "METHOD path" match, not by path
    // alone, so a hypothetical future core route that happened to reuse one of these paths under a
    // different method would still be checked here rather than silently skipped.
    final Set<String> pluginAndMcpOperations = Set.copyOf(EXPECTED_MCP_AND_PLUGIN_OPERATIONS);

    final List<String> declaredCore = declaredOperations(openAPI).stream()
        .filter(operation -> !pluginAndMcpOperations.contains(operation))
        .toList();

    final List<String> actualCore = getServer(0).getHttpServer().getRegisteredRoutes().stream()
        .map(route -> route.method() + " " + route.path())
        // deliberately undocumented, see specDoesNotDocumentItselfOrTheWebSocketUpgrade below and
        // OpenApiSpecGenerator.generateSpec()'s own comment on the same exclusions
        .filter(operation -> !operation.equals("GET /api/v1/openapi.json") && !operation.equals("GET /api/v1/docs"))
        .toList();

    assertThat(actualCore)
        .as("HttpServer registers a core route the specification does not document, or vice versa")
        .containsExactlyInAnyOrderElementsOf(declaredCore);
  }

  @Test
  void specDoesNotDocumentItselfOrTheWebSocketUpgrade() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();
    assertThat(openAPI.getPaths().keySet())
        .as("self-documentation, the Swagger UI page, the WebSocket upgrade, and the Studio static-content "
            + "fallback all stay out")
        .doesNotContain("/api/v1/openapi.json", "/api/v1/docs", "/ws", "/");
  }

  @Test
  void everyOperationIdIsUniqueAcrossTheWholeSpec() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    final List<String> ids = new ArrayList<>();
    openAPI.getPaths().values().forEach(item ->
        item.readOperations().forEach(op -> ids.add(op.getOperationId())));

    assertThat(ids)
        .as("client generators derive a method name per operationId, so a collision breaks codegen")
        .doesNotHaveDuplicates()
        .doesNotContainNull()
        .hasSize(100);
  }

  @Test
  void everyOperationCarriesExactlyOneDeclaredTag() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();
    final Set<String> declaredTags = openAPI.getTags().stream()
        .map(Tag::getName).collect(Collectors.toSet());

    openAPI.getPaths().forEach((path, item) -> item.readOperations().forEach(op -> {
      assertThat(op.getTags())
          .as("%s %s: generators derive an API class from the first tag", path, op.getOperationId())
          .hasSize(1);
      assertThat(declaredTags)
          .as("%s uses tag %s, which is not in the root tag vocabulary", op.getOperationId(),
              op.getTags().getFirst())
          .contains(op.getTags().getFirst());
    }));
  }

  @Test
  void everyReferenceResolvesAndTheDocumentValidatesClean() throws Exception {
    final ParseOptions options = new ParseOptions();
    options.setResolve(true);
    options.setResolveFully(true);
    options.setValidateExternalRefs(false);

    final SwaggerParseResult result = new OpenAPIV3Parser().readContents(getOpenApiSpec(), null, options);

    assertThat(result.getMessages())
        .as("an unresolved $ref or a malformed schema shows up here: %s", result.getMessages())
        .isEmpty();
  }

  @Test
  void everyOperationDeclaresASuccessAndAnAuthFailureResponse() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    openAPI.getPaths().forEach((path, item) -> item.readOperations().forEach(op -> {
      assertThat(op.getResponses())
          .as("%s %s has no responses", path, op.getOperationId())
          .isNotNull().isNotEmpty();

      final boolean hasSuccess = op.getResponses().keySet().stream()
          .anyMatch(code -> code.startsWith("2"));
      assertThat(hasSuccess)
          .as("%s %s declares no 2xx response", path, op.getOperationId())
          .isTrue();

      // Health and readiness are declared public, so 401 would be a lie for them.
      final boolean isPublic = op.getSecurity() != null && op.getSecurity().isEmpty();
      if (!isPublic) {
        assertThat(op.getResponses().keySet())
            .as("%s %s is authenticated, so it must declare 401", path, op.getOperationId())
            .contains("401");
      }
    }));
  }

  /**
   * {@code AbstractServerHttpHandler} sets {@link IdempotencyCache#HEADER_REQUEST_ID} on every
   * response it writes, generating a value when the caller sent none (#6563). A generated client
   * can only see that header if every response in the spec declares it.
   */
  @Test
  void everyResponseDeclaresTheRequestIdHeader() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    openAPI.getPaths().forEach((path, item) -> item.readOperations().forEach(op -> {
      assertThat(op.getResponses())
          .as("%s %s has no responses", path, op.getOperationId())
          .isNotNull().isNotEmpty();

      op.getResponses().forEach((code, response) -> {
        final Map<String, Header> headers = response.getHeaders();
        assertThat(headers)
            .as("%s %s's %s response is missing the %s header that AbstractServerHttpHandler sets "
                    + "unconditionally on every response", path, op.getOperationId(), code,
                IdempotencyCache.HEADER_REQUEST_ID)
            .containsKey(IdempotencyCache.HEADER_REQUEST_ID);
      });
    }));
  }

  /**
   * Issue #7714: {@code DatabaseAbstractHandler} sends {@code arcadedb-session-expired} on every operation whose
   * {@code rejectsUnresolvableSession()} is false - the ones that run a request naming a session this server
   * cannot resolve rather than refusing it. That header is the ONLY thing distinguishing an answer produced
   * inside the caller's transaction from one produced outside it, so an operation that can send it and does not
   * declare it leaves a generated client unable to tell the two apart.
   * <p>
   * The list is spelled out rather than derived, because the spec is all this test can see: it is the set of
   * operations whose handler answers false there, and a handler that joins them has to be added here too. The
   * operations that REFUSE a stale id instead - {@code executeQueryPost} and {@code executeCommand}, whose
   * {@code requiresTransaction()} is true - answer 404 and must NOT declare it.
   */
  @Test
  void everyDegradingOperationDeclaresTheSessionExpiredHeader() throws Exception {
    final OpenAPI openAPI = new OpenAPIV3Parser().readContents(getOpenApiSpec()).getOpenAPI();

    final List<String> degrading = List.of(
        // Core: GET /query degrades, and so do the three transaction endpoints, whose degrade is what makes an
        // idempotent retry of a commit a no-op rather than an error.
        "executeQueryGet", "beginTransaction", "commitTransaction", "rollbackTransaction",
        // The /api/v1/ts reads, where #7714 was raised.
        "queryTimeSeries", "getTimeSeriesLatest",
        // And the Grafana and Prometheus reads that issue #7681 bound to the session, which reach the same
        // branch of DatabaseAbstractHandler and therefore send the same header.
        "checkGrafanaHealth", "getGrafanaMetadata", "queryGrafana", "prometheusRemoteRead",
        "promQLQuery", "promQLQueryRange", "promQLLabels", "promQLLabelValues", "promQLSeries",
        // And the three vector-search reads, which reach the same branch through
        // AbstractVectorSearchHandler and whose spec said nothing about sessions at all.
        "vectorSearch", "hybridSearch", "fullTextSearch");

    final List<String> refusing = List.of(
        // requiresTransaction() is true, so a stale id is a 404 and this header is never sent.
        "executeQueryPost", "executeCommand",
        // Both writes answer TRUE to rejectsUnresolvableSession() - a write must not run outside the
        // transaction its caller believes it is inside - so neither may promise a header it cannot send.
        "writeTimeSeries", "prometheusRemoteWrite");

    final Map<String, Operation> operations = new LinkedHashMap<>();
    openAPI.getPaths().forEach((path, item) -> item.readOperations()
        .forEach(op -> operations.put(op.getOperationId(), op)));

    for (final String operationId : degrading) {
      final Operation op = operations.get(operationId);
      assertThat(op).as("'%s' is not in the spec at all", operationId).isNotNull();

      final boolean declared = op.getResponses().values().stream()
          .anyMatch(response -> response.getHeaders() != null
              && response.getHeaders().containsKey(DatabaseAbstractHandler.SESSION_EXPIRED));

      assertThat(declared)
          .as("'%s' runs a request naming an unresolvable session instead of refusing it, so it can send the "
              + "%s header - and a client generated from this spec cannot see a header the spec does not name",
              operationId, DatabaseAbstractHandler.SESSION_EXPIRED)
          .isTrue();
    }

    for (final String operationId : refusing) {
      final Operation op = operations.get(operationId);
      assertThat(op).as("'%s' is not in the spec at all", operationId).isNotNull();

      final boolean declared = op.getResponses().values().stream()
          .anyMatch(response -> response.getHeaders() != null
              && response.getHeaders().containsKey(DatabaseAbstractHandler.SESSION_EXPIRED));

      assertThat(declared)
          .as("'%s' REFUSES an unresolvable session with 404, so it never sends %s and must not promise it",
              operationId, DatabaseAbstractHandler.SESSION_EXPIRED)
          .isFalse();
    }
  }

  /**
   * Helper method to retrieve the OpenAPI specification from the server.
   *
   * @return The OpenAPI specification as a JSON string
   * @throws Exception if the request fails
   */
  private String getOpenApiSpec() throws Exception {
    HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(baseUrl() + "/openapi.json"))
        .GET()
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();

    HttpResponse<String> response = client.send(request, BodyHandlers.ofString());

    if (response.statusCode() != 200) {
      fail("Failed to retrieve OpenAPI spec. Status: " + response.statusCode() + ", Body: " + response.body());
    }

    return response.body();
  }
}

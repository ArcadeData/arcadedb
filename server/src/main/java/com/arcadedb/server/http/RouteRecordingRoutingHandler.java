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

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.handler.NotFoundRouteHandler;
import io.undertow.predicate.Predicate;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.server.RoutingHandler;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;
import io.undertow.util.Methods;
import io.undertow.util.PathTemplateMatch;
import io.undertow.util.PathTemplateMatcher;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@link RoutingHandler} that records every (method, path template) pair registered through it,
 * so a live server can report exactly which routes it actually wired up. Used by
 * {@link HttpServer#setupRoutes()} in place of a plain {@code Handlers.routing()} instance -
 * recording is a side effect only, and apart from the HEAD and 405 handling described below the behavior as a router is unchanged
 * because every overridden method delegates to {@code super} before returning. All eight verb convenience methods ({@code get()},
 * {@code post()}, ...) and both {@code add(...)} overloads funnel through the two terminal
 * {@code add(HttpString, String, HttpHandler)} / {@code add(HttpString, String, Predicate, HttpHandler)}
 * methods overridden here, so every registration path is captured, including future verbs (e.g.
 * PATCH) that have no dedicated convenience method. {@code addAll(RoutingHandler)} is the one
 * remaining gap: it merges another handler's internal route map directly and bypasses both terminal
 * methods, so routes registered that way would not appear in {@link #getRegisteredRoutes()} - not a
 * concern today since {@link HttpServer#setupRoutes()} never calls it.
 * <p>
 * The handler INSTANCE is recorded with each route (issue #9849), so a test can ask a question of the handlers themselves - "does
 * every route that may block dispatch off the Undertow IO thread" - against the real inventory instead of a list somebody maintains
 * by hand. It is a separate map and not a component of {@link RouteDescriptor}: the descriptor is the route's identity, compared
 * and printed by the OpenAPI anti-drift checks, and must not change with the object that serves it.
 * <p>
 * RFC 9110 requires a server that supports GET on a resource to support HEAD on it (section 9.3.2), and a 405 to carry the
 * {@code Allow} header naming what the resource does accept (section 15.5.6). Both are derived here, once, for every route the
 * router carries (issue #10531), the way {@link PluginRoutes} does for a plugin's: a GET registration also answers HEAD with the same
 * handler, unless the template has a HEAD entry of its own, and a request for a registered template with a method it does not
 * answer gets a 405 with {@code Allow}. The derived HEAD is not a registered route: it is an answer to the GET entry, so the
 * inventory ({@link #getRegisteredRoutes()}) and the OpenAPI document it is compared with name only what somebody declared. Undertow's
 * HEAD handling at the connector discards whatever body the handler writes, so the headers and the status match the GET.
 * <p>
 * A request whose DECODED path holds a {@code ?} (sent as {@code %3F}) is matched here and not by Undertow (issue #15562).
 * Undertow's template matching ends at the first {@code ?} of the path it is given, as if a query string started there, although
 * the query string was split off long before: {@code /exists/a%3Fb} was answered for the database {@code a}, a command sent to
 * {@code /command/a%3Fb} ran on {@code a}, and whatever followed the {@code ?} was dropped, further segments included, so
 * {@code /exists/a%3F/x/y} was served by {@code /exists/{database}} too. Such a path is matched segment by segment like any other,
 * the {@code ?} being one more character of the segment it is in: the handler gets the name the client sent, so a name that does
 * not exist is not found and a database that does hold a {@code ?} in its name is reached. A path without a {@code ?}, which is
 * every path but these, goes to Undertow's router untouched.
 */
public class RouteRecordingRoutingHandler extends RoutingHandler {

  public record RouteDescriptor(String method, String path) {
  }

  private final Map<RouteDescriptor, HttpHandler> registeredRoutes = new LinkedHashMap<>();
  // Every template with the methods it answers, the derived HEAD included. Routes are registered on the startup thread, under this
  // object's monitor, before the router serves a request: request threads read only allowByTemplate (volatile, replaced whole) and
  // the matcher, which Undertow's own router reads from them the same way
  private final Map<String, Set<String>>          methodsByTemplate = new HashMap<>();
  private final PathTemplateMatcher<String>       templates         = new PathTemplateMatcher<>();
  // Template -> the Allow header of its 405, republished whole after each registration so a request reads it without a lock
  private volatile Map<String, String>            allowByTemplate   = Map.of();
  // True while the HEAD of a GET registration is being added: that one is derived, not declared, so it is not recorded
  private boolean                                 derivingHead;
  // What Undertow's router holds, by method, for the paths it cannot match itself: those with a '?' in them (issue #15562). Its own
  // matchers are private. Written with the routes, read by the request threads
  private final Map<HttpString, PathTemplateMatcher<Route>> routesByMethod = new ConcurrentHashMap<>();

  /** The handlers of one method and template, as Undertow's router orders them: the predicated ones first, then the default. */
  private static final class Route {
    private final List<PredicatedHandler> predicated = new CopyOnWriteArrayList<>();
    private volatile HttpHandler          handler;
  }

  private record PredicatedHandler(Predicate predicate, HttpHandler handler) {
  }

  public RouteRecordingRoutingHandler() {
    setInvalidMethodHandler(this::answerMethodNotAllowed);
    // A path that matches no template is answered by the fallback: Undertow's own one is an empty body with no
    // header, so the answer would carry neither the error field nor the correlation and replay-protection headers
    // every other answer of the API carries (issue #12410)
    setFallbackHandler(new NotFoundRouteHandler());
  }

  @Override
  public synchronized RoutingHandler add(final HttpString method, final String template, final HttpHandler handler) {
    if (!derivingHead)
      registeredRoutes.put(new RouteDescriptor(method.toString(), template), handler);
    super.add(method, template, handler);
    route(method, template).handler = handler;
    answers(template, method.toString());

    // A HEAD declared for the template (before or after its GET) is the one that answers; otherwise the GET entry does
    if (!derivingHead && Methods.GET.equals(method)
        && !registeredRoutes.containsKey(new RouteDescriptor(Methods.HEAD.toString(), template))) {
      derivingHead = true;
      try {
        add(Methods.HEAD, template, handler);
      } finally {
        derivingHead = false;
      }
    }
    return this;
  }

  /** A predicated entry: recorded and counted for the {@code Allow} header, but no HEAD is derived from it. */
  @Override
  public synchronized RoutingHandler add(final HttpString method, final String template, final Predicate predicate,
      final HttpHandler handler) {
    registeredRoutes.put(new RouteDescriptor(method.toString(), template), handler);
    super.add(method, template, predicate, handler);
    route(method, template).predicated.add(new PredicatedHandler(predicate, handler));
    answers(template, method.toString());
    return this;
  }

  @Override
  public synchronized RoutingHandler remove(final HttpString method, final String path) {
    super.remove(method, path);
    final PathTemplateMatcher<Route> matcher = routesByMethod.get(method);
    if (matcher != null)
      matcher.remove(path);
    return this;
  }

  private Route route(final HttpString method, final String template) {
    final PathTemplateMatcher<Route> matcher = routesByMethod.computeIfAbsent(method, m -> new PathTemplateMatcher<>());
    Route route = matcher.get(template);
    if (route == null) {
      route = new Route();
      matcher.add(template, route);
    }
    return route;
  }

  @Override
  public void handleRequest(final HttpServerExchange exchange) throws Exception {
    final String path = exchange.getRelativePath();
    if (path.indexOf('?') < 0)
      super.handleRequest(exchange);
    else
      handleQuestionMarkInPath(exchange, path);
  }

  /**
   * Serves a request whose decoded path holds a {@code ?}, the way Undertow's router serves the others. The path is matched with
   * every {@code ?} replaced by a character it does not hold, which the matching takes for one more character of its segment, and
   * the parameters get their {@code ?} back. The parameters are attached and added to the query parameters as Undertow does, so a
   * handler reads the same value from either.
   */
  private void handleQuestionMarkInPath(final HttpServerExchange exchange, final String path) throws Exception {
    final char standIn = characterAbsentFrom(path);
    final String masked = standIn == 0 ? null : path.replace('?', standIn);

    final PathTemplateMatcher<Route> matcher = masked == null ? null : routesByMethod.get(exchange.getRequestMethod());
    final PathTemplateMatcher.PathMatchResult<Route> match = matcher == null ? null : matcher.match(masked);
    if (match == null) {
      final HttpHandler invalidMethod = getInvalidMethodHandler();
      if (masked != null && invalidMethod != null && templates.match(masked) != null)
        invalidMethod.handleRequest(exchange);
      else
        getFallbackHandler().handleRequest(exchange);
      return;
    }

    final Map<String, String> parameters = new LinkedHashMap<>();
    for (final Map.Entry<String, String> parameter : match.getParameters().entrySet())
      parameters.put(parameter.getKey(), parameter.getValue().replace(standIn, '?'));

    exchange.putAttachment(PathTemplateMatch.ATTACHMENT_KEY, new PathTemplateMatch(match.getMatchedTemplate(), parameters));
    for (final Map.Entry<String, String> parameter : parameters.entrySet())
      exchange.addQueryParam(parameter.getKey(), parameter.getValue());

    final Route route = match.getValue();
    for (final PredicatedHandler candidate : route.predicated)
      if (candidate.predicate().resolve(exchange)) {
        candidate.handler().handleRequest(exchange);
        return;
      }

    final HttpHandler handler = route.handler;
    if (handler != null)
      handler.handleRequest(exchange);
    else
      getFallbackHandler().handleRequest(exchange);
  }

  /**
   * A character {@code path} does not hold, to stand for its {@code ?} while it is matched, or 0 when it holds all the candidates:
   * the private use area, which no template is written with. Only a path of several thousand distinct such characters has them all,
   * and it is answered as a path no route matches.
   */
  private static char characterAbsentFrom(final String path) {
    for (char candidate = '\uE000'; candidate <= '\uF8FF'; candidate++)
      if (path.indexOf(candidate) < 0)
        return candidate;
    return 0;
  }

  /** The path as {@link #handleQuestionMarkInPath} matches it: itself, unless it holds a {@code ?}. Null when it cannot be matched. */
  private static String matchablePath(final String path) {
    if (path.indexOf('?') < 0)
      return path;
    final char standIn = characterAbsentFrom(path);
    return standIn == 0 ? null : path.replace('?', standIn);
  }

  private void answers(final String template, final String method) {
    Set<String> methods = methodsByTemplate.get(template);
    if (methods == null) {
      methods = new TreeSet<>();
      methodsByTemplate.put(template, methods);
      templates.add(template, template);
    }
    methods.add(method);

    final Map<String, String> allow = new HashMap<>(allowByTemplate);
    allow.put(template, String.join(", ", methods));
    allowByTemplate = allow;
  }

  /**
   * The router's answer for a request whose path is a registered template and whose method is not one of its methods (Undertow
   * calls it only then; any other path goes to the fallback handler and is a 404 as before). Answered on the thread the request
   * arrived on, like the plugin registrar's 405: nothing below blocks and no route handler runs. The body names the registered
   * template, never the request's path, so nothing the caller sent is reflected back.
   */
  private void answerMethodNotAllowed(final HttpServerExchange exchange) {
    final String path = matchablePath(exchange.getRelativePath());
    final PathTemplateMatcher.PathMatchResult<String> match = path != null ? templates.match(path) : null;
    final String template = match != null ? match.getValue() : null;
    final String allow = template != null ? allowByTemplate.get(template) : null;

    exchange.setStatusCode(405);
    if (allow == null) {
      exchange.endExchange();
      return;
    }

    exchange.getResponseHeaders().put(Headers.ALLOW, allow);
    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
    exchange.getResponseSender().send(new JSONObject()//
        .put("error", "Method Not Allowed")//
        .put("detail", "The route " + template + " accepts " + allow + " only")//
        .toString());
  }

  public synchronized List<RouteDescriptor> getRegisteredRoutes() {
    return List.copyOf(registeredRoutes.keySet());
  }

  /** Every registered route's handler, in registration order. A route registered twice keeps the handler registered last. */
  public synchronized Map<RouteDescriptor, HttpHandler> getRegisteredHandlers() {
    return new LinkedHashMap<>(registeredRoutes);
  }
}

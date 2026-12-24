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
package com.arcadedb.tracing;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.monitor.OtelResourceAttributes;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.micrometer.tracing.propagation.Propagator;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanLimits;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.DelegatingSpanData;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.data.StatusData;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.logging.Level;

/**
 * Optional OpenTelemetry tracing plugin. When enabled it bridges an OTel tracer into the server's
 * shared {@link ObservationRegistry}, so the existing Observations also emit OTLP-exported spans
 * (continuing an inbound W3C {@code traceparent} when present). Disabled by default; the OTel SDK
 * is confined to this module and never reaches the core/server compile classpath.
 */
public class TracingPlugin implements ServerPlugin {
  // OpenTelemetry's invalid/no-span trace id (all zeros): treated as "no active trace".
  private static final String           INVALID_TRACE_ID = "00000000000000000000000000000000";
  /**
   * Longest string attribute value, and status description, of an exported span, in chars: the same bound the query profiler keeps
   * of a statement text. The SDK default is no limit, and the spans of a few seconds travel in one OTLP request that a collector
   * refuses as a whole above its receive limit (4 MiB by default), so one multi-megabyte {@code db.statement} used to drop every
   * span exported with it (issue #15081).
   */
  static final int                      MAX_ATTRIBUTE_LENGTH = 4096;
  /**
   * Largest estimated encoded size of one OTLP export request, in bytes: a batch over it is split into several requests. It stays
   * well below the 4 MiB a collector and gRPC accept by default, which leaves room for the resource and scope sent with every
   * request and for the slack of the estimate.
   */
  static final long                     MAX_EXPORT_REQUEST_BYTES = 3L * 1024 * 1024;
  private static final SpanLimits       SPAN_LIMITS          = SpanLimits.builder().setMaxAttributeValueLength(MAX_ATTRIBUTE_LENGTH)
      .build();
  private boolean                       enabled;
  private String                        endpoint;
  private double                        samplingRate;
  private String                        serviceName;
  private SdkTracerProvider             tracerProvider;
  private DeactivatableObservationHandler attachedHandler;

  /**
   * The enable flag is the whole opt-in: a deployment that sets it does not also have to name this plugin in
   * {@code arcadedb.server.plugins} (issue #7281). Before this, the flag governed what {@code configure()} did and
   * nothing governed whether {@code configure()} ran, so setting it alone produced no span and no log line.
   */
  @Override
  public boolean isAutoDiscovered(final ContextConfiguration configuration) {
    return configuration.getValueAsBoolean(GlobalConfiguration.SERVER_METRICS_TRACING_ENABLED);
  }

  @Override
  public void configure(final ArcadeDBServer server, final ContextConfiguration configuration) {
    enabled = configuration.getValueAsBoolean(GlobalConfiguration.SERVER_METRICS_TRACING_ENABLED);
    if (!enabled)
      return;

    endpoint = configuration.getValueAsString(GlobalConfiguration.SERVER_METRICS_TRACING_ENDPOINT);
    if (endpoint == null || endpoint.isBlank()) {
      enabled = false;
      LogManager.instance().log(this, Level.WARNING, "OpenTelemetry tracing endpoint not configured, tracing disabled");
      return;
    }
    samplingRate = resolveSamplingRate(configuration);

    // Export off the request thread: BatchSpanProcessor buffers spans and ships them on a background
    // worker, so observation.stop() in the HTTP handler never blocks on a network call. A malformed
    // endpoint must degrade gracefully (tracing disabled) rather than fail server startup.
    try {
      final SpanExporter exporter = OtlpGrpcSpanExporter.builder().setEndpoint(endpoint).build();
      final Map<String, String> resourceAttributes = OtelResourceAttributes.resolve(configuration);
      serviceName = resourceAttributes.get(OtelResourceAttributes.SERVICE_NAME);
      attach(server.getObservationRegistry(), BatchSpanProcessor.builder(new BoundedSpanExporter(exporter)).build(), samplingRate,
          resource(resourceAttributes), excludedPaths(configuration));
    } catch (final Exception e) {
      enabled = false;
      serviceName = null;
      if (tracerProvider != null) {
        tracerProvider.close();
        tracerProvider = null;
      }
      LogManager.instance()
          .log(this, Level.SEVERE, "Failed to initialize OpenTelemetry tracing (endpoint=%s), tracing disabled", e, endpoint);
    }
  }

  @Override
  public void startService() {
    if (enabled)
      LogManager.instance()
          .log(this, Level.INFO, "OpenTelemetry tracing enabled (endpoint=%s, samplingRate=%s, serviceName=%s)", endpoint,
              samplingRate, serviceName);
  }

  @Override
  public void stopService() {
    serviceName = null;
    // Deactivate the handler BEFORE closing the provider: the ObservationRegistry has no
    // remove-handler API, so the handler stays registered, but once deactivated it is a no-op and
    // never touches the closed tracer provider.
    LogManager.instance().setTraceContextSupplier(null);
    if (attachedHandler != null) {
      attachedHandler.deactivate();
      attachedHandler = null;
    }
    if (tracerProvider != null) {
      tracerProvider.close();
      tracerProvider = null;
    }
  }

  @Override
  public boolean isActive() {
    return enabled;
  }

  /**
   * Builds an OTel tracer feeding {@code processor} and registers a first-matching composite handler
   * on the registry: the propagating receiver handler claims contexts carrying an inbound
   * {@code traceparent} (continuing the upstream trace); everything else opens a fresh span. The HTTP requests whose
   * path is in {@code excludedPaths} are declined by the tracing handler, so they get no span (issue #7295).
   */
  private void attach(final ObservationRegistry registry, final SpanProcessor processor, final double samplingRate,
      final Resource resource, final String[] excludedPaths) {
    tracerProvider = SdkTracerProvider.builder()
        .setResource(resource)
        .setSpanLimits(SPAN_LIMITS)
        .addSpanProcessor(processor)
        .setSampler(Sampler.parentBased(samplingRate >= 1.0 ?
            Sampler.alwaysOn() :
            samplingRate <= 0.0 ? Sampler.alwaysOff() : Sampler.traceIdRatioBased(samplingRate)))
        .build();

    final OpenTelemetry otel = OpenTelemetrySdk.builder()
        .setTracerProvider(tracerProvider)
        .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
        .build();

    final io.opentelemetry.api.trace.Tracer otelTracer = otel.getTracer("arcadedb");
    final Tracer tracer = new OtelTracer(otelTracer, new OtelCurrentTraceContext(), event -> {
      // no event handling required
    });
    final Propagator propagator = new OtelPropagator(otel.getPropagators(), otelTracer);

    attachedHandler = new DeactivatableObservationHandler(new ObservationHandler.FirstMatchingCompositeObservationHandler(
        new PropagatingReceiverTracingObservationHandler<>(tracer, propagator),
        new DefaultTracingObservationHandler(tracer)), excludedPaths);
    registry.observationConfig().observationHandler(attachedHandler);

    // Expose the active trace context to the core logger (issue #4466) without the core taking an
    // OpenTelemetry dependency. The HTTP handler reads this when populating its per-request
    // correlation, so JSON/text logs carry the traceId. Returns null when no real span is active so
    // logging degrades cleanly. Cleared in stopService().
    LogManager.instance().setTraceContextSupplier(() -> {
      final Span span = tracer.currentSpan();
      if (span == null)
        return null;
      final TraceContext context = span.context();
      if (context == null)
        return null;
      final String traceId = context.traceId();
      if (traceId == null || traceId.isEmpty() || INVALID_TRACE_ID.equals(traceId))
        return null;
      return new String[] { traceId, context.spanId() };
    });
  }

  /**
   * The ratio {@link #configure} builds the sampler from: {@link GlobalConfiguration#SERVER_METRICS_TRACING_SAMPLING_RATE}
   * clamped to [0.0,1.0], with a WARNING naming the setting, the configured value and the ratio used when the value is outside
   * that range (issue #15087). Before, such a value reached the sampler without a word.
   */
  double resolveSamplingRate(final ContextConfiguration configuration) {
    final float configuredRate = configuration.getValueAsFloat(GlobalConfiguration.SERVER_METRICS_TRACING_SAMPLING_RATE);
    final double rate = clampedSamplingRate(configuredRate);
    if (!isValidSamplingRate(configuredRate))
      LogManager.instance().log(this, Level.WARNING, "Setting '%s' is %s, outside its range [0.0,1.0]: sampling %s of the traces",
          GlobalConfiguration.SERVER_METRICS_TRACING_SAMPLING_RATE.getKey(), configuredRate, rate);
    return rate;
  }

  /** Whether {@code rate} is in the documented range [0.0,1.0]. */
  static boolean isValidSamplingRate(final float rate) {
    return rate >= 0f && rate <= 1f;
  }

  /**
   * The ratio the sampler is given: {@code rate} inside [0.0,1.0], the nearest end of the range for a value outside it, and 0 for NaN.
   * The sampler used to be built from the raw value, where -1 silently meant "never" and 5 silently meant "always".
   */
  static double clampedSamplingRate(final float rate) {
    if (Float.isNaN(rate))
      return 0.0;
    return Math.max(0.0, Math.min(1.0, rate));
  }

  /**
   * Test seam: attach a tracer that always samples and exports synchronously (in-process) to the
   * supplied exporter, so tests can assert spans immediately without a background flush.
   */
  void attachForTest(final ObservationRegistry registry, final SpanExporter exporter) {
    attachForTest(registry, exporter, new ContextConfiguration(), Map.of());
  }

  /**
   * Test seam: as {@link #attachForTest(ObservationRegistry, SpanExporter)}, resolving the resource and the excluded
   * paths the way {@link #configure} does, from {@code configuration} and a stand-in for the process environment.
   */
  void attachForTest(final ObservationRegistry registry, final SpanExporter exporter, final ContextConfiguration configuration,
      final Map<String, String> environment) {
    attach(registry, SimpleSpanProcessor.create(new BoundedSpanExporter(exporter)), 1.0,
        resource(OtelResourceAttributes.resolve(configuration, environment)), excludedPaths(configuration));
  }

  /**
   * Cuts {@code text} to {@link #MAX_ATTRIBUTE_LENGTH} chars, never ending on the first half of a surrogate pair. A text within
   * the limit is returned as it is.
   */
  static String limitLength(final String text) {
    if (text == null || text.length() <= MAX_ATTRIBUTE_LENGTH)
      return text;
    int end = MAX_ATTRIBUTE_LENGTH;
    if (Character.isHighSurrogate(text.charAt(end - 1)))
      end--;
    return text.substring(0, end);
  }

  /**
   * The SDK default resource ({@code telemetry.sdk.*}, and {@code service.name=unknown_service:java}) overridden by the
   * resolved attributes, which always carry a real {@code service.name} (issue #7295).
   */
  static Resource resource(final Map<String, String> attributes) {
    final AttributesBuilder builder = Attributes.builder();
    for (final Map.Entry<String, String> entry : attributes.entrySet())
      builder.put(entry.getKey(), entry.getValue());
    return Resource.getDefault().merge(Resource.create(builder.build()));
  }

  /**
   * Parses {@link GlobalConfiguration#SERVER_METRICS_TRACING_EXCLUDED_PATHS} into an array scanned on every traced
   * request: blank entries are dropped, so an empty setting traces everything, and a trailing {@code /} is removed so
   * {@code /api/v1/ready/} in the setting means the same as {@code /api/v1/ready}.
   */
  static String[] excludedPaths(final ContextConfiguration configuration) {
    final String raw = configuration.getValueAsString(GlobalConfiguration.SERVER_METRICS_TRACING_EXCLUDED_PATHS);
    if (raw == null || raw.isBlank())
      return new String[0];
    return Arrays.stream(raw.split(",")).map(String::trim).filter(p -> !p.isEmpty()).map(TracingPlugin::withoutTrailingSlash)
        .distinct().toArray(String[]::new);
  }

  /**
   * Drops one trailing {@code /} (never from the root path itself), so a request for {@code /api/v1/ready/} matches the
   * {@code /api/v1/ready} entry.
   */
  static String withoutTrailingSlash(final String path) {
    return path.length() > 1 && path.charAt(path.length() - 1) == '/' ? path.substring(0, path.length() - 1) : path;
  }

  /**
   * Bounds what one export sends to the collector. The status description of a span is cut to {@link #MAX_ATTRIBUTE_LENGTH}
   * chars: the tracing bridge sets the message of the exception of a failed span as its status description, and
   * {@link SpanLimits} reaches only the attributes. And a batch whose estimated encoded size is over
   * {@link #MAX_EXPORT_REQUEST_BYTES} goes out as several requests, each within it: the attribute limit bounds one span, not the
   * batch, and a burst of failed queries, each carrying a statement, an exception message, a stack trace and a status description
   * at the limit, could still add up past the collector's receive limit and lose the whole batch. A batch within the budget and
   * with no long description is passed on as it is, with no copy.
   */
  static final class BoundedSpanExporter implements SpanExporter {
    private final SpanExporter delegate;
    private final long         maxRequestBytes;

    BoundedSpanExporter(final SpanExporter delegate) {
      this(delegate, MAX_EXPORT_REQUEST_BYTES);
    }

    BoundedSpanExporter(final SpanExporter delegate, final long maxRequestBytes) {
      this.delegate = delegate;
      this.maxRequestBytes = maxRequestBytes;
    }

    @Override
    public CompletableResultCode export(final Collection<SpanData> spans) {
      final EncodedSizeEstimate estimate = new EncodedSizeEstimate();
      final long[] sizes = new long[spans.size()];
      boolean anyLongStatus = false;
      int i = 0;
      for (final SpanData span : spans) {
        final long before = estimate.bytes;
        estimate.add(span);
        sizes[i++] = estimate.bytes - before;
        if (isTooLong(span.getStatus()))
          anyLongStatus = true;
      }
      if (estimate.bytes <= maxRequestBytes && !anyLongStatus)
        return delegate.export(spans);

      final List<CompletableResultCode> results = new ArrayList<>();
      List<SpanData> request = new ArrayList<>();
      long requestBytes = 0;
      i = 0;
      for (final SpanData span : spans) {
        final long size = sizes[i++];
        if (!request.isEmpty() && requestBytes + size > maxRequestBytes) {
          results.add(delegate.export(request));
          request = new ArrayList<>();
          requestBytes = 0;
        }
        request.add(withBoundedStatus(span));
        requestBytes += size;
      }
      results.add(delegate.export(request));
      return results.size() == 1 ? results.get(0) : CompletableResultCode.ofAll(results);
    }

    private static SpanData withBoundedStatus(final SpanData span) {
      final StatusData status = span.getStatus();
      return isTooLong(status) ?
          new BoundedStatusSpanData(span, StatusData.create(status.getStatusCode(), limitLength(status.getDescription()))) :
          span;
    }

    private static boolean isTooLong(final StatusData status) {
      final String description = status.getDescription();
      return description != null && description.length() > MAX_ATTRIBUTE_LENGTH;
    }

    @Override
    public CompletableResultCode flush() {
      return delegate.flush();
    }

    @Override
    public CompletableResultCode shutdown() {
      return delegate.shutdown();
    }
  }

  private static final class BoundedStatusSpanData extends DelegatingSpanData {
    private final StatusData status;

    private BoundedStatusSpanData(final SpanData delegate, final StatusData status) {
      super(delegate);
      this.status = status;
    }

    @Override
    public StatusData getStatus() {
      return status;
    }
  }

  /**
   * Upper estimate of the OTLP protobuf encoding of spans, in bytes: the UTF-8 length of every string the span carries (its name,
   * trace state, attribute keys and values, event and link attributes, and its status description as {@link BoundedSpanExporter}
   * sends it) plus a fixed allowance for the ids, timestamps, field tags and lengths around them. Counting walks the strings once
   * and allocates nothing for a span with no trace state.
   */
  static final class EncodedSizeEstimate implements BiConsumer<AttributeKey<?>, Object> {
    // ids (16 + 8 + 8 bytes), kind, flags, two fixed64 timestamps, dropped counts, and the tags and lengths of all of them
    private static final int SPAN_OVERHEAD_BYTES      = 128;
    private static final int EVENT_OVERHEAD_BYTES     = 32;
    private static final int LINK_OVERHEAD_BYTES      = 64;
    private static final int ATTRIBUTE_OVERHEAD_BYTES = 16;
    // a varint long takes at most 10 bytes, a double 8, a boolean 1, plus their tag
    private static final int SCALAR_VALUE_BYTES       = 11;

    long bytes;

    void add(final SpanData span) {
      bytes += SPAN_OVERHEAD_BYTES + utf8Length(span.getName(), Integer.MAX_VALUE)
          + utf8Length(span.getStatus().getDescription(), MAX_ATTRIBUTE_LENGTH);
      addTraceState(span.getSpanContext().getTraceState());
      span.getAttributes().forEach(this);
      for (final EventData event : span.getEvents()) {
        bytes += EVENT_OVERHEAD_BYTES + utf8Length(event.getName(), Integer.MAX_VALUE);
        event.getAttributes().forEach(this);
      }
      for (final LinkData link : span.getLinks()) {
        bytes += LINK_OVERHEAD_BYTES;
        addTraceState(link.getSpanContext().getTraceState());
        link.getAttributes().forEach(this);
      }
    }

    @Override
    public void accept(final AttributeKey<?> key, final Object value) {
      bytes += ATTRIBUTE_OVERHEAD_BYTES + utf8Length(key.getKey(), Integer.MAX_VALUE) + valueBytes(value);
    }

    private void addTraceState(final TraceState traceState) {
      if (traceState.isEmpty())
        return;
      for (final Map.Entry<String, String> entry : traceState.asMap().entrySet())
        bytes += 2 + utf8Length(entry.getKey(), Integer.MAX_VALUE) + utf8Length(entry.getValue(), Integer.MAX_VALUE);
    }

    private static long valueBytes(final Object value) {
      if (value instanceof String string)
        return utf8Length(string, Integer.MAX_VALUE);
      if (value instanceof List<?> list) {
        long total = 0;
        for (final Object element : list)
          total += 2 + valueBytes(element);
        return total;
      }
      if (value instanceof Value<?> complex)
        return utf8Length(complex.asString(), Integer.MAX_VALUE);
      return SCALAR_VALUE_BYTES;
    }

    /**
     * UTF-8 length of the first {@code maxChars} chars of {@code text}. A surrogate pair counts 4 bytes, and a lone surrogate,
     * which the encoder replaces with one byte, counts 2.
     */
    static long utf8Length(final String text, final int maxChars) {
      if (text == null)
        return 0;
      final int end = Math.min(text.length(), maxChars);
      long length = end;
      for (int i = 0; i < end; i++) {
        final char c = text.charAt(i);
        if (c >= 0x80)
          length += c < 0x800 || Character.isSurrogate(c) ? 1 : 2;
      }
      return length;
    }
  }

  /**
   * Wraps the tracing handler so it can be turned off on {@link #stopService()}. The
   * {@link ObservationRegistry} offers no API to remove a handler, so once the plugin stops this
   * gates every callback to a no-op - preventing the (now closed) tracer provider from being used by
   * later Observations.
   * <p>
   * It also declines the HTTP requests whose raw path ({@link AbstractServerHttpHandler#OBSERVATION_REQUEST_PATH}) is
   * one of the excluded paths (issue #7295): the readiness and health probes get no span, while the Observation itself
   * stays alive for any other handler registered on the server. {@code supportsContext} is asked once, when the
   * Observation is created, and the context supplier has already stored the path by then.
   */
  private static final class DeactivatableObservationHandler implements ObservationHandler<Observation.Context> {
    private final ObservationHandler<Observation.Context> delegate;
    private final String[]                                excludedPaths;
    private final AtomicBoolean                                                     active = new AtomicBoolean(true);

    private DeactivatableObservationHandler(final ObservationHandler<Observation.Context> delegate, final String[] excludedPaths) {
      this.delegate = delegate;
      this.excludedPaths = excludedPaths;
    }

    private boolean isExcluded(final Observation.Context context) {
      if (excludedPaths.length == 0)
        return false;
      if (!(context.get(AbstractServerHttpHandler.OBSERVATION_REQUEST_PATH) instanceof String requestPath))
        return false;
      final String path = withoutTrailingSlash(requestPath);
      for (final String excluded : excludedPaths)
        if (excluded.equals(path))
          return true;
      return false;
    }

    private void deactivate() {
      active.set(false);
    }

    @Override
    public boolean supportsContext(final Observation.Context context) {
      return active.get() && !isExcluded(context) && delegate.supportsContext(context);
    }

    @Override
    public void onStart(final Observation.Context context) {
      if (active.get())
        delegate.onStart(context);
    }

    @Override
    public void onError(final Observation.Context context) {
      if (active.get())
        delegate.onError(context);
    }

    @Override
    public void onEvent(final Observation.Event event,
        final Observation.Context context) {
      if (active.get())
        delegate.onEvent(event, context);
    }

    @Override
    public void onScopeOpened(final Observation.Context context) {
      if (active.get())
        delegate.onScopeOpened(context);
    }

    @Override
    public void onScopeClosed(final Observation.Context context) {
      if (active.get())
        delegate.onScopeClosed(context);
    }

    @Override
    public void onScopeReset(final Observation.Context context) {
      if (active.get())
        delegate.onScopeReset(context);
    }

    @Override
    public void onStop(final Observation.Context context) {
      if (active.get())
        delegate.onStop(context);
    }
  }
}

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
package com.arcadedb.server.grpc;

import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import io.grpc.BindableService;
import io.grpc.protobuf.ProtoFileDescriptorSupplier;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every rpc the proto declares is implemented by the server.
 * <p>
 * An rpc added to {@code arcadedb-server.proto} and to no service class compiles: the generated {@code ImplBase} carries a default
 * body for it, which answers {@code UNIMPLEMENTED}. The contract then promises every generated client an operation that no server
 * runs, and only a caller finds out.
 * <p>
 * The census ranges over the authority, the services of the compiled proto file, so a new rpc and a new service are both in range
 * as soon as they are declared. What it proves is that the method is overridden, not that the override does its work.
 */
class EveryRpcIsImplementedCensusTest {

  /** The class serving each service of the proto. A service missing here fails {@link #everyServiceOfTheProtoIsServed()}. */
  private static final Map<String, Class<? extends BindableService>> IMPLEMENTATIONS = Map.of(
      "ArcadeDbService", ArcadeDbGrpcService.class,
      "ArcadeDbAdminService", ArcadeDbGrpcAdminService.class);

  @Test
  void everyServiceOfTheProtoIsServed() {
    assertThat(services().stream().map(ServiceDescriptor::getName))
        .as("the services of arcadedb-server.proto against the classes this census knows to serve them")
        .containsExactlyInAnyOrderElementsOf(IMPLEMENTATIONS.keySet());
  }

  @Test
  void everyRpcIsOverriddenByTheServiceServingIt() {
    // Reach: an rpc of each service, or the check below proves nothing
    assertThat(rpcNames()).as("the census must read the rpcs of arcadedb-server.proto").contains("ExecuteCommand", "CreateDatabase");

    final Set<String> unimplemented = new TreeSet<>();
    for (final ServiceDescriptor service : services())
      for (final String rpc : unimplementedRpcs(service, IMPLEMENTATIONS.get(service.getName())))
        unimplemented.add(service.getName() + "/" + rpc);

    assertThat(unimplemented)
        .as("rpcs declared in arcadedb-server.proto that answer UNIMPLEMENTED: override them in the service class, or do not declare them")
        .isEmpty();
  }

  /** Control: a service that overrides one rpc is reported for every other one. */
  @Test
  void anRpcLeftToTheGeneratedDefaultIsReported() {
    final ServiceDescriptor admin = services().stream().filter(s -> s.getName().equals("ArcadeDbAdminService")).findFirst().orElseThrow();

    assertThat(unimplementedRpcs(admin, OnlyPing.class))
        .contains("CreateDatabase")
        .doesNotContain("Ping")
        .hasSize(admin.getMethods().size() - 1);
  }

  /** Every service of the proto file, whatever class serves it. */
  static List<ServiceDescriptor> services() {
    return ((ProtoFileDescriptorSupplier) ArcadeDbServiceGrpc.getServiceDescriptor().getSchemaDescriptor()).getFileDescriptor()
        .getServices();
  }

  /** The name of every rpc of every service of the proto file. */
  static Set<String> rpcNames() {
    return services().stream().flatMap(s -> s.getMethods().stream()).map(MethodDescriptor::getName)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  private static Set<String> unimplementedRpcs(final ServiceDescriptor service, final Class<?> implementation) {
    final Set<String> overridden = new TreeSet<>();
    for (final Method method : implementation.getMethods())
      if (isRpcMethod(method) && !isGenerated(method.getDeclaringClass()))
        overridden.add(method.getName());

    final Set<String> missing = new TreeSet<>();
    for (final MethodDescriptor rpc : service.getMethods())
      if (!overridden.contains(Character.toLowerCase(rpc.getName().charAt(0)) + rpc.getName().substring(1)))
        missing.add(rpc.getName());
    return missing;
  }

  /** The handler of an rpc takes the observer of its answer last, whatever the kind of call. */
  private static boolean isRpcMethod(final Method method) {
    final Class<?>[] parameters = method.getParameterTypes();
    return parameters.length > 0 && parameters[parameters.length - 1] == StreamObserver.class;
  }

  /** The {@code ImplBase} and the {@code AsyncService} interface protoc generates are nested in the {@code *Grpc} class. */
  private static boolean isGenerated(final Class<?> declaring) {
    return declaring.getEnclosingClass() != null && declaring.getEnclosingClass().getSimpleName().endsWith("Grpc");
  }

  private static class OnlyPing extends ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceImplBase {
    @Override
    public void ping(final PingRequest request, final StreamObserver<PingResponse> responseObserver) {
      responseObserver.onCompleted();
    }
  }
}

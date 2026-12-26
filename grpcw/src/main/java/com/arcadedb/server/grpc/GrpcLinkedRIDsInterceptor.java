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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.LinkedRecordsNotSupportedException;
import com.arcadedb.server.UndeclaredLinkedRIDs;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.concurrent.Callable;

/**
 * Keeps, for every call, whether the client declared with {@link GrpcLinkedRIDs#HEADER} that it reads the RIDs of linked databases. The
 * encoders write every RID through {@link #text(RID)}, which refuses one of them to a client that did not (issue #15819). As with
 * {@link GrpcPackedArraysInterceptor}, the thread of a client transaction has no gRPC context: the answer is handed over with
 * {@link #callWith(boolean, Callable)}.
 */
class GrpcLinkedRIDsInterceptor implements ServerInterceptor {
  private static final Context.Key<Boolean> LINKED_RIDS_KEY = Context.key("arcadedb-linked-rids");

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(final ServerCall<ReqT, RespT> call, final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    if (!"true".equalsIgnoreCase(headers.get(GrpcLinkedRIDs.HEADER)))
      // The work of the call runs in these two callbacks: a command one of them forwards to the leader is forwarded undeclared
      return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(next.startCall(call, headers)) {
        @Override
        public void onMessage(final ReqT message) {
          undeclared(() -> super.onMessage(message));
        }

        @Override
        public void onHalfClose() {
          undeclared(super::onHalfClose);
        }
      };
    return Contexts.interceptCall(Context.current().withValue(LINKED_RIDS_KEY, Boolean.TRUE), call, headers, next);
  }

  static boolean supported() {
    return LINKED_RIDS_KEY.get() == Boolean.TRUE;
  }

  static <T> T callWith(final boolean linkedRIDs, final Callable<T> task) throws Exception {
    return linkedRIDs ? Context.current().withValue(LINKED_RIDS_KEY, Boolean.TRUE).call(task) : UndeclaredLinkedRIDs.callTyped(task);
  }

  private static void undeclared(final Runnable callback) {
    try {
      UndeclaredLinkedRIDs.callTyped(() -> {
        callback.run();
        return null;
      });
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /** The text of a RID sent to the client of the current call. */
  static String text(final RID rid) {
    if (rid.getBucketId() > RID.MAX_LINK_BUCKET && !supported())
      throw refusal();
    return rid.toString();
  }

  /** Checks a record about to be sent as JSON, whose RIDs do not go through {@link #text(RID)}. */
  static Document checked(final Document document) {
    final Database database = document.getDatabase();
    if (!supported() && database != null && DatabaseLinks.hasLinks(database) && DatabaseLinks.holdsLinkedRID(document))
      throw refusal();
    return document;
  }

  private static StatusRuntimeException refusal() {
    return Status.FAILED_PRECONDITION.withDescription(
        LinkedRecordsNotSupportedException.undeclared(GrpcLinkedRIDs.HEADER_NAME).getMessage()).asRuntimeException();
  }
}

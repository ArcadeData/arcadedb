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

import io.grpc.Metadata;

/**
 * The header a client sends to declare that it reads the RIDs of linked databases, {@code #link:bucket:position} (issue #15819). An older
 * client reads one as {@code #link:bucket}, another record, so the server refuses to send them without it.
 */
public final class GrpcLinkedRIDs {
  public static final String               HEADER_NAME = "x-arcade-linked-rids";
  public static final Metadata.Key<String> HEADER      = Metadata.Key.of(HEADER_NAME, Metadata.ASCII_STRING_MARSHALLER);

  private GrpcLinkedRIDs() {
    // Utility class
  }
}

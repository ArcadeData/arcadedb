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
/* JavaCCOptions:MULTI=true,NODE_USES_PARSER=false,VISITOR=true,TRACK_TOKENS=true,NODE_PREFIX=O,NODE_EXTENDS=,NODE_FACTORY=,SUPPORT_USERTYPE_VISIBILITY_PUBLIC=true */
package com.arcadedb.remote.grpc;

import com.arcadedb.database.TransactionExplicitLock;
import com.arcadedb.remote.RemoteTransactionExplicitLock;

/**
 * Explicit lock on a transaction to lock buckets and types in pessimistic way.
 * This avoids the retry mechanism of default implicit locking.
 * <p>
 * The names it collects and the statement it sends are those of {@link RemoteTransactionExplicitLock}: this class used to carry a
 * copy of both, which kept sending unquoted names, and locks outside a transaction, after the HTTP client stopped (issue #14223).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class RemoteGrpcTransactionExplicitLock extends RemoteTransactionExplicitLock implements TransactionExplicitLock {

  public RemoteGrpcTransactionExplicitLock(final RemoteGrpcDatabase database) {
    super(database);
  }

  @Override
  public RemoteGrpcTransactionExplicitLock bucket(final String bucketName) {
    super.bucket(bucketName);
    return this;
  }

  @Override
  public RemoteGrpcTransactionExplicitLock type(final String typeName) {
    super.type(typeName);
    return this;
  }
}

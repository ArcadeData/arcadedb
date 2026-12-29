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

/**
 * The operations whose request or answer carries secrets, so that {@link PostApiTokenHandler#transportRefusal} checks the
 * connection first. The check is one; only its wording depends on the operation (issue #15716).
 */
enum SecretOperation {
  API_TOKEN_MINT("API tokens can only be minted", "mint", "the token", "Minting an API token"),
  SECURITY_EXPORT("The security document can only be exported", "export", "the document", "Exporting the security document"),
  SECURITY_IMPORT("The security document can only be imported", "import", "the document", "Importing a security document");

  /** The start of a refusal, up to the connections that are accepted. */
  final String requirement;
  /** What the request is called. */
  final String request;
  /** What would be readable on the wire. */
  final String secret;
  /** The start of the warning about an operation that goes on. */
  final String activity;

  SecretOperation(final String requirement, final String request, final String secret, final String activity) {
    this.requirement = requirement;
    this.request = request;
    this.secret = secret;
    this.activity = activity;
  }
}

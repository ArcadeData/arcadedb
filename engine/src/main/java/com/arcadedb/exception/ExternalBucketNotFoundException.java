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
package com.arcadedb.exception;

/**
 * A value of an EXTERNAL property is read or written and the bucket that holds it was not found when the database was opened: usually
 * {@code arcadedb.externalPropertyBucketPath} is not set to the directory the bucket was created in. It is not damage of the
 * record: the code that skips unreadable records and properties lets it through.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ExternalBucketNotFoundException extends DatabaseOperationException {
  public ExternalBucketNotFoundException(final String s) {
    super(s);
  }
}

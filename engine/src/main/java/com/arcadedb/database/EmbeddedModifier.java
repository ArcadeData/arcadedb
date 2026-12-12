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
package com.arcadedb.database;

import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

/**
 * Allows to get the document owner. This is usually used for embedded objects.
 *
 * @author Luca Garulli
 */
@ExcludeFromJacocoGeneratedReport
public interface EmbeddedModifier {
  Document getOwner();

  /**
   * Returns the most recent version, in the owner, of {@code current}: the document the property holds or, when the property
   * holds a list or a map, the element of it that is {@code current} or, failing that, equal to it.
   */
  EmbeddedDocument getEmbeddedDocument(EmbeddedDocument current);

  void setEmbeddedDocument(EmbeddedDocument current, EmbeddedDocument replacement);
}

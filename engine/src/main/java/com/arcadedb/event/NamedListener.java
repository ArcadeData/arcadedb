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
package com.arcadedb.event;

/**
 * A listener that has a name and is called in the order of the names: the registry that holds it inserts it before the first listener
 * with a greater name, instead of at the end. The listeners without a name (the ones a Java application registers) keep the order they
 * were registered in. The triggers of a type are named listeners, so they fire in alphabetical order by trigger name whatever the
 * order they were created or loaded in.
 */
public interface NamedListener {
  String getListenerName();
}

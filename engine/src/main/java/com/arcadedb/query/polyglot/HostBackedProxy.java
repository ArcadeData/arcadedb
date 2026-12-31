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
package com.arcadedb.query.polyglot;

import org.graalvm.polyglot.proxy.ProxyObject;

/**
 * A proxy that shows a script one Java object under other members than its own (a record with its properties as members). The script
 * holds the proxy, the Java code it calls wants the object: {@link GraalPolyglotEngine} hands a host method the
 * {@link #hostObject()} wherever a script passes the proxy as an argument, so {@code database.command(sql, record)} or
 * {@code other.set("ref", record)} receive the record and never the proxy.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public interface HostBackedProxy extends ProxyObject {
  /** The Java object the proxy stands for. */
  Object hostObject();
}

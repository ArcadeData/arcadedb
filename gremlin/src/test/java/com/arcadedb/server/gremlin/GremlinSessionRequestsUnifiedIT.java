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
package com.arcadedb.server.gremlin;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import org.apache.tinkerpop.gremlin.server.channel.UnifiedChannelizer;

/**
 * {@link GremlinSessionRequestsIT} on a Gremlin Server configured with TinkerPop's {@code UnifiedChannelizer} (legal
 * outside production mode). That channelizer has its own session handling and does not use the operation processors: a
 * session is served to every user there, under the type access of their group.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinSessionRequestsUnifiedIT extends GremlinSessionRequestsIT {
  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_MODE, "development");
    config.setValue("gremlin.channelizer", UnifiedChannelizer.class.getName());
  }

  @Override
  String sessionReadError() {
    return "User '" + DENIED_USER + "' is not allowed to";
  }

  @Override
  String sessionWriteError() {
    return "is not allowed to";
  }

  @Override
  String sessionIoError() {
    return "is not allowed to use the io() step";
  }
}

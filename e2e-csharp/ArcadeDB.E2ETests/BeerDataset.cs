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

using DotNet.Testcontainers.Builders;

namespace ArcadeDB.E2ETests;

/// <summary>The OpenBeer database the test containers import when they start.</summary>
public static class BeerDataset
{
    private const string ContainerDirectory = "/tmp/";

    // The copy CI downloads once for all the e2e suites. Without it, the server downloads the file while it starts
    private static readonly string? LocalCopy = Environment.GetEnvironmentVariable("ARCADEDB_E2E_DATASET")?.Trim();

    public static string Url => string.IsNullOrEmpty(LocalCopy)
        ? "https://github.com/ArcadeData/arcadedb-datasets/raw/main/orientdb/OpenBeer.gz"
        : $"file://{ContainerDirectory}{Path.GetFileName(LocalCopy)}";

    /// <summary>Makes the file <see cref="Url"/> names available in the container.</summary>
    public static ContainerBuilder WithBeerDataset(this ContainerBuilder builder) =>
        string.IsNullOrEmpty(LocalCopy) ? builder : builder.WithResourceMapping(new FileInfo(LocalCopy), ContainerDirectory);
}

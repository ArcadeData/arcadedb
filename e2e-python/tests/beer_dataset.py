#
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""The OpenBeer database the test containers import when they start."""

import os
from pathlib import Path

_IN_CONTAINER = "/tmp/OpenBeer.gz"

# The copy CI downloads once for all the e2e suites. Without it, the server downloads the file while it starts
_LOCAL_COPY = os.environ.get("ARCADEDB_E2E_DATASET", "")
if _LOCAL_COPY.isspace():
    _LOCAL_COPY = ""

BEER_DATASET_URL = (f"file://{_IN_CONTAINER}" if _LOCAL_COPY
                    else "https://github.com/ArcadeData/arcadedb-datasets/raw/main/orientdb/OpenBeer.gz")


def with_beer_dataset(container):
    """Make the file BEER_DATASET_URL names available in the container."""
    if not _LOCAL_COPY:
        return container
    if not os.path.isfile(_LOCAL_COPY):
        raise FileNotFoundError(f"ARCADEDB_E2E_DATASET is not a file: {_LOCAL_COPY}")
    # Copied, not mounted: a mount keeps the permissions of the host, which the user of the server may not satisfy
    return container.with_copy_into_container(Path(_LOCAL_COPY), _IN_CONTAINER)

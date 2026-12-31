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

"""Start of the ArcadeDB containers, shared by all the test modules."""

import time

import requests

STARTUP_TIMEOUT = 180
STARTUP_ATTEMPTS = 3


def wait_until_ready(container, timeout=STARTUP_TIMEOUT, attempts=STARTUP_ATTEMPTS):
    """
    Wait until the server of a started container is ready, for up to `timeout` seconds for each container.

    The server downloads the `beer` database while it starts, and exits when the download fails. Waiting longer does not help
    then, so a container that exited is replaced at once by a new one, up to `attempts` containers in total. A new one and not
    a restart: the failed import leaves an empty `beer` database behind. The log of a container that did not make it is part
    of the error.
    """
    for attempt in range(1, attempts + 1):
        exited = _wait(container, timeout)
        if not exited:
            return
        if attempt == attempts:
            raise RuntimeError(f"The container exited while starting, {attempts} times in a row\n{_logs(container)}")
        print(f"The container exited while starting (attempt {attempt} of {attempts}), starting a new one\n{_logs(container)}")
        container.stop()
        container.start()


def _wait(container, timeout):
    """Return False when the server is ready and True when the container exited. Raise TimeoutError after `timeout` seconds."""
    docker_container = container.get_wrapped_container()
    url = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        docker_container.reload()
        if docker_container.status in ("exited", "dead"):
            return True
        try:
            # Resolved here, as a container that exits meanwhile has no mapped port any more
            if url is None:
                url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(2480)}/api/v1/ready"
            if requests.get(url, timeout=2).status_code == 204:
                return False
        except (ConnectionError, requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            pass
        time.sleep(1)
    raise TimeoutError(f"The server was not ready at {url} within {timeout} seconds\n{_logs(container)}")


def _logs(container):
    stdout, stderr = container.get_logs()
    return (f"--- container stdout ---\n{stdout.decode(errors='replace')}\n"
            f"--- container stderr ---\n{stderr.decode(errors='replace')}")

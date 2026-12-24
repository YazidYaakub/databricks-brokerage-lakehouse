import os
import time

import pytest

from brokerage.local import local_spark

# collect() returns times in the machine's own time zone.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = local_spark(tmp_path_factory.mktemp("warehouse"))
    yield session
    session.stop()

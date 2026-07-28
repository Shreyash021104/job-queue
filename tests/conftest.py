import uuid

import pytest

from app.config import cfg
from app.db import Store


@pytest.fixture(scope="session")
def store():
    s = Store(cfg.database_url)
    s.migrate()
    yield s
    s.close()


@pytest.fixture
def q():
    """A unique queue name per test so tests are isolated from each other."""
    return "test-" + uuid.uuid4().hex[:8]

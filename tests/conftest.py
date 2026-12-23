import pytest

from fleet.warehouse import LocalWarehouse
from ml.train_local import build


@pytest.fixture(scope="session")
def warehouse():
    wh = LocalWarehouse()
    build(wh, days=3)
    return wh

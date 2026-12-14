from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


class FakeResponse:
    def __init__(self, text: str, status_code: int = 200):
        self.text = text
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class FakeSession:
    """Serves a CSV file page by page, honouring $limit/$offset like the Socrata API."""

    def __init__(self, csv_path: Path):
        lines = csv_path.read_text().splitlines()
        self.header, self.rows = lines[0], lines[1:]
        self.calls: list[dict] = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append(params)
        start, limit = params["$offset"], params["$limit"]
        page = self.rows[start:start + limit]
        return FakeResponse("\n".join([self.header, *page]) + "\n")


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture
def fake_session():
    return FakeSession

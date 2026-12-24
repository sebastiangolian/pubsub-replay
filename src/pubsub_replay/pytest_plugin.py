"""The ``replay_events`` fixture, available in every project that has pubsub-replay installed."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest


@pytest.fixture
def replay_events(request: pytest.FixtureRequest):
    """``pubsub_replay.replay_events`` that looks for the recording next to the test file."""
    from . import api

    def replay(recording: Any, target: Any, path: str = "/", **options: Any):
        if isinstance(recording, str | Path):
            recording = request.path.parent / recording
        return api.replay_events(recording, target, path, **options)

    return replay

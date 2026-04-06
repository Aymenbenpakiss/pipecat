import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


def test_audio_tap_processor_initializes():
    from dashboard.monitor import AudioTapProcessor

    tap = AudioTapProcessor(call_id="test-123")
    assert tap.call_id == "test-123"
    assert tap.is_muted is False
    assert tap.is_taken_over is False


def test_monitor_registry_add_remove():
    from dashboard.monitor import monitor_registry

    mock_ws = MagicMock()
    monitor_registry.add("call-1", mock_ws)
    assert "call-1" in monitor_registry._connections
    monitor_registry.remove("call-1", mock_ws)
    assert (
        "call-1" not in monitor_registry._connections
        or mock_ws not in monitor_registry._connections["call-1"]
    )

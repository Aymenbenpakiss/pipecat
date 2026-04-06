from unittest.mock import MagicMock

import pytest


@pytest.fixture
def mock_redis():
    r = MagicMock()
    r.llen.return_value = 0
    r.hgetall.return_value = {}
    return r


def test_enqueue_campaign_loads_leads(mock_redis):
    from dashboard.campaign_queue import enqueue_campaign

    lead_ids = [1, 2, 3, 4, 5]
    enqueue_campaign(mock_redis, campaign_id=10, lead_ids=lead_ids)
    assert mock_redis.rpush.call_count == 1
    args = mock_redis.rpush.call_args
    assert args[0][0] == "campaign:10:queue"
    assert len(args[0]) == 6  # key + 5 IDs
    mock_redis.hset.assert_called()


def test_dequeue_lead_returns_lead_id(mock_redis):
    mock_redis.rpoplpush.return_value = "42"
    from dashboard.campaign_queue import dequeue_lead

    lead_id = dequeue_lead(mock_redis, campaign_id=10)
    assert lead_id == 42
    mock_redis.rpoplpush.assert_called_once_with("campaign:10:queue", "campaign:10:processing")


def test_dequeue_lead_returns_none_when_empty(mock_redis):
    mock_redis.rpoplpush.return_value = None
    from dashboard.campaign_queue import dequeue_lead

    lead_id = dequeue_lead(mock_redis, campaign_id=10)
    assert lead_id is None


def test_complete_lead_removes_from_processing(mock_redis):
    from dashboard.campaign_queue import complete_lead

    complete_lead(mock_redis, campaign_id=10, lead_id=42)
    mock_redis.lrem.assert_called_once_with("campaign:10:processing", 0, "42")


def test_get_campaign_progress(mock_redis):
    mock_redis.llen.side_effect = lambda key: {
        "campaign:10:queue": 8,
        "campaign:10:processing": 2,
    }.get(key, 0)
    mock_redis.hgetall.return_value = {"calls_made": "5", "calls_answered": "3", "state": "active"}
    from dashboard.campaign_queue import get_campaign_progress

    progress = get_campaign_progress(mock_redis, campaign_id=10)
    assert progress["queued"] == 8
    assert progress["processing"] == 2
    assert progress["calls_made"] == 5
    assert progress["state"] == "active"

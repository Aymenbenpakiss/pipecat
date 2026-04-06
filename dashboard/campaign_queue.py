"""Redis queue operations for campaign execution."""

import os
from datetime import datetime, timezone
from typing import Optional

from loguru import logger


def get_redis_client():
    """Create and return a Redis client from environment configuration."""
    import redis

    redis_url = os.getenv("REDIS_URL", os.getenv("REDIS_PUBLIC_URL", ""))
    if not redis_url:
        raise RuntimeError("REDIS_URL not configured")
    return redis.from_url(redis_url, decode_responses=True)


def enqueue_campaign(r, campaign_id: int, lead_ids: list[int]) -> None:
    """Enqueue lead IDs for a campaign and initialize its status."""
    queue_key = f"campaign:{campaign_id}:queue"
    status_key = f"campaign:{campaign_id}:status"
    r.delete(queue_key, f"campaign:{campaign_id}:processing")
    if lead_ids:
        r.rpush(queue_key, *[str(lid) for lid in lead_ids])
    r.hset(
        status_key,
        mapping={
            "state": "active",
            "total_leads": str(len(lead_ids)),
            "calls_made": "0",
            "calls_answered": "0",
            "calls_converted": "0",
            "calls_failed": "0",
            "started_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    logger.info(f"Campaign {campaign_id}: enqueued {len(lead_ids)} leads")


def dequeue_lead(r, campaign_id: int) -> Optional[int]:
    """Pop the next lead from the queue into processing. Returns None if empty."""
    result = r.rpoplpush(f"campaign:{campaign_id}:queue", f"campaign:{campaign_id}:processing")
    if result is None:
        return None
    return int(result)


def complete_lead(r, campaign_id: int, lead_id: int) -> None:
    """Remove a lead from the processing list after completion."""
    r.lrem(f"campaign:{campaign_id}:processing", 0, str(lead_id))


def requeue_lead(r, campaign_id: int, lead_id: int) -> None:
    """Move a lead from processing back to the queue for retry."""
    r.lrem(f"campaign:{campaign_id}:processing", 0, str(lead_id))
    r.lpush(f"campaign:{campaign_id}:queue", str(lead_id))


def increment_stat(r, campaign_id: int, field: str, amount: int = 1) -> None:
    """Increment a campaign status counter by the given amount."""
    r.hincrby(f"campaign:{campaign_id}:status", field, amount)


def set_campaign_state(r, campaign_id: int, state: str) -> None:
    """Update the state field of a campaign's status hash."""
    r.hset(f"campaign:{campaign_id}:status", "state", state)


def get_campaign_progress(r, campaign_id: int) -> dict:
    """Return a dict with queue lengths, call stats, and campaign state."""
    status = r.hgetall(f"campaign:{campaign_id}:status")
    queued = r.llen(f"campaign:{campaign_id}:queue")
    processing = r.llen(f"campaign:{campaign_id}:processing")
    return {
        "queued": queued,
        "processing": processing,
        "total_leads": int(status.get("total_leads", 0)),
        "calls_made": int(status.get("calls_made", 0)),
        "calls_answered": int(status.get("calls_answered", 0)),
        "calls_converted": int(status.get("calls_converted", 0)),
        "calls_failed": int(status.get("calls_failed", 0)),
        "state": status.get("state", "unknown"),
        "started_at": status.get("started_at", ""),
    }


def drain_campaign(r, campaign_id: int) -> None:
    """Delete all queue and processing data and mark campaign completed."""
    r.delete(f"campaign:{campaign_id}:queue", f"campaign:{campaign_id}:processing")
    set_campaign_state(r, campaign_id, "completed")


def recover_processing(r, campaign_id: int) -> int:
    """Move all leads from processing back to the queue. Returns count recovered."""
    processing_key = f"campaign:{campaign_id}:processing"
    queue_key = f"campaign:{campaign_id}:queue"
    count = 0
    while True:
        item = r.rpoplpush(processing_key, queue_key)
        if item is None:
            break
        count += 1
    return count

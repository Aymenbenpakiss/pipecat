"""Campaign worker process — polls Redis for active campaigns and initiates outbound calls."""

import asyncio
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import httpx
from campaign_queue import (
    complete_lead,
    dequeue_lead,
    get_campaign_progress,
    get_redis_client,
    increment_stat,
    recover_processing,
    requeue_lead,
    set_campaign_state,
)
from loguru import logger

DASHBOARD_URL = os.getenv("DASHBOARD_URL", "http://localhost:7860")
WORKER_SHARED_SECRET = os.getenv("WORKER_SHARED_SECRET", "")

POLL_INTERVAL = 2  # seconds between poll cycles
HEARTBEAT_INTERVAL = 5  # seconds between heartbeats
HEARTBEAT_TTL = 10  # TTL for heartbeat key in Redis
MAX_CONCURRENT_CALLS = 10  # default concurrent call limit per campaign
MAX_DAILY_CALLS = 1000  # default daily call limit per campaign


class CampaignWorker:
    """Polls Redis for active campaigns and initiates outbound calls via the dashboard API."""

    def __init__(self):
        """Create Redis client, httpx async client, and initialize worker state."""
        self.redis = get_redis_client()
        self.http = httpx.AsyncClient(timeout=30.0)
        self.active_calls: dict[str, set[int]] = {}  # campaign_id -> set of lead_ids
        self._running = True
        self._shutdown_event = asyncio.Event()

    async def start(self):
        """Main entry point — recover from crashes, then run loops concurrently."""
        logger.info("Campaign worker starting")
        self._recover_all()
        try:
            await asyncio.gather(
                self._poll_loop(),
                self._result_listener(),
                self._heartbeat_loop(),
            )
        except asyncio.CancelledError:
            logger.info("Worker tasks cancelled")
        finally:
            await self._cleanup()

    def _recover_all(self):
        """On startup, scan for processing keys and move items back to queue (crash recovery)."""
        logger.info("Running crash recovery scan")
        cursor = "0"
        total_recovered = 0
        while True:
            cursor, keys = self.redis.scan(cursor=cursor, match="campaign:*:processing", count=100)
            for key in keys:
                # Extract campaign_id from key like "campaign:123:processing"
                parts = key.split(":")
                if len(parts) == 3:
                    try:
                        campaign_id = int(parts[1])
                        count = recover_processing(self.redis, campaign_id)
                        if count > 0:
                            logger.info(f"Recovered {count} leads for campaign {campaign_id}")
                            total_recovered += count
                    except (ValueError, Exception) as e:
                        logger.warning(f"Error recovering key {key}: {e}")
            if cursor == "0" or cursor == 0:
                break
        logger.info(f"Crash recovery complete: {total_recovered} leads recovered")

    async def _heartbeat_loop(self):
        """Write a heartbeat key to Redis every HEARTBEAT_INTERVAL seconds."""
        while self._running:
            try:
                self.redis.setex(
                    "worker:heartbeat",
                    HEARTBEAT_TTL,
                    datetime.now(timezone.utc).isoformat(),
                )
            except Exception as e:
                logger.error(f"Heartbeat failed: {e}")
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    async def _poll_loop(self):
        """Poll for active campaigns every POLL_INTERVAL seconds."""
        while self._running:
            try:
                await self._poll_campaigns()
            except Exception as e:
                logger.error(f"Poll error: {e}")
            await asyncio.sleep(POLL_INTERVAL)

    async def _poll_campaigns(self):
        """Check each active campaign and initiate calls if constraints allow."""
        # Find all campaign status keys
        cursor = "0"
        while True:
            cursor, keys = self.redis.scan(cursor=cursor, match="campaign:*:status", count=100)
            for key in keys:
                parts = key.split(":")
                if len(parts) != 3:
                    continue
                try:
                    campaign_id = int(parts[1])
                except ValueError:
                    continue

                status = self.redis.hgetall(key)
                if status.get("state") != "active":
                    continue

                # Check call window
                if not self._check_call_window(campaign_id):
                    continue

                # Check concurrent call limit
                active = self.active_calls.get(str(campaign_id), set())
                if len(active) >= MAX_CONCURRENT_CALLS:
                    continue

                # Check daily call limit
                progress = get_campaign_progress(self.redis, campaign_id)
                if progress["calls_made"] >= MAX_DAILY_CALLS:
                    logger.info(f"Campaign {campaign_id}: daily call limit reached")
                    continue

                # Dequeue a lead and initiate call
                lead_id = dequeue_lead(self.redis, campaign_id)
                if lead_id is None:
                    # Queue empty — check if processing is also empty
                    if progress["processing"] == 0:
                        logger.info(f"Campaign {campaign_id}: all leads processed, completing")
                        set_campaign_state(self.redis, campaign_id, "completed")
                    continue

                asyncio.create_task(self._initiate_call(campaign_id, lead_id))

            if cursor == "0" or cursor == 0:
                break

    async def _initiate_call(self, campaign_id: int, lead_id: int):
        """POST to the dashboard API to start an outbound call for a lead."""
        campaign_key = str(campaign_id)
        if campaign_key not in self.active_calls:
            self.active_calls[campaign_key] = set()
        self.active_calls[campaign_key].add(lead_id)

        try:
            headers = {}
            if WORKER_SHARED_SECRET:
                headers["Authorization"] = f"Bearer {WORKER_SHARED_SECRET}"

            response = await self.http.post(
                f"{DASHBOARD_URL}/api/leads/{lead_id}/call",
                json={"campaign_id": campaign_id},
                headers=headers,
            )
            if response.status_code == 200:
                logger.info(f"Campaign {campaign_id}: initiated call for lead {lead_id}")
                increment_stat(self.redis, campaign_id, "calls_made")
            else:
                logger.error(
                    f"Campaign {campaign_id}: call initiation failed for lead {lead_id} "
                    f"— status {response.status_code}: {response.text}"
                )
                requeue_lead(self.redis, campaign_id, lead_id)
                self.active_calls[campaign_key].discard(lead_id)
        except Exception as e:
            logger.error(f"Campaign {campaign_id}: call initiation error for lead {lead_id}: {e}")
            requeue_lead(self.redis, campaign_id, lead_id)
            self.active_calls[campaign_key].discard(lead_id)

    async def _result_listener(self):
        """Subscribe to Redis pubsub channel for call results."""
        import redis

        pubsub = self.redis.pubsub()
        pubsub.subscribe("campaign_call_results")
        logger.info("Subscribed to campaign_call_results channel")

        while self._running:
            try:
                message = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message["type"] == "message":
                    try:
                        data = json.loads(message["data"])
                        self._handle_call_result(data)
                    except (json.JSONDecodeError, Exception) as e:
                        logger.error(f"Error processing call result: {e}")
                else:
                    await asyncio.sleep(0.1)
            except Exception as e:
                logger.error(f"Result listener error: {e}")
                await asyncio.sleep(1)

        pubsub.unsubscribe()
        pubsub.close()

    def _handle_call_result(self, data: dict[str, Any]):
        """Update stats and clean up after a call completes."""
        campaign_id = data.get("campaign_id")
        lead_id = data.get("lead_id")
        result = data.get("result", "unknown")

        if campaign_id is None or lead_id is None:
            logger.warning(f"Incomplete call result data: {data}")
            return

        campaign_id = int(campaign_id)
        lead_id = int(lead_id)

        logger.info(f"Campaign {campaign_id}: call result for lead {lead_id} — {result}")

        # Update stats based on result
        if result == "answered":
            increment_stat(self.redis, campaign_id, "calls_answered")
        elif result == "converted":
            increment_stat(self.redis, campaign_id, "calls_answered")
            increment_stat(self.redis, campaign_id, "calls_converted")
        elif result == "failed":
            increment_stat(self.redis, campaign_id, "calls_failed")

        # Remove from active calls tracking
        campaign_key = str(campaign_id)
        if campaign_key in self.active_calls:
            self.active_calls[campaign_key].discard(lead_id)

        # Remove from processing list
        complete_lead(self.redis, campaign_id, lead_id)

    def _check_call_window(self, campaign_id: int) -> bool:
        """Check if the current time is within the campaign's call window.

        Returns True if within window or if no window is configured.
        """
        window_key = f"campaign:{campaign_id}:call_window"
        window = self.redis.hgetall(window_key)
        if not window:
            return True

        now = datetime.now(timezone.utc)
        current_hour = now.hour

        try:
            start_hour = int(window.get("start_hour", 0))
            end_hour = int(window.get("end_hour", 24))
            return start_hour <= current_hour < end_hour
        except (ValueError, TypeError):
            return True

    async def shutdown(self):
        """Graceful shutdown — stop polling, wait for active calls, recover processing items."""
        logger.info("Worker shutting down gracefully")
        self._running = False

        # Wait briefly for active calls to complete
        max_wait = 10  # seconds
        start = time.time()
        while time.time() - start < max_wait:
            total_active = sum(len(calls) for calls in self.active_calls.values())
            if total_active == 0:
                break
            logger.info(f"Waiting for {total_active} active calls to complete...")
            await asyncio.sleep(1)

        # Recover any remaining processing items
        self._recover_all()

        await self._cleanup()
        logger.info("Worker shutdown complete")

    async def _cleanup(self):
        """Close HTTP client."""
        await self.http.aclose()


async def main():
    """Create CampaignWorker, set up signal handlers, and run."""
    worker = CampaignWorker()
    loop = asyncio.get_running_loop()

    def signal_handler():
        logger.info("Received shutdown signal")
        asyncio.create_task(worker.shutdown())

    # Set up signal handlers (Unix only, skip on Windows)
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, signal_handler)
    except NotImplementedError:
        # Windows doesn't support add_signal_handler
        pass

    await worker.start()


if __name__ == "__main__":
    asyncio.run(main())

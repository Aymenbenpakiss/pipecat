"""Call monitoring — AudioTapProcessor and monitor WebSocket endpoints."""

import asyncio
import base64
import json
from typing import Optional

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from loguru import logger

from pipecat.frames.frames import (
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    LLMFullResponseEndFrame,
    LLMMessagesAppendFrame,
    LLMRunFrame,
    OutputAudioRawFrame,
    TranscriptionFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

router = APIRouter()


# ---------------------------------------------------------------------------
# Monitor Registry — tracks WebSocket connections + tap processors per call
# ---------------------------------------------------------------------------
class MonitorRegistry:
    """Tracks monitor WebSocket connections and AudioTapProcessor instances per call_id."""

    def __init__(self):
        """Initialize empty registry."""
        self._connections: dict[str, list[WebSocket]] = {}
        self._taps: dict[str, "AudioTapProcessor"] = {}

    def add(self, call_id: str, ws: WebSocket):
        """Register a monitor WebSocket for a call."""
        if call_id not in self._connections:
            self._connections[call_id] = []
        self._connections[call_id].append(ws)

    def remove(self, call_id: str, ws: WebSocket):
        """Unregister a monitor WebSocket for a call."""
        if call_id in self._connections:
            self._connections[call_id] = [c for c in self._connections[call_id] if c is not ws]
            if not self._connections[call_id]:
                del self._connections[call_id]

    def register_tap(self, call_id: str, tap: "AudioTapProcessor"):
        """Register an AudioTapProcessor for a call."""
        self._taps[call_id] = tap

    def unregister_tap(self, call_id: str):
        """Unregister an AudioTapProcessor for a call."""
        self._taps.pop(call_id, None)

    def get_tap(self, call_id: str) -> Optional["AudioTapProcessor"]:
        """Get the AudioTapProcessor for a call."""
        return self._taps.get(call_id)

    def get_connections(self, call_id: str) -> list[WebSocket]:
        """Get all monitor WebSocket connections for a call."""
        return self._connections.get(call_id, [])


monitor_registry = MonitorRegistry()


# ---------------------------------------------------------------------------
# AudioTapProcessor — inserted into the Pipecat pipeline
# ---------------------------------------------------------------------------
class AudioTapProcessor(FrameProcessor):
    """Pipeline processor that taps audio and transcription frames for monitoring.

    Copies audio and transcription frames to connected monitor WebSockets.
    Supports whisper (inject message into LLM), takeover (mute AI, send
    browser audio), and hangup.
    """

    def __init__(self, call_id: str, **kwargs):
        """Initialize the audio tap processor.

        Args:
            call_id: The call identifier for registry lookup.
            **kwargs: Additional arguments passed to FrameProcessor.
        """
        super().__init__(**kwargs)
        self.call_id = call_id
        self.is_muted = False
        self.is_taken_over = False
        monitor_registry.register_tap(call_id, self)

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process a frame, copying relevant data to monitors.

        Args:
            frame: The frame to process.
            direction: The direction of frame flow.
        """
        await super().process_frame(frame, direction)

        # Copy audio to monitors
        if isinstance(frame, OutputAudioRawFrame):
            if self.is_muted:
                # Suppress AI audio output during takeover
                return
            await self._send_audio_to_monitors(frame.audio, "agent")

        elif isinstance(frame, InputAudioRawFrame):
            await self._send_audio_to_monitors(frame.audio, "lead")

        elif isinstance(frame, TranscriptionFrame):
            await self._send_transcript_to_monitors(frame.text, "user", final=True)

        elif isinstance(frame, InterimTranscriptionFrame):
            await self._send_transcript_to_monitors(frame.text, "user", final=False)

        elif isinstance(frame, LLMFullResponseEndFrame):
            pass  # Could track LLM response end if needed

        # Always forward the frame
        await self.push_frame(frame, direction)

    async def handle_whisper(self, text: str):
        """Inject a developer message into the LLM context.

        Args:
            text: The whisper text to inject.
        """
        logger.info(f"Whisper to call {self.call_id}: {text}")
        frame = LLMMessagesAppendFrame(
            messages=[{"role": "developer", "content": text}],
            run_llm=True,
        )
        await self.push_frame(frame)

    def handle_takeover(self):
        """Take over the call — mute AI output."""
        logger.info(f"Takeover call {self.call_id}")
        self.is_taken_over = True
        self.is_muted = True
        asyncio.ensure_future(self._send_state_to_monitors())

    def handle_release(self):
        """Release takeover — unmute AI output."""
        logger.info(f"Release call {self.call_id}")
        self.is_taken_over = False
        self.is_muted = False
        asyncio.ensure_future(self._send_state_to_monitors())

    async def handle_hangup(self):
        """End the call by pushing an EndFrame."""
        logger.info(f"Hangup call {self.call_id}")
        await self.push_frame(EndFrame())

    async def inject_browser_audio(self, audio_bytes: bytes):
        """During takeover, push browser audio as output.

        Args:
            audio_bytes: Raw PCM audio bytes from the browser.
        """
        if not self.is_taken_over:
            return
        frame = OutputAudioRawFrame(
            audio=audio_bytes,
            sample_rate=8000,
            num_channels=1,
        )
        await self.push_frame(frame)

    async def _send_audio_to_monitors(self, audio: bytes, source: str):
        """Send audio data to all connected monitor WebSockets.

        Args:
            audio: Raw audio bytes.
            source: Either "agent" or "lead".
        """
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps(
            {
                "type": "audio",
                "source": source,
                "data": base64.b64encode(audio).decode("ascii"),
            }
        )
        await self._broadcast(msg, connections)

    async def _send_transcript_to_monitors(self, text: str, role: str, final: bool = True):
        """Send transcription data to all connected monitor WebSockets.

        Args:
            text: Transcription text.
            role: Speaker role ("user" or "assistant").
            final: Whether this is a final or interim transcription.
        """
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps(
            {
                "type": "transcript",
                "role": role,
                "text": text,
                "final": final,
            }
        )
        await self._broadcast(msg, connections)

    async def _send_state_to_monitors(self):
        """Send current tap state to all connected monitor WebSockets."""
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps(
            {
                "type": "state",
                "is_muted": self.is_muted,
                "is_taken_over": self.is_taken_over,
                "call_id": self.call_id,
            }
        )
        await self._broadcast(msg, connections)

    async def _broadcast(self, msg: str, connections: list[WebSocket]):
        """Broadcast a message to a list of WebSocket connections.

        Args:
            msg: JSON string to send.
            connections: List of WebSocket connections.
        """
        for ws in connections:
            try:
                await ws.send_text(msg)
            except Exception:
                logger.debug(f"Failed to send to monitor ws for {self.call_id}")

    def cleanup(self):
        """Unregister this tap from the monitor registry."""
        monitor_registry.unregister_tap(self.call_id)


# ---------------------------------------------------------------------------
# WebSocket endpoint — monitor a live call
# ---------------------------------------------------------------------------
@router.websocket("/ws/monitor/{call_id}")
async def monitor_ws(websocket: WebSocket, call_id: str):
    """WebSocket handler for monitoring a live call.

    Args:
        websocket: The WebSocket connection.
        call_id: The call to monitor.
    """
    await websocket.accept()
    monitor_registry.add(call_id, websocket)
    logger.info(f"Monitor connected for call {call_id}")

    # Send initial state
    tap = monitor_registry.get_tap(call_id)
    if tap:
        await websocket.send_text(
            json.dumps(
                {
                    "type": "state",
                    "is_muted": tap.is_muted,
                    "is_taken_over": tap.is_taken_over,
                    "call_id": call_id,
                }
            )
        )

    try:
        while True:
            raw = await websocket.receive_text()
            msg = json.loads(raw)
            action = msg.get("action")

            if not tap:
                tap = monitor_registry.get_tap(call_id)
            if not tap:
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "error",
                            "message": "No active tap for this call",
                        }
                    )
                )
                continue

            if action == "whisper":
                text = msg.get("text", "")
                if text:
                    await tap.handle_whisper(text)
            elif action == "takeover":
                tap.handle_takeover()
            elif action == "release":
                tap.handle_release()
            elif action == "hangup":
                await tap.handle_hangup()
            elif action == "audio":
                # Browser audio injection during takeover
                audio_b64 = msg.get("data", "")
                if audio_b64:
                    audio_bytes = base64.b64decode(audio_b64)
                    await tap.inject_browser_audio(audio_bytes)
            else:
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "error",
                            "message": f"Unknown action: {action}",
                        }
                    )
                )

    except WebSocketDisconnect:
        logger.info(f"Monitor disconnected for call {call_id}")
    except Exception as e:
        logger.error(f"Monitor WS error for {call_id}: {e}")
    finally:
        monitor_registry.remove(call_id, websocket)


# ---------------------------------------------------------------------------
# HTTP endpoint — hangup a call
# ---------------------------------------------------------------------------
@router.post("/api/calls/{call_id}/hangup")
async def hangup_call(call_id: str):
    """Hang up an active call.

    Args:
        call_id: The call to hang up.
    """
    # Try via tap processor first
    tap = monitor_registry.get_tap(call_id)
    if tap:
        await tap.handle_hangup()
        return {"status": "hangup_sent", "call_id": call_id}

    # Fall back to cancelling the pipeline task
    from agent import active_tasks

    task = active_tasks.get(call_id)
    if task:
        await task.cancel()
        return {"status": "task_cancelled", "call_id": call_id}

    return {"status": "not_found", "call_id": call_id}

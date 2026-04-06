"""AI Voice Agent - Pipecat bot logic for Twilio integration."""

import os
from dataclasses import dataclass
from typing import Optional

from loguru import logger

from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.cartesia.tts import CartesiaTTSService
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)


class AgentConfig:
    """Runtime configuration for the voice agent."""

    def __init__(self):
        """Initialize default agent configuration values."""
        self.system_prompt: str = (
            "You are a friendly and helpful AI phone assistant. "
            "Keep your responses concise and conversational since this is a phone call. "
            "Avoid using emojis, bullet points, or formatting that can't be spoken."
        )
        self.voice_id: str = "71a7ad14-091c-4e8e-a314-022ece01c121"  # Cartesia British Lady
        self.llm_model: str = "gpt-4o-mini"
        self.greeting: str = "Hello! How can I help you today?"

    def to_dict(self):
        """Return configuration as a dictionary."""
        return {
            "system_prompt": self.system_prompt,
            "voice_id": self.voice_id,
            "llm_model": self.llm_model,
            "greeting": self.greeting,
        }


# Global mutable config
agent_config = AgentConfig()


@dataclass
class CallParams:
    """Per-call configuration parameters for the voice agent pipeline."""

    system_prompt: str = ""
    voice_id: str = "71a7ad14-091c-4e8e-a314-022ece01c121"
    llm_model: str = "gpt-4o-mini"
    greeting: str = "Hello! How can I help you today?"
    tap_processor: Optional[FrameProcessor] = None
    call_id: str = ""


# Track active pipeline tasks for concurrent call control
active_tasks: dict[str, PipelineTask] = {}


async def run_twilio_bot(
    websocket, stream_sid: str, call_sid: str, params: Optional[CallParams] = None
):
    """Run the voice agent pipeline connected to a Twilio call.

    Args:
        websocket: The FastAPI WebSocket already accepted.
        stream_sid: Twilio Media Stream SID.
        call_sid: Twilio Call SID.
        params: Optional per-call configuration. When None, uses global agent_config.
    """
    if params is None:
        params = CallParams(
            system_prompt=agent_config.system_prompt,
            voice_id=agent_config.voice_id,
            llm_model=agent_config.llm_model,
            greeting=agent_config.greeting,
        )

    task_key = params.call_id or call_sid

    logger.info(f"Starting Twilio bot — stream={stream_sid} call={call_sid}")

    serializer = TwilioFrameSerializer(
        stream_sid=stream_sid,
        call_sid=call_sid,
        account_sid=os.getenv("TWILIO_ACCOUNT_SID", ""),
        auth_token=os.getenv("TWILIO_AUTH_TOKEN", ""),
    )

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
        ),
    )

    stt = DeepgramSTTService(api_key=os.getenv("DEEPGRAM_API_KEY", ""))

    tts = CartesiaTTSService(
        api_key=os.getenv("CARTESIA_API_KEY", ""),
        settings=CartesiaTTSService.Settings(voice=params.voice_id),
    )

    llm = OpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY", ""),
        settings=OpenAILLMService.Settings(
            model=params.llm_model,
            system_instruction=params.system_prompt,
        ),
    )

    context = LLMContext()
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer()),
    )

    # Build pipeline processors list, optionally inserting a tap processor
    pipeline_processors = [
        transport.input(),
        stt,
        user_aggregator,
        llm,
        tts,
    ]
    if params.tap_processor:
        pipeline_processors.append(params.tap_processor)
    pipeline_processors.append(transport.output())
    pipeline_processors.append(assistant_aggregator)

    pipeline = Pipeline(pipeline_processors)

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )
    active_tasks[task_key] = task

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Twilio client connected — sending greeting")
        if params.greeting:
            context.add_message({"role": "developer", "content": f"Say: {params.greeting}"})
            await task.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Twilio client disconnected")
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)
    await runner.run(task)

    active_tasks.pop(task_key, None)
    logger.info("Bot pipeline finished")

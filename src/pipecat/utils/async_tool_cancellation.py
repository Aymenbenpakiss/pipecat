#
# Copyright (c) 2024-2026, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Constants for the built-in async tool cancellation feature.

When an ``LLMService`` has functions registered with
``cancel_on_interruption=False`` (async tools), it automatically injects the
``cancel_async_tool_call`` tool and the instructions below into every inference
request so the LLM can cancel stale in-progress calls.
"""

from pipecat.adapters.schemas.function_schema import FunctionSchema

CANCEL_ASYNC_TOOL_NAME = "cancel_async_tool_call"

ASYNC_TOOL_CANCELLATION_INSTRUCTIONS = """ASYNC TOOL CANCELLATION:
Some tool calls run asynchronously in the background (they were called with \
cancel_on_interruption=False). If the user explicitly says they no longer need the result \
call cancel_async_tool_call with the tool_call_ids of the calls to cancel. \
This prevents stale results from interrupting the conversation."""

CANCEL_ASYNC_TOOL_SCHEMA = FunctionSchema(
    name=CANCEL_ASYNC_TOOL_NAME,
    description=(
        "Cancel one or more async tool calls that are no longer needed. "
        "Use this when the user user explicitly says they no longer need the result."
    ),
    properties={
        "tool_call_ids": {
            "type": "array",
            "items": {"type": "string"},
            "description": "The tool_call_id values of the async calls to cancel.",
        }
    },
    required=["tool_call_ids"],
)

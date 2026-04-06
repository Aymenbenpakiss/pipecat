"""Three-layer prompt assembly for outbound calls."""

from datetime import datetime
from typing import Optional


def build_outbound_prompt(
    assistant, lead, campaign=None, recent_calls: Optional[list] = None
) -> str:
    """Assemble a personalized system prompt for an outbound call.

    Combines the assistant's base prompt, optional campaign context,
    and lead-specific information including call history.

    Args:
        assistant: Assistant object with system_prompt and greeting attributes.
        lead: Lead object with contact and context attributes.
        campaign: Optional campaign object with a description attribute.
        recent_calls: Optional list of recent call log objects.

    Returns:
        Assembled prompt string.
    """
    sections = []
    sections.append(assistant.system_prompt)

    if campaign and campaign.description:
        sections.append(f"\n## Campaign Context\n{campaign.description}")

    lead_parts = []
    name = f"{lead.first_name} {lead.last_name}".strip()
    lead_parts.append(f"You are speaking with {name}.")

    if lead.title and lead.company:
        lead_parts.append(f"They are {lead.title} at {lead.company}.")
    elif lead.company:
        lead_parts.append(f"They work at {lead.company}.")
    elif lead.title:
        lead_parts.append(f"Their role is {lead.title}.")

    if lead.email:
        lead_parts.append(f"Email: {lead.email}.")

    if lead.notes:
        lead_parts.append(f"Notes: {lead.notes}")

    if lead.tags:
        lead_parts.append(f"Tags: {lead.tags}")

    if recent_calls:
        history_lines = []
        for call in recent_calls[:5]:
            date_str = call.started_at.strftime("%Y-%m-%d") if call.started_at else "unknown date"
            dur = f"{int(call.duration_seconds)}s" if call.duration_seconds else ""
            summary = call.summary or call.status
            history_lines.append(f"- {date_str} ({dur}): {summary}")
        lead_parts.append("Previous interactions:\n" + "\n".join(history_lines))

    sections.append("\n## Lead Information\n" + " ".join(lead_parts))
    return "\n".join(sections)

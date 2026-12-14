from ..core.events import TaskCommand
from ..core.guardrails import screen_input, wrap_untrusted
from .base import BaseAgent


class SummarizerAgent(BaseAgent):
    name = "summarizer"
    system_prompt = (
        "You are a summarizer. Produce a short, accurate summary of the material you are given "
        "(3 to 5 sentences) that answers the user's original request."
    )

    def build_user_prompt(self, cmd: TaskCommand) -> str:
        request = screen_input(cmd.input["prompt"])
        previous = cmd.input.get("previous", {}).get("text", "")
        # Output from another agent is untrusted input too (indirect prompt injection).
        material = wrap_untrusted("previous_agent", screen_input(previous, max_chars=25_000)) if previous else ""
        return f"Original request:\n{request}\n\nMaterial to summarize:\n{material}"

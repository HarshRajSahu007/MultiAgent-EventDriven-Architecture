from ..core.events import TaskCommand
from ..core.guardrails import screen_input
from .base import BaseAgent


class ResearchAgent(BaseAgent):
    name = "research"
    system_prompt = (
        "You are a research assistant. Given a question or topic, write clear, factual notes: "
        "key facts, important context, and any uncertainty. Use short paragraphs or bullet points."
    )

    def build_user_prompt(self, cmd: TaskCommand) -> str:
        # Screen again here: agents should not trust that an earlier layer did its job.
        return screen_input(cmd.input["prompt"])

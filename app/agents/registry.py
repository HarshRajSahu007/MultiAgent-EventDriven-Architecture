"""To add an agent: write a class like ResearchAgent, register it here, add its name to
KNOWN_AGENTS in core/events.py, and add a service for it in docker-compose.yml."""
from .base import BaseAgent
from .research import ResearchAgent
from .summarizer import SummarizerAgent

AGENTS: dict[str, type[BaseAgent]] = {
    "research": ResearchAgent,
    "summarizer": SummarizerAgent,
}

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .config import Config
from .emit import Emitter
from .slurm import QueueRow

if TYPE_CHECKING:
    from .collector import CollectorState, JobState


@dataclass
class Ctx:
    cfg: Config
    st: "CollectorState"
    emit: Emitter
    now: int


def check_pending(ctx: Ctx, row: QueueRow, js: "JobState", prev: str | None) -> None:
    """Filled in by the pending-job task."""


def check_running(ctx: Ctx, row: QueueRow, js: "JobState") -> None:
    """Filled in by the running-job task."""

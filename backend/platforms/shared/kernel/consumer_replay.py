from dataclasses import dataclass

from platforms.shared.kernel.errors import DataHubError


class ConsumerReplayConflict(DataHubError):
    code='CONSUMER_REPLAY_CONFLICT'
    status_code=409


class ConsumerReplayLeaseLost(RuntimeError):
    pass


@dataclass(frozen=True)
class ConsumerReplayBinding:
    replay_id:str
    delivery_id:str
    token:str
    generation:int

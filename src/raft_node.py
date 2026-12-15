from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional
import numpy as np


class NodeRole(str, Enum):
  FOLLOWER = "FOLLOWER"
  CANDIDATE = "CANDIDATE"
  LEADER = "LEADER"


@dataclass
class LogEntry:
  index: int
  term: int
  command: str
  key: str
  value: Optional[str] = None


@dataclass
class RaftNode:
  """Nodo individual de consenso Raft con log replicado y máquina de estados KV."""

  node_id: str
  rng_seed: int = 42
  current_term: int = 0
  voted_for: Optional[str] = None
  role: NodeRole = NodeRole.FOLLOWER
  log: list[LogEntry] = field(default_factory=list)
  commit_index: int = 0
  last_applied: int = 0
  kv_store: dict[str, str] = field(default_factory=dict)
  next_index: dict[str, int] = field(default_factory=dict)
  match_index: dict[str, int] = field(default_factory=dict)
  election_elapsed: int = 0
  election_timeout: int = 5
  is_isolated: bool = False

  def __post_init__(self):
    self._rng = np.random.default_rng(self.rng_seed)
    self.reset_election_timer()

  def reset_election_timer(self):
    self.election_elapsed = 0
    self.election_timeout = int(self._rng.integers(4, 10))

  @property
  def last_log_index(self) -> int:
    return self.log[-1].index if self.log else 0

  @property
  def last_log_term(self) -> int:
    return self.log[-1].term if self.log else 0

  def step_down(self, new_term: int):
    if new_term > self.current_term:
      self.current_term = new_term
      self.voted_for = None
    self.role = NodeRole.FOLLOWER
    self.reset_election_timer()

  def start_election(self) -> dict[str, Any]:
    self.current_term += 1
    self.role = NodeRole.CANDIDATE
    self.voted_for = self.node_id
    self.reset_election_timer()
    return {
        "candidate_id": self.node_id,
        "term": self.current_term,
        "last_log_index": self.last_log_index,
        "last_log_term": self.last_log_term,
    }

  def handle_vote_request(
      self,
      candidate_id: str,
      term: int,
      last_log_index: int,
      last_log_term: int,
  ) -> tuple[int, bool]:
    if self.is_isolated:
      return self.current_term, False

    if term < self.current_term:
      return self.current_term, False

    if term > self.current_term:
      self.step_down(term)

    # Verificar regla de completitud del log de Raft (Sección 5.4.1)
    log_up_to_date = (last_log_term > self.last_log_term) or (
        last_log_term == self.last_log_term and last_log_index >= self.last_log_index
    )

    can_vote = self.voted_for is None or self.voted_for == candidate_id
    if can_vote and log_up_to_date:
      self.voted_for = candidate_id
      self.reset_election_timer()
      return self.current_term, True

    return self.current_term, False

  def become_leader(self, peer_ids: list[str]):
    self.role = NodeRole.LEADER
    next_idx = self.last_log_index + 1
    self.next_index = {pid: next_idx for pid in peer_ids if pid != self.node_id}
    self.match_index = {pid: 0 for pid in peer_ids if pid != self.node_id}

  def append_client_command(self, command: str, key: str, value: Optional[str] = None) -> LogEntry:
    if self.role != NodeRole.LEADER:
      raise RuntimeError(f"Node {self.node_id} is not LEADER.")
    entry = LogEntry(
        index=self.last_log_index + 1,
        term=self.current_term,
        command=command.upper(),
        key=key,
        value=value,
    )
    self.log.append(entry)
    return entry

  def handle_append_entries(
      self,
      leader_id: str,
      term: int,
      prev_log_index: int,
      prev_log_term: int,
      entries: list[LogEntry],
      leader_commit: int,
  ) -> tuple[int, bool, int]:
    if self.is_isolated:
      return self.current_term, False, self.last_log_index

    if term < self.current_term:
      return self.current_term, False, self.last_log_index

    if term >= self.current_term:
      self.step_down(term)

    # Consistencia del prefijo del log
    if prev_log_index > 0:
      if prev_log_index > self.last_log_index:
        return self.current_term, False, self.last_log_index
      if self.log[prev_log_index - 1].term != prev_log_term:
        self.log = self.log[: prev_log_index - 1]
        return self.current_term, False, self.last_log_index

    # Replicar entradas nuevas eliminando conflictos si existen
    for entry in entries:
      if entry.index <= self.last_log_index:
        if self.log[entry.index - 1].term != entry.term:
          self.log = self.log[: entry.index - 1]
          self.log.append(entry)
      else:
        self.log.append(entry)

    if leader_commit > self.commit_index:
      self.commit_index = min(leader_commit, self.last_log_index)
      self.apply_committed_entries()

    return self.current_term, True, self.last_log_index

  def apply_committed_entries(self):
    while self.last_applied < self.commit_index:
      self.last_applied += 1
      entry = self.log[self.last_applied - 1]
      if entry.command == "SET":
        self.kv_store[entry.key] = entry.value or ""
      elif entry.command == "DELETE":
        self.kv_store.pop(entry.key, None)

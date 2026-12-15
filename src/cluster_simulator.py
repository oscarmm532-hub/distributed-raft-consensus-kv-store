from typing import Optional
import numpy as np
import pandas as pd
from raft_node import NodeRole, RaftNode


class RaftClusterSimulator:
  """Orquestador de clúster Raft con inyección de particiones de red y métricas."""

  def __init__(self, n_nodes: int = 5, seed: int = 42):
    self.n_nodes = n_nodes
    self.quorum = (n_nodes // 2) + 1
    self.nodes: dict[str, RaftNode] = {
        f"N{i}": RaftNode(node_id=f"N{i}", rng_seed=seed + i * 17)
        for i in range(1, n_nodes + 1)
    }
    self.tick_count = 0
    self.events_log: list[dict] = []
    self.metrics_history: list[dict] = []

  def set_partition(self, isolated_ids: list[str]):
    isolated_set = set(isolated_ids)
    for nid, node in self.nodes.items():
      node.is_isolated = nid in isolated_set

  def get_active_leader(self) -> Optional[RaftNode]:
    leaders = [
        n for n in self.nodes.values() if n.role == NodeRole.LEADER and not n.is_isolated
    ]
    if not leaders:
      return None
    leaders.sort(key=lambda x: x.current_term, reverse=True)
    return leaders[0]

  def _broadcast_append_entries(self, leader: RaftNode):
    peer_ids = [nid for nid in self.nodes if nid != leader.node_id]
    for pid in peer_ids:
      peer = self.nodes[pid]
      next_idx = leader.next_index.get(pid, leader.last_log_index + 1)
      prev_idx = next_idx - 1
      prev_term = leader.log[prev_idx - 1].term if prev_idx > 0 else 0
      entries_to_send = leader.log[prev_idx:]

      term, success, match_idx = peer.handle_append_entries(
          leader_id=leader.node_id,
          term=leader.current_term,
          prev_log_index=prev_idx,
          prev_log_term=prev_term,
          entries=entries_to_send,
          leader_commit=leader.commit_index,
      )

      if term > leader.current_term:
        leader.step_down(term)
        return

      if success:
        leader.match_index[pid] = match_idx
        leader.next_index[pid] = match_idx + 1
      elif not peer.is_isolated:
        leader.next_index[pid] = max(1, next_idx - 1)

    # Avanzar commitIndex si una mayoría replicó el índice N en el término actual
    for n_idx in range(leader.commit_index + 1, leader.last_log_index + 1):
      if leader.log[n_idx - 1].term != leader.current_term:
        continue
      replicated_count = 1 + sum(
          1 for pid in peer_ids if leader.match_index.get(pid, 0) >= n_idx
      )
      if replicated_count >= self.quorum:
        leader.commit_index = n_idx
        leader.apply_committed_entries()

  def _run_election_for(self, candidate: RaftNode):
    req = candidate.start_election()
    votes = 1  # Voto propio

    for pid, peer in self.nodes.items():
      if pid == candidate.node_id:
        continue
      resp_term, granted = peer.handle_vote_request(
          candidate_id=req["candidate_id"],
          term=req["term"],
          last_log_index=req["last_log_index"],
          last_log_term=req["last_log_term"],
      )
      if resp_term > candidate.current_term:
        candidate.step_down(resp_term)
        return
      if granted:
        votes += 1

    if votes >= self.quorum and candidate.role == NodeRole.CANDIDATE:
      candidate.become_leader(list(self.nodes.keys()))
      self.events_log.append({
          "tick": self.tick_count,
          "event": "LEADER_ELECTED",
          "detail": f"{candidate.node_id} won election in Term {candidate.current_term} ({votes}/{self.n_nodes} votes)",
      })
      self._broadcast_append_entries(candidate)

  def step_tick(self):
    self.tick_count += 1
    leader = self.get_active_leader()

    if leader is not None:
      self._broadcast_append_entries(leader)
      for node in self.nodes.values():
        if node.node_id != leader.node_id and not node.is_isolated:
          node.reset_election_timer()
    else:
      for node in self.nodes.values():
        if node.is_isolated:
          continue
        node.election_elapsed += 1
        if node.election_elapsed >= node.election_timeout:
          self._run_election_for(node)
          if self.get_active_leader() is not None:
            break

    self._record_snapshot()

  def submit_transaction(self, command: str, key: str, value: Optional[str] = None) -> bool:
    leader = self.get_active_leader()
    if leader is None:
      self.events_log.append({
          "tick": self.tick_count,
          "event": "WRITE_REJECTED",
          "detail": f"No active quorum leader available for {command} {key}",
      })
      return False

    entry = leader.append_client_command(command=command, key=key, value=value)
    self._broadcast_append_entries(leader)
    self._broadcast_append_entries(leader)  # Segunda ronda propaga commitIndex a seguidores
    committed = leader.commit_index >= entry.index
    self.events_log.append({
        "tick": self.tick_count,
        "event": "WRITE_COMMITTED" if committed else "WRITE_UNCOMMITTED",
        "detail": f"{command} {key}={value or ''} (idx={entry.index}, term={entry.term}) -> committed={committed}",
    })
    self._record_snapshot()
    return committed

  def _record_snapshot(self):
    max_term = max(n.current_term for n in self.nodes.values())
    max_commit = max(n.commit_index for n in self.nodes.values())
    healthy_nodes = sum(1 for n in self.nodes.values() if not n.is_isolated)
    leader = self.get_active_leader()
    self.metrics_history.append({
        "tick": self.tick_count,
        "max_term": max_term,
        "commit_index": max_commit,
        "healthy_nodes": healthy_nodes,
        "active_leader": leader.node_id if leader else "NONE",
    })

  def get_cluster_state_df(self) -> pd.DataFrame:
    rows = []
    for nid, n in self.nodes.items():
      rows.append({
          "node_id": nid,
          "status": "ISOLATED (PARTITIONED)" if n.is_isolated else "ONLINE",
          "role": n.role.value,
          "term": n.current_term,
          "log_length": n.last_log_index,
          "commit_index": n.commit_index,
          "last_applied": n.last_applied,
          "kv_keys": len(n.kv_store),
          "kv_snapshot": str(n.kv_store),
      })
    return pd.DataFrame(rows)


def run_benchmark_scenario(
    n_nodes: int = 5,
    isolated_nodes: Optional[list[str]] = None,
    custom_writes: Optional[list[tuple[str, str, str]]] = None,
):
  """Ejecuta una simulación multi-fase con elección, escrituras, partición y recuperación."""
  sim = RaftClusterSimulator(n_nodes=n_nodes, seed=42)

  # Fase 1: Elección inicial de líder
  for _ in range(10):
    sim.step_tick()
    if sim.get_active_leader() is not None:
      break

  # Fase 2: Replicación inicial de transacciones KV
  base_txs = [
      ("SET", "consensus_protocol", "Raft-v1"),
      ("SET", "quorum_threshold", str(sim.quorum)),
      ("SET", "cluster_region", "us-east-1"),
  ]
  for cmd, k, v in base_txs:
    sim.submit_transaction(cmd, k, v)

  # Fase 3: Inyectar partición de red seleccionada por el usuario
  if isolated_nodes:
    sim.set_partition(isolated_nodes)
    for _ in range(10):
      sim.step_tick()

  # Fase 4: Ejecutar escrituras adicionales bajo la topología actual
  if custom_writes:
    for cmd, k, v in custom_writes:
      sim.submit_transaction(cmd, k, v)

  return sim

# Distributed Raft Consensus Engine & Linearizable Key-Value Store

A fault-tolerant distributed systems simulation built with **Python**, **NumPy**, **Pandas**, **Matplotlib**, and **Streamlit** that implements the **Raft consensus protocol** (`FOLLOWER`, `CANDIDATE`, `LEADER` state transitions, randomized election timers, `RequestVote`, and `AppendEntries` log replication) coupled with a linearizable Key-Value state machine under network partition fault injection.

🚀 **Live Demo:** [Try the Distributed Raft Consensus Simulator Here](https://oscar-raft-consensus.streamlit.app/)

## Modular Consensus & Fault-Injection Architecture
```mermaid
flowchart LR
    A["Client KV Commands<br/>(SET / DELETE) & Fault Injector"] --> B["Cluster Simulator<br/>Network Partition & Quorum Router"]
    B --> C["Raft Leader Node<br/>Term Control & AppendEntries"]
    C --> D["Follower Nodes (N1..Nk)<br/>Log Prefix Check & Vote Safety"]
    D -->|Majority Quorum Replicated| E["Commit Index Advancement<br/>Linearizable KV State Machine"]
```

## Project Structure
* `src/raft_node.py` — Implements the core per-node Raft state machine, election timeout randomization, Section 5.4.1 log-completeness vote validation (`handle_vote_request`), log-prefix consistency resolution (`handle_append_entries`), and deterministic Key-Value state application.
* `src/cluster_simulator.py` — Orchestrates 5-node and 7-node clusters, executes logical ticks, enforces majority quorum commit rules, injects network partitions (`set_partition`), and records term/commit telemetry.
* `app.py` — Interactive Streamlit control plane for toggling node partitions, submitting `SET`/`DELETE` client writes, inspecting per-node replicated KV snapshots, and auditing protocol event logs.
* `requirements.txt` — Project dependencies.

## Key Technical Highlights
* **Strict Raft Log Safety & Split-Brain Protection:** Enforces majority quorum ($N/2 + 1$) before advancing `commit_index` and rejects partitioned minority writes when quorum is lost.
* **Log Completeness Election Guard:** Candidates only win leader elections if their log is at least as up-to-date (`last_log_term`, `last_log_index`) as a majority of peers, preventing stale leaders from overwriting committed entries.
* **Dynamic Partition & Recovery Simulation:** Allows real-time isolation of leaders or followers to observe term increments, re-elections, and log catch-up behavior.

<img width="932" height="413" alt="image" src="https://github.com/user-attachments/assets/1cf7677a-5602-4307-aa9a-a6902eeb7a71" />

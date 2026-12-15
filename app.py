import os
import sys
import matplotlib.pyplot as plt
import pandas as pd
import streamlit as st

sys.path.append(os.path.join(os.path.dirname(__file__), "src"))
from cluster_simulator import run_benchmark_scenario

st.set_page_config(
    page_title="Distributed Raft Consensus & KV Store", page_icon="🔗", layout="wide"
)

st.title("🔗 Distributed Raft Consensus Engine & Linearizable Key-Value Store")
st.markdown(
    "Fault-tolerant distributed systems simulation built with **Python**, **NumPy**,"
    " **Pandas**, **Matplotlib**, and **Streamlit** implementing full Raft leader"
    " election, quorum log replication (`AppendEntries`), and network partition fault injection."
)

with st.sidebar:
  st.header("Cluster Topology & Fault Injection")
  cluster_size = st.selectbox("Cluster Size (Nodes)", [5, 7], index=0)
  node_options = [f"N{i}" for i in range(1, cluster_size + 1)]
  isolated_selection = st.multiselect(
      "Partition / Isolate Nodes (Simulate Network Split)",
      options=node_options,
      default=["N1"],
      help="Isolate nodes to trigger leader re-election and observe quorum safety.",
  )

  st.divider()
  st.subheader("Client KV Write Transaction")
  tx_cmd = st.selectbox("Operation", ["SET", "DELETE"])
  tx_key = st.text_input("Key", value="active_model_version")
  tx_val = st.text_input("Value (for SET)", value="v4.2-calibrated")

sim = run_benchmark_scenario(
    n_nodes=cluster_size,
    isolated_nodes=isolated_selection,
    custom_writes=[(tx_cmd, tx_key.strip(), tx_val.strip())] if tx_key.strip() else None,
)

state_df = sim.get_cluster_state_df()
hist_df = pd.DataFrame(sim.metrics_history)
events_df = pd.DataFrame(sim.events_log)
leader = sim.get_active_leader()

m1, m2, m3, m4 = st.columns(4)
m1.metric("Active Quorum Leader", leader.node_id if leader else "NO QUORUM")
m2.metric("Current Raft Term", f"Term {state_df['term'].max()}")
m3.metric("Committed Log Index", f"{state_df['commit_index'].max()}")
m4.metric(
    "Online Quorum Status",
    f"{(state_df['status'] == 'ONLINE').sum()} / {cluster_size} (Need {sim.quorum})",
)

st.subheader("1. Cluster Node State & Replicated Key-Value Machine")
st.dataframe(state_df, use_container_width=True, hide_index=True)

st.divider()

col_left, col_right = st.columns([1.2, 1])

with col_left:
  st.subheader("2. Consensus Term & Commit Progression")
  fig, ax = plt.subplots(figsize=(6.4, 3.9), dpi=150)
  ax.step(
      hist_df["tick"],
      hist_df["commit_index"],
      where="post",
      linewidth=2.2,
      color="#2563eb",
      label="Committed Log Index",
  )
  ax.step(
      hist_df["tick"],
      hist_df["max_term"],
      where="post",
      linewidth=2.0,
      linestyle="--",
      color="#10b981",
      label="Cluster Election Term",
  )
  ax.set_xlabel("Cluster Logical Tick")
  ax.set_ylabel("Index / Term Counter")
  ax.set_title("Raft Log Commitment & Term Transitions", fontsize=10.8, fontweight="bold")
  ax.grid(True, linestyle="--", alpha=0.35)
  ax.legend(fontsize=8.5)
  plt.tight_layout()
  st.pyplot(fig)

with col_right:
  st.subheader("3. Protocol Audit & Consensus Event Log")
  st.dataframe(events_df, use_container_width=True, hide_index=True)

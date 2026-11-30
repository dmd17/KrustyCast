# Chaos runs on a local Kubernetes cluster

Issue #19, part of #10. Three `krusty-node` pods on a one-node
[kind](https://kind.sigs.k8s.io/) cluster, disturbed by
[Chaos Mesh](https://chaos-mesh.org/), with the `krusty-chaos` workload
and checker as a Job. It complements `crates/krusty-node/tests/processes.rs`,
which injects faults through a user-space UDP proxy on loopback: here the
faults are the kernel's (`tc netem`, I/O injection, clock offsets, CPU
stress) and they also hit client and consumer traffic.

Never run it alongside the E3 sweeps: it shares the machine.

## Setup

Needs Docker (with your user in the `docker` group), Helm, and in
`~/.local/bin`: kind v0.33.0 (Kubernetes 1.37.0) and kubectl v1.37.0.

```
deploy/chaos/run.sh up       # kind cluster krusty-chaos, Chaos Mesh 2.8.8, image krusty:chaos
deploy/chaos/run.sh image    # after changing the code: rebuild and load the image
deploy/chaos/run.sh down     # delete the cluster
```

## A run

```
deploy/chaos/run.sh run net-partition.yaml 60 300          # 60 s, 300 msg/s per publisher
TRACES=1 deploy/chaos/run.sh run pod-kill.yaml 30 30       # short, traces checked with TLC
deploy/chaos/run.sh run none 30 300                        # no faults
```

Each run starts from nothing (the namespace is deleted):
1. Services first, one per node (a ClusterIP that survives pod restarts)
   and one for the checker's feed; then the node configs, rendered with
   those IPs. A node's own `cluster.members` entry is `0.0.0.0` (it binds
   it); its peers are their Service IPs. Raft names senders by node id,
   so the source address of a peer's datagram does not matter.
2. The StatefulSet (a volume per node for the log and the trace) and the
   checker Job.
3. The experiment, from 10 s in until sending stops; then the checker
   waits up to `SETTLE` seconds (default 60) for everything to be
   answered, and checks.

The checker (`krusty-chaos`, the same code as tests/processes.rs) fails
the run if, at the end:
- a message is missing from the feed, or there twice;
- an ACCEPTED message is not at the position it was told, with its payload;
- the feed holds a message no publisher was told was accepted;
- a node serves a different stream (RECOVER from each node alone);
- the feed's timestamps went backwards;
- or, liveness, messages are still unanswered `SETTLE` seconds after
  sending stopped (it then reports how far each node's stream reaches).

The record goes to `$OUT` (default `bench/results/chaos/<date>-<experiment>`,
not in git): `result.txt` (the checker's RESULT line), `checker.log`, each
node's log (and its previous container's, after a restart) and restart
count, the experiment as applied and its status (`experiment-status.yaml`:
whether it was injected, and where), the namespace's events (pod kills),
the rendered configs, a timeline, and each node's cluster-shell trace.

## Traces

Each node appends its cluster-shell trace (`cluster.trace`) to its volume,
so it survives kills and restarts. With `TRACES=1` the run checks them
against `spec/tla/Cluster.tla` (`spec/tla/check-cluster-traces.sh`). TLC's
cost grows with a trace's length (#9): keep trace-checked runs to about
30 s at 30 msg/s. Raft traces against RaftKC will come with #2.

## Experiments (`experiments/`)

Chaos Mesh picks targets at random, so most faults land on followers: in
a first batch of 60 s runs, only partitions and pod kills changed the
leader, once each. So during a run, `run.sh` labels the pod that leads
`role=leader` and the others `role=follower`, every second (it reads
`raft_role` with `krusty-stat` in each pod), and the `leader-*`
experiments target the leader; a Schedule picks again each time it fires.

| File | Fault |
|---|---|
| net-partition | every 15 s, one node cut off both ways for 8 s |
| net-loss | 20% loss (correlated) on every node's traffic |
| net-delay | 10 ms delay with 20 ms jitter (reordering) |
| net-duplicate | 20% of packets duplicated |
| net-corrupt | 5% of packets corrupted below UDP |
| client-loss | 30% loss on the checker's traffic: SUBMITs, outcomes, the feed, RECOVER |
| pod-kill | every 10 s, one node pod killed (a process crash; its volume stays) |
| io-delay | 20 ms latency on half of the file operations under /data, one node |
| io-eio | EIO on 1% of file operations under /data, one node (storage errors are fatal: the node exits and restarts) |
| time-behind, time-ahead | one node's realtime clock 10 minutes off (entry timestamps come from the leader's wall clock, made monotonic) |
| cpu-stress | two CPU-burning workers in every node pod |
| leader-partition | every 15 s, the leader cut off both ways for 8 s |
| leader-kill | every 10 s, the leader killed |
| leader-loss | 30% loss on the first leader's traffic |
| leader-eio | EIO on 1% of the first leader's file operations |
| leader-clock | the first leader's clock 10 minutes ahead, then the leader killed every 15 s: later leaders must not put an earlier timestamp on the feed |

**Stuck experiments.** Chaos Mesh cannot recover a container that no
longer exists (TimeChaos on a pod killed since), and the experiment's
finalizer then blocks its deletion for ever. `run.sh` deletes experiments
with a timeout, then sets `experiment.chaos-mesh.org/cleanFinalizer=forced`,
and if that is not acted on (2.8.8, TimeChaos), clears the finalizers.

Not covered here: power loss (a pod kill keeps the page cache); that is in
tests/processes.rs.

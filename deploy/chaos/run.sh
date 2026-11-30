#!/usr/bin/env bash
# Chaos runs on a local kind cluster (issue #19). Never alongside the E3
# sweeps: it shares the machine.
#
#   deploy/chaos/run.sh up            kind cluster, Chaos Mesh, the image
#   deploy/chaos/run.sh image         rebuild the image (release binaries) and load it
#   deploy/chaos/run.sh run EXP [SECS] [RATE]
#                                     a fresh 3-node cluster, the checker, and
#                                     experiment EXP (a file in experiments/, or
#                                     "none") from 10 s in until sending stops
#   deploy/chaos/run.sh down          delete the kind cluster
#
# A run's record goes to $OUT (default bench/results/chaos/<date>-<exp>):
# the checker's output (its RESULT line decides the run), node logs
# (current and previous containers), the experiment as applied with its
# status and events, and each node's cluster-shell trace. TRACES=1 checks
# the traces against Cluster.tla (spec/tla/check-cluster-traces.sh; keep
# runs short: about 30 msg/s and 30 s).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
export PATH="$HOME/.local/bin:$PATH"
K="kubectl --context kind-krusty-chaos"
NS=krusty
CHAOS_MESH_VERSION=2.8.8

# Labels the pod that leads role=leader and the others role=follower, every
# second, so experiments can target the leader (a Schedule re-selects each
# time it fires). Runs in the background during a run.
label_roles() {
    while true; do
        for k in 0 1 2; do
            local r
            r=$($K -n $NS exec krusty-$k -- krusty-stat --file /dev/shm/krusty.stats 2>/dev/null \
                | awk '$1=="raft_role"{print $2}') || true
            if [ "$r" = 3 ]; then
                $K -n $NS label pod krusty-$k role=leader --overwrite >/dev/null 2>&1 || true
            elif [ -n "$r" ]; then
                $K -n $NS label pod krusty-$k role=follower --overwrite >/dev/null 2>&1 || true
            fi
        done
        sleep 1
    done
}

# Deletes chaos objects; Chaos Mesh cannot recover a container that no
# longer exists (e.g. TimeChaos on a pod that was killed since), and its
# finalizer then blocks deletion for ever: after 60 s, force it
# (experiment.chaos-mesh.org/cleanFinalizer=forced, then clear finalizers).
delete_chaos() { # kubectl delete arguments
    $K delete "$@" --wait=true --timeout=60s >/dev/null 2>&1 && return 0
    local kinds="networkchaos,podchaos,iochaos,timechaos,stresschaos,schedule"
    for o in $($K -n $NS get $kinds -o name 2>/dev/null); do
        $K -n $NS annotate "$o" experiment.chaos-mesh.org/cleanFinalizer=forced --overwrite >/dev/null 2>&1 || true
    done
    $K delete "$@" --wait=true --timeout=30s >/dev/null 2>&1 && return 0
    # The annotation is not always acted on (2.8.8, TimeChaos): clear the
    # finalizers.
    for o in $($K -n $NS get $kinds -o name 2>/dev/null); do
        $K -n $NS patch "$o" --type=merge -p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
    done
    $K delete "$@" --ignore-not-found --wait=true --timeout=30s >/dev/null 2>&1 || true
}

image() {
    (cd "$root" && cargo build -q --release -p krusty-node -p krusty-chaos --bins)
    local stage
    stage=$(mktemp -d)
    cp "$here/Dockerfile" "$stage/"
    for b in krusty-node krusty-admin krusty-stat krusty-chaos; do
        cp "$root/target/release/$b" "$stage/"
    done
    docker build -q -t krusty:chaos "$stage" >/dev/null
    rm -r -- "${stage:?}"
    kind load docker-image krusty:chaos --name krusty-chaos >/dev/null
    echo "image krusty:chaos loaded"
}

up() {
    if ! kind get clusters 2>/dev/null | grep -qx krusty-chaos; then
        kind create cluster --config "$here/kind.yaml"
    fi
    if ! helm --kube-context kind-krusty-chaos status chaos-mesh -n chaos-mesh >/dev/null 2>&1; then
        helm repo add chaos-mesh https://charts.chaos-mesh.org >/dev/null 2>&1 || true
        helm repo update chaos-mesh >/dev/null
        helm --kube-context kind-krusty-chaos install chaos-mesh chaos-mesh/chaos-mesh \
            -n chaos-mesh --create-namespace --version "$CHAOS_MESH_VERSION" \
            --set chaosDaemon.runtime=containerd \
            --set chaosDaemon.socketPath=/run/containerd/containerd.sock \
            --set dashboard.create=false --wait --timeout 10m
    fi
    image
}

run() {
    local exp=${1:?experiment file in experiments/, or none}
    local secs=${2:-60} rate=${3:-300} settle=${SETTLE:-60}
    local name
    name=$(basename "$exp" .yaml)
    local out=${OUT:-$root/bench/results/chaos/$(date +%Y%m%d-%H%M%S)-$name}
    mkdir -p "$out"
    echo "run $name: ${secs}s at ${rate} msg/s per publisher -> $out"

    # A fresh cluster: no state from earlier runs (chaos objects first, in
    # case one is stuck on its finalizer).
    if $K get namespace $NS >/dev/null 2>&1; then
        delete_chaos -n $NS networkchaos,podchaos,iochaos,timechaos,stresschaos,schedule --all
    fi
    $K delete namespace $NS --ignore-not-found --wait=true >/dev/null
    $K create namespace $NS >/dev/null
    $K apply -f "$here/services.yaml" >/dev/null
    local ip=()
    for n in 1 2 3; do
        ip[n]=$($K -n $NS get service krusty-$n -o jsonpath='{.spec.clusterIP}')
    done
    local checker
    checker=$($K -n $NS get service krusty-checker -o jsonpath='{.spec.clusterIP}')
    local cm
    cm=$(mktemp -d)
    for n in 1 2 3; do
        local members=()
        for m in 1 2 3; do
            if [ "$m" = "$n" ]; then
                members+=("\"$m@0.0.0.0:7002\"")
            else
                members+=("\"$m@${ip[m]}:7002\"")
            fi
        done
        cat > "$cm/node$n.toml" <<EOF
# Rendered by deploy/chaos/run.sh: peers by their Service IPs; a node binds
# its own entry, so it is 0.0.0.0.
ingress = "0.0.0.0:7000"
recovery = "0.0.0.0:7001"
feed = "$checker:7900"
stream_id = 1
metrics = "/dev/shm/krusty.stats"

[storage]
dir = "/data/log"
durability = "a"
snapshot_every = 2000

[cluster]
id = $n
members = [$(IFS=,; echo "${members[*]}")]
trace = "/data/node.trace"
EOF
    done
    $K -n $NS create configmap krusty-config --from-file="$cm" >/dev/null
    cp "$cm"/node*.toml "$out/"
    rm -r -- "${cm:?}"
    sed -e "s|RUN_INGRESS|${ip[1]}:7000,${ip[2]}:7000,${ip[3]}:7000|" \
        -e "s|RUN_RECOVERY|${ip[1]}:7001,${ip[2]}:7001,${ip[3]}:7001|" \
        -e "s|RUN_RATE|$rate|" -e "s|RUN_SECS|$secs|" -e "s|RUN_SETTLE|$settle|" \
        "$here/cluster.yaml" | $K apply -f - >/dev/null
    $K -n $NS rollout status statefulset/krusty --timeout=180s >/dev/null
    $K -n $NS wait --for=condition=Ready pod -l app=krusty-checker --timeout=120s >/dev/null
    label_roles &
    LABELLER=$!
    trap 'kill "$LABELLER" 2>/dev/null || true' EXIT
    local t0
    t0=$(date +%s)
    echo "$(date -u +%FT%TZ) cluster and checker up" | tee "$out/timeline.log"

    # The experiment, from 10 s in until sending stops.
    if [ "$exp" != none ]; then
        sleep 10
        $K apply -f "$here/experiments/$exp" >/dev/null
        cp "$here/experiments/$exp" "$out/experiment.yaml"
        echo "$(date -u +%FT%TZ) applied $exp" | tee -a "$out/timeline.log"
        sleep $((secs - (($(date +%s) - t0))))
        $K get -f "$here/experiments/$exp" -o yaml > "$out/experiment-status.yaml" 2>&1 || true
        delete_chaos -f "$here/experiments/$exp"
        echo "$(date -u +%FT%TZ) removed $exp" | tee -a "$out/timeline.log"
    fi
    $K -n $NS wait --for=condition=Complete job/krusty-checker --timeout=$((secs + settle + 120))s >/dev/null 2>&1 \
        || $K -n $NS wait --for=condition=Failed job/krusty-checker --timeout=5s >/dev/null 2>&1 || true
    echo "$(date -u +%FT%TZ) checker done" | tee -a "$out/timeline.log"
    kill "$LABELLER" 2>/dev/null || true

    # The record.
    $K -n $NS logs job/krusty-checker > "$out/checker.log" 2>&1 || true
    $K -n $NS get events --sort-by=.lastTimestamp > "$out/events.txt" 2>&1 || true
    $K get events -A --field-selector involvedObject.namespace=$NS --sort-by=.lastTimestamp \
        > /dev/null 2>&1 || true
    for k in 0 1 2; do
        local n=$((k + 1))
        $K -n $NS logs krusty-$k > "$out/node$n.log" 2>&1 || true
        $K -n $NS logs krusty-$k --previous > "$out/node$n.previous.log" 2>/dev/null || rm -f "$out/node$n.previous.log"
        $K -n $NS get pod krusty-$k -o jsonpath='{.status.containerStatuses[0].restartCount}' \
            > "$out/node$n.restarts" 2>/dev/null || true
        $K -n $NS cp "krusty-$k:/data/node.trace" "$out/node$n.trace" >/dev/null 2>&1 \
            || echo "node $n: no trace copied" | tee -a "$out/timeline.log"
    done
    local result
    result=$(grep '^RESULT' "$out/checker.log" || echo "RESULT FAIL no result line")
    echo "$result" | tee "$out/result.txt"
    if [ "${TRACES:-0}" = 1 ]; then
        "$root/spec/tla/check-cluster-traces.sh" "$out" | tee "$out/traces.txt"
    fi
    case "$result" in "RESULT ok"*) ;; *) return 1 ;; esac
}

case "${1:-}" in
    up) up ;;
    image) image ;;
    run) shift; run "$@" ;;
    down) kind delete cluster --name krusty-chaos ;;
    *) sed -n '2,20p' "$0"; exit 2 ;;
esac

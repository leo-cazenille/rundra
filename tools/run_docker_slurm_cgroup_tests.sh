#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
fixture="$root/tests/system/docker_slurm"
compose_file="$fixture/compose-cgroup.yaml"
temporary=$(mktemp -d "${TMPDIR:-/tmp}/rundra-slurm-cgroup.XXXXXX")
diagnostics=${RUNDRA_DOCKER_SLURM_CGROUP_DIAGNOSTICS:-$temporary/diagnostics}
compose=(docker compose --file "$compose_file")
started=false

if [[ -z ${DOCKER_HOST:-} && -S /run/user/"$(id -u)"/docker.sock ]]; then
  export DOCKER_HOST="unix:///run/user/$(id -u)/docker.sock"
fi

capture_diagnostics() {
  local exit_code=$?
  if [[ $exit_code -ne 0 ]]; then
    mkdir -p "$diagnostics"
    if [[ -d $temporary/probes ]]; then
      cp -R "$temporary/probes" "$diagnostics/" || true
    fi
    {
      docker info 2>&1 || true
      printf '\n--- compose ps ---\n'
      "${compose[@]}" ps --all 2>&1 || true
      printf '\n--- compose logs ---\n'
      "${compose[@]}" logs --no-color 2>&1 || true
      printf '\n--- nodes ---\n'
      "${compose[@]}" exec -T controller scontrol show nodes 2>&1 || true
      printf '\n--- jobs ---\n'
      "${compose[@]}" exec -T controller squeue --all 2>&1 || true
      "${compose[@]}" exec -T controller scontrol show job --oneliner 2>&1 || true
    } >"$diagnostics/docker-slurm-cgroup.log"
    printf 'Docker Slurm cgroup diagnostics: %s\n' "$diagnostics" >&2
  fi
  if [[ $started == true ]]; then
    "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  fi
  if [[ $exit_code -eq 0 || $diagnostics != "$temporary/diagnostics" ]]; then
    rm -rf "$temporary"
  fi
  exit "$exit_code"
}
trap capture_diagnostics EXIT

base_image=${RUNDRA_DOCKER_SLURM_IMAGE:-rundra-slurm-system:local}
if ! docker image inspect "$base_image" >/dev/null 2>&1; then
  if [[ -n ${RUNDRA_DOCKER_SLURM_IMAGE:-} ]]; then
    docker pull "$base_image"
  else
    docker build --tag "$base_image" --file "$fixture/Dockerfile" "$fixture"
  fi
fi

export RUNDRA_DOCKER_SLURM_CGROUP_IMAGE=${RUNDRA_DOCKER_SLURM_CGROUP_IMAGE:-rundra-slurm-cgroup-system:local}
docker build \
  --build-arg "BASE_IMAGE=$base_image" \
  --tag "$RUNDRA_DOCKER_SLURM_CGROUP_IMAGE" \
  --file "$fixture/Dockerfile.cgroup" \
  "$fixture"

capabilities=$(docker run --rm --privileged \
  --entrypoint /bin/sh "$RUNDRA_DOCKER_SLURM_CGROUP_IMAGE" -c '
    test "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs || exit 10
    grep -qw memory /sys/fs/cgroup/cgroup.controllers || exit 11
    grep -qw cpu /sys/fs/cgroup/cgroup.controllers || exit 12
    grep -qw cpuset /sys/fs/cgroup/cgroup.controllers || exit 13
    mkdir /sys/fs/cgroup/rundra-cgroup-probe || exit 14
    rmdir /sys/fs/cgroup/rundra-cgroup-probe
    printf supported
  ') || {
    printf '%s\n' \
      'Docker must provide a privileged private cgroup-v2 namespace with a writable memory controller.' >&2
    exit 1
  }
[[ $capabilities == supported ]]

export RUNDRA_DOCKER_SLURM_CGROUP_SLURM_CONF="$temporary/slurm.conf"
export RUNDRA_DOCKER_STATE="$temporary/state"
mkdir -p "$RUNDRA_DOCKER_STATE"
ssh-keygen -q -t ed25519 -N '' -f "$RUNDRA_DOCKER_STATE/id_ed25519"
sed \
  -e 's|^ProctrackType=.*|ProctrackType=proctrack/cgroup|' \
  -e 's|^TaskPlugin=.*|TaskPlugin=task/cgroup|' \
  -e 's|^JobAcctGatherType=.*|JobAcctGatherType=jobacct_gather/cgroup|' \
  -e 's|NodeName=compute\[1-2\]|NodeName=compute1|' \
  -e 's|^MinJobAge=.*|MinJobAge=300|' \
  "$fixture/slurm.conf" >"$RUNDRA_DOCKER_SLURM_CGROUP_SLURM_CONF"
if ! grep -q '^MinJobAge=' "$RUNDRA_DOCKER_SLURM_CGROUP_SLURM_CONF"; then
  printf 'MinJobAge=300\n' >>"$RUNDRA_DOCKER_SLURM_CGROUP_SLURM_CONF"
fi

"${compose[@]}" up --detach --no-build
started=true

ready=false
for _ in $(seq 1 60); do
  if "${compose[@]}" exec -T controller scontrol ping 2>/dev/null | grep -q 'UP' \
    && "${compose[@]}" exec -T controller scontrol show node compute1 2>/dev/null \
      | grep -Eq 'State=(IDLE|MIXED|ALLOCATED)'; then
    ready=true
    break
  fi
  sleep 1
done
if [[ $ready != true ]]; then
  printf 'Docker Slurm cgroup cluster did not become ready.\n' >&2
  exit 1
fi

port=$("${compose[@]}" port controller 22)
port=${port##*:}
ssh_ready=false
for _ in $(seq 1 30); do
  if ssh-keyscan -p "$port" 127.0.0.1 >"$temporary/known_hosts" 2>/dev/null; then
    ssh_ready=true
    break
  fi
  sleep 1
done
if [[ $ssh_ready != true ]]; then
  printf 'Docker Slurm controller SSH service did not become ready.\n' >&2
  exit 1
fi

cat >"$temporary/ssh_config" <<EOF
Host docker-slurm-cgroup
    HostName 127.0.0.1
    Port $port
    User rundra
    IdentityFile $RUNDRA_DOCKER_STATE/id_ed25519
    IdentitiesOnly yes
    BatchMode yes
    StrictHostKeyChecking yes
    UserKnownHostsFile $temporary/known_hosts
EOF
chmod 0600 "$temporary/ssh_config" "$RUNDRA_DOCKER_STATE/id_ed25519"

cat >"$temporary/targets.yaml" <<EOF
version: 1
targets:
  docker-slurm-cgroup:
    transport:
      type: ssh
      host: docker-slurm-cgroup
      executable: /usr/bin/ssh
      config_file: $temporary/ssh_config
    scheduler: {type: slurm}
    staging: {type: rsync}
    container: {type: apptainer}
    workspace: /workspace
EOF

# Leave the ordinary scale fixture's smaller per-task request unchanged.
sed 's/^  memory: .*/  memory: 128MiB/' "$fixture/experiment.yaml" >"$temporary/experiment.yaml"
grep -qx '  memory: 128MiB' "$temporary/experiment.yaml"

run_probe() {
  local name=$1 pressure=$2 expected_exit=$3 expected_state=$4 expected_native=$5
  local probe="$temporary/probes/$name" run_exit=0 run_id job_id state= observation
  mkdir -p "$probe"
  cp "$fixture/config.yaml" "$probe/config.yaml"
  printf '\nmemory_pressure: %s\n' "$pressure" >>"$probe/config.yaml"
  uv run rundr run "$temporary/experiment.yaml" \
    --config "$probe/config.yaml" \
    --seed 0 \
    --target docker-slurm-cgroup \
    --targets-file "$temporary/targets.yaml" \
    --source-root "$fixture" \
    --destination "$temporary/retrieved-$name" \
    --data-dir "$temporary/records" \
    --json >"$probe/run.json" 2>"$probe/run.stderr" || run_exit=$?

  if ! read -r run_id job_id < <(python3 - "$probe/run.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    run = json.load(source)["run"]
print(run["run_id"], run["scheduler_job_ids"][0])
PY
  ); then
    cat "$probe/run.stderr" "$probe/run.json" >&2
    return 1
  fi

  # Capture native evidence before any assertion, even for an unexpected timeout.
  for _ in $(seq 1 90); do
    observation=$("${compose[@]}" exec -T controller \
      scontrol show job --oneliner "$job_id" 2>>"$probe/slurm.stderr") || true
    printf '%s\n' "$observation" >>"$probe/slurm.log"
    state=$(sed -n 's/.*JobState=\([^ ]*\).*/\1/p' <<<"$observation")
    case "$state" in
      PENDING*|RUNNING*|COMPLETING*|CONFIGURING*|'') sleep 1 ;;
      *) break ;;
    esac
  done
  uv run rundr logs "$run_id" --data-dir "$temporary/records" --json \
    >"$probe/logs.json" 2>"$probe/logs.stderr" || true
  uv run rundr status "$run_id" --data-dir "$temporary/records" --json \
    >"$probe/status.json"

  python3 - "$probe" "$run_exit" "$state" "$expected_exit" "$expected_state" "$expected_native" <<'PY'
import json
import sys
from pathlib import Path

directory, run_exit, slurm, expected_exit, expected_state, expected_native = sys.argv[1:]
probe = Path(directory)
run = json.loads((probe / "run.json").read_text(encoding="utf-8"))["run"]
status = json.loads((probe / "status.json").read_text(encoding="utf-8"))["status"]
task, = status["task_details"]
observed = (run_exit, run["state"], task["state"], task["native_state"], slurm)
expected = (expected_exit, expected_state, expected_state, expected_native, expected_native)
print(
    f"{probe.name}: run={run['run_id']} job={run['scheduler_job_ids'][0]} "
    f"cli_exit={run_exit} run_state={run['state']} task={task['state']} "
    f"native={task['native_state']} slurm={slurm} task_exit={task['exit_code']}"
)
if observed != expected:
    raise SystemExit(f"{probe.name}: expected {expected}, observed {observed}")
if expected_native == "OUT_OF_MEMORY" and not run.get("task_exit_codes"):
    raise SystemExit("Missing Rundra OOM task exit code")
PY
}

run_probe control false 0 SUCCEEDED COMPLETED
run_probe pressure true 2 FAILED OUT_OF_MEMORY
printf 'Docker Slurm cgroup test passed.\n'

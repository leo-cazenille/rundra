#!/bin/sh
set -eu

report_memory() {
    printf 'cgroup probe: stage=%s path=%s\n' "$1" "$cgroup" >&2
    for counter in memory.max memory.current memory.peak memory.events; do
        if [ -r "$cgroup/$counter" ]; then
            printf '%s: ' "$counter" >&2
            cat "$cgroup/$counter" >&2
        fi
    done
}

run_memory_probe() {
    cgroup_path=$(awk -F: '$1 == "0" { print $3 }' /proc/self/cgroup)
    cgroup="/sys/fs/cgroup${cgroup_path%/}"
    # Slurm can enforce the limit above the task's leaf cgroup.
    while [ "$cgroup" != /sys/fs/cgroup ] && [ "$(cat "$cgroup/memory.max")" = max ]; do
        cgroup=${cgroup%/*}
    done
    test -r "$cgroup/memory.events"
    report_memory "$1"
    [ "$1" = pressure ] || return 0

    # One 256 MiB read faults in twice the allocation without a fork storm.
    allocator_exit=0
    dd if=/dev/zero of=/dev/null bs=268435456 count=1 || allocator_exit=$?
    report_memory after-pressure
    printf 'cgroup probe: allocator exit=%s\n' "$allocator_exit" >&2
    # Only Slurm's OUT_OF_MEMORY state is evidence of enforcement.
    exit 97
}

config=$2
seed=$4
case $(awk '$1 == "memory_pressure:" {print $2}' "$config") in
    false) run_memory_probe control ;;
    true) run_memory_probe pressure ;;
esac
failure_seed=$(awk '$1 == "failure_seed:" {print $2}' "$config")
sleep_seconds=$(awk '$1 == "sleep_seconds:" {print $2}' "$config")
test "$sleep_seconds" = 0 || sleep "$sleep_seconds"
mkdir -p /workspace/output/results
printf '{"host":"%s","seed":%s}\n' "$(hostname)" "$seed" \
    > /workspace/output/results/result.json
test "$seed" -ne "$failure_seed" || exit 23

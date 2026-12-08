#!/usr/bin/env bash
# Build the declared helpers requested by the admitted E2E plan.
# kuasar-helper-selection: positional-v1
set -euo pipefail
[ "$#" -ge 2 ] || { echo 'usage: build-e2e-helpers.sh ARCH OUTPUT [HELPER ...]' >&2; exit 2; }
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
arch="$1"; output="$2"; shift 2
case "$arch" in x86_64|aarch64) ;; *) exit 2 ;; esac
[ "$#" -gt 0 ] || set -- usage-probe lifecycle-probe cgroup-fork-probe artifact-ref launch-recovery \
    dirty-memory-guest memorycompare memorybaseline cloud-hypervisor-compat live-bind
declare -A selected=()
targets=()
for helper in "$@"; do
    [ -z "${selected[$helper]:-}" ] || exit 2
    case "$helper" in
        usage-probe|lifecycle-probe|cgroup-fork-probe|artifact-ref|launch-recovery|dirty-memory-guest|memorycompare|memorybaseline|live-bind)
            targets+=("e2e-$helper") ;;
        cloud-hypervisor-compat) ;;
        *) exit 2 ;;
    esac
    selected[$helper]=1
done
if [ "${#targets[@]}" -gt 0 ]; then
    make -C "$ROOT" "TARGET_ARCH=$arch" "E2E_FIXTURE_DIR=$output" "${targets[@]}"
fi
if [ -n "${selected[cloud-hypervisor-compat]:-}" ]; then
    bash "$ROOT/scripts/build-compat-ch.sh" "$arch" "$output"
fi

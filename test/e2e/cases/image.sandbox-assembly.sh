#!/usr/bin/env bash
# e2e-requires: ["docker","kvm"]
# Image-to-Sandbox-E assembly produces direct EROFS artifacts without a VM.
set -euo pipefail

source "${E2E_LIB:?E2E_LIB is required}/common.sh"
SANDBOXER_LIB="$E2E_LIB/sandboxer"
source "$SANDBOXER_LIB/tarstream.sh"

: "${E2E_WORKSPACE:?E2E_WORKSPACE is required}"
: "${WORK:?WORK is required}"
: "${OUT:?OUT is required}"
: "${E2E_IMAGE:?E2E_IMAGE is required}"

require_root
require_kvm
for command in docker grep mkfs.ext4 python3 timeout truncate; do
    require_command "$command"
done
for binary in sandbox-ctl cloud-hypervisor flatten-ctl; do
    require_binary "$binary"
done
for file in sandbox-runtime.bundle vmlinux; do
    [ -f "$BIN/$file" ] || e2e_fail "missing prepared product: $file"
done
docker image inspect "$E2E_IMAGE" >/dev/null 2>&1 || e2e_fail "prepared E2E_IMAGE is not loaded: $E2E_IMAGE"

mkdir -p "$WORK" "$OUT" "$WORK/run" "$WORK/base"
RUN_ROOT="$WORK/run"
BASE_ROOT="$WORK/base"
ROOT_IMAGE="$WORK/root.img"
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$ROOT_IMAGE" --no-progress
ROOT_REF=$(plaintext_tarstream_ref "$ROOT_IMAGE")
TEMPLATE="$WORK/upper-template.ext4"
truncate -s 512M "$TEMPLATE"
mkfs.ext4 -q -F -O ^has_journal "$TEMPLATE"

cat >"$WORK/assembly.yaml" <<EOF
resources: { capacity: { cpu: 1, memory: 512MiB }, allocatable: { cpu: 1, memory: 512MiB } }
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
  cmdline: "console=hvc0 printk.time=1"
  root:
    base: $ROOT_REF
    overlay: { diff_template: file://$TEMPLATE }
launch: { exec: /bin/true, restart: never }
EOF

ASSEMBLY_OUT="$OUT/assembly"
mkdir -p "$ASSEMBLY_OUT"
"$BIN/sandbox-ctl" publish --from "$ROOT_IMAGE" --config "$WORK/assembly.yaml" --output "$ASSEMBLY_OUT" --mode bundle --json \
    >"$OUT/assembly-publish.json"
ASSEMBLY_E=$(python3 - "$OUT/assembly-publish.json" "$ASSEMBLY_OUT" <<'PY'
import json, os, sys
raw = json.load(open(sys.argv[1]))["sandboxRef"]
assert raw.startswith("file://"), raw
name = raw.removeprefix("file://")
assert "/" not in name and chr(92) not in name, name
assert "@manifest:" not in name, name
assert open(os.path.join(sys.argv[2], name.split("@")[0]), "rb").read(4) != b"PK" + bytes([3,4]), name
print("file://" + os.path.join(sys.argv[2], name))
PY
)
[ -z "$(find "$ASSEMBLY_OUT" -type l -print -quit)" ] || e2e_fail "publication created an alias"
"$BIN/sandbox-ctl" info --json "$ASSEMBLY_E" >"$WORK/assembly.json"
python3 - "$WORK/assembly.json" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1], encoding='utf-8'))
root = cfg['Boot']['Root']
overlay = root.get('Overlay') or {}
if root.get('Base') != 'self' or root.get('BaseFromRefs'):
    raise SystemExit(f'assembled E does not use direct EROFS self base: {root!r}')
if overlay.get('Base') or overlay.get('BaseFromRefs'):
    raise SystemExit(f'assembled E unexpectedly retained lower overlay refs: {overlay!r}')
PY

# Missing a formatted writable upper is a config/disk preflight error. Record
# whether the VMM wrapper was ever entered; failure after CH start is too late.
CH_MARKER="$WORK/ch-started"
CH_WRAPPER="$WORK/cloud-hypervisor-marker"
cat >"$CH_WRAPPER" <<EOF
#!/bin/sh
touch "$CH_MARKER"
exec "$BIN/cloud-hypervisor" "\$@"
EOF
chmod 0755 "$CH_WRAPPER"
cat >"$WORK/missing-upper.yaml" <<EOF
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
  root: { overlay: {} }
EOF
if "$BIN/sandbox-ctl" run --from "$ASSEMBLY_E" --config "$WORK/missing-upper.yaml" --sandbox-id assembly-reject \
    --ch-binary "$CH_WRAPPER" --run-root "$RUN_ROOT" --base-root "$BASE_ROOT" >"$OUT/missing-upper.log" 2>&1; then
    e2e_fail "direct EROFS run accepted a missing writable upper"
fi
[ ! -e "$CH_MARKER" ] || e2e_fail "missing writable upper failed only after Cloud Hypervisor started"
grep -qE 'diff_template|mountable|formatted|upper' "$OUT/missing-upper.log" \
    || { cat "$OUT/missing-upper.log" >&2; e2e_fail "missing-upper error lacked field context"; }

cat >"$WORK/host.yaml" <<EOF
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
  root: { overlay: { diff_template: file://$TEMPLATE } }
launch:
  exec: /bin/sh
  args: ["-c", "echo ASSEMBLY-RUN-OK"]
  restart: never
EOF
# Keep app stdout separate from console/diagnostics, which can interleave writes.
# File routing appends, so discard output from any earlier attempt first.
APP_STDOUT="$OUT/assembly-run.stdout"
: >"$APP_STDOUT"
if ! timeout -k 10s 90 "$BIN/sandbox-ctl" run --from "$ASSEMBLY_E" --config "$WORK/host.yaml" --sandbox-id assembly-run \
    --ch-binary "$BIN/cloud-hypervisor" --run-root "$RUN_ROOT" --base-root "$BASE_ROOT" \
    --stdout-to "$APP_STDOUT" >"$OUT/assembly-run.log" 2>&1; then
    tail -n 100 "$APP_STDOUT" "$OUT/assembly-run.log" >&2 || true
    e2e_fail "direct EROFS run --from failed"
fi
grep -qxF 'ASSEMBLY-RUN-OK' "$APP_STDOUT" \
    || { tail -n 100 "$APP_STDOUT" "$OUT/assembly-run.log" >&2 || true; e2e_fail "assembled Sandbox E did not start its cold app"; }

echo "PASS image.sandbox-assembly.sh"

# Sourced by checkpoint.sh. All DNS traffic stays in its private netns.
network_files_setup() {
    case "$GVISOR_TEST_NETWORK_FILES" in
        preserve|refresh|modified|overmount|legacy) ;;
        *) echo "bad GVISOR_TEST_NETWORK_FILES" >&2; return 2;;
    esac
    local i
    for i in 0 1 2; do ip -n "$NETNS" addr add "198.51.100.1$i/32" dev lo; done
    "${NETCMD[@]}" python3 -I -u - >"$WORK/dns.log" 2>&1 <<'PY' &
import select, socket
servers = {}
for i in range(3):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("198.51.100.1" + str(i), 53))
    servers[s] = i
while True:
    for s in select.select(list(servers), [], [])[0]:
        data, peer = s.recvfrom(4096)
        name = b"\x05audit\x07fixture\x07invalid\x00"
        if peer[0] not in ("192.0.2.2", "198.51.100.2") or data[12:12+len(name)].lower() != name:
            continue
        q = data[12:12+len(name)+4]
        answer = b""
        if q[-4:] == b"\x00\x01\x00\x01":
            answer = bytes.fromhex("c00c00010001000000000004") + socket.inet_aton("192.0.2.1" + str(servers[s]))
        header = data[:2] + bytes.fromhex("81800001") + bytes([0, int(bool(answer)), 0, 0, 0, 0])
        s.sendto(header + q + answer, peer)
PY
    DNS_PEER=$!
}

network_files_prepare() {
    local n=$1 config="$WORK/network-files.yaml" expected="" rc=0
    if ((n == 0)); then
        cat >"$config" <<'YAML'
ephemeral_files:
  - path: /etc/hosts
    content: "127.0.1.1 epoch-0\n"
  - path: /etc/resolv.conf
    content: "nameserver 198.51.100.10\n"
    read_only: true
YAML
        return
    fi
    if [[ $GVISOR_TEST_NETWORK_FILES == preserve ]]; then echo '{}' >"$config"; return; fi
    cat >"$config" <<YAML
restore:
  network_files:
    hosts: "127.0.1.1 epoch-$n\n"
    resolv_conf: "nameserver 198.51.100.1$n\n"
YAML
    case "$GVISOR_TEST_NETWORK_FILES" in
        modified) expected='managed content changed';;
        overmount) expected='managed binding changed';;
        legacy) expected='unknown type';;
        *) return;;
    esac
    # A rejected request must leave this same checkpoint and TAP retryable.
    local rejected=("${START[@]}")
    if [[ $RECONFIGURE == wildcard && $n == 1 ]]; then rejected+=(--sentry-reconfigure-network); fi
    timeout -k 3 25 "${NETCMD[@]}" "$CTL" run "${rejected[@]}" --restore "$SNAPSHOT" \
        --config "$WORK/host.yaml:$config" --run-id "rejected-$n" >"$WORK/rejected-$n.log" 2>&1 || rc=$?
    [[ $rc -gt 0 && $rc -lt 124 ]]
    grep -aFq "$expected" "$WORK/rejected-$n.log"
    echo '{}' >"$config"
}

network_files_verify() {
    local n=$1 expected=0 hosts
    if [[ $GVISOR_TEST_NETWORK_FILES == refresh ]]; then expected=$n; fi
    [[ $(guest hostname) == "epoch-$n" ]]
    hosts="127.0.1.1 epoch-$expected"
    if [[ $GVISOR_TEST_NETWORK_FILES == modified ]]; then
        if ((n == 0)); then guest sh -ec 'echo user-managed >/etc/hosts'; fi
        hosts=user-managed
    elif [[ $GVISOR_TEST_NETWORK_FILES == overmount ]] && ((n == 0)); then
        # The primary sees another inode with the original bytes. The
        # outer init still owns and sees its original read-only projection.
        guest sh -ec '/bin/busybox cp /etc/resolv.conf /tmp/private-resolv
            /bin/busybox mount -o bind /tmp/private-resolv /etc/resolv.conf'
    fi
    [[ $(guest cat /etc/hosts) == "$hosts" ]]
    [[ $(guest cat /etc/resolv.conf) == "nameserver 198.51.100.1$expected" ]]
    if [[ $GVISOR_TEST_NETWORK_FILES != overmount ]]; then
        if guest sh -ec 'echo modified >/etc/resolv.conf' 2>/dev/null; then return 1; fi
    fi
    guest nslookup audit.fixture.invalid. | grep -F "192.0.2.1$expected"
    echo "PASS network files $GVISOR_TEST_NETWORK_FILES generation $n"
}

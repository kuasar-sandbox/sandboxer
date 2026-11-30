#!/usr/bin/env python3
"""Measure both directions of a prepared sandbox's TAP using ordinary UDP frames."""

import argparse
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import time

BANDWIDTH = 128 * 1024
PPS = 300
OFFERED_PPS = 1500
WARMUP = 2.0
SECONDS = 4.0


def udp_socket(address):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 64 * 1024)
    sock.bind((address, 0))
    sock.setblocking(False)
    return sock


def exchange(sock, peer, payload):
    start = time.monotonic()
    measurement_start = start + WARMUP
    end = measurement_start + SECONDS
    next_send = start
    received = sent = send_backpressure = 0
    while time.monotonic() < end:
        now = time.monotonic()
        if now >= next_send:
            count = min(32, int((now - next_send) * OFFERED_PPS) + 1)
            for _ in range(count):
                try:
                    sock.sendto(payload, peer)
                    sent += 1
                except BlockingIOError:
                    send_backpressure += 1
            next_send += count / OFFERED_PPS
            # A delayed process must not compensate with an unbounded burst.
            if now - next_send > 0.1:
                next_send = now
        now = time.monotonic()
        readable, _, _ = select.select(
            [sock], [], [], max(0.0, min(end - now, next_send - now, 0.01)))
        if readable:
            for _ in range(256):
                try:
                    data, sender = sock.recvfrom(65536)
                except BlockingIOError:
                    break
                received_at = time.monotonic()
                if (measurement_start <= received_at < end
                        and sender == peer and data == payload):
                    received += 1
    return {
        "received_packets": received,
        "payload_bytes": received * len(payload),
        "seconds": SECONDS,
        "pps": received / SECONDS,
        "payload_bytes_per_second": received * len(payload) / SECONDS,
        "sent_packets_including_warmup": sent,
        "send_backpressure": send_backpressure,
    }


def guest(config):
    payload = bytes.fromhex(config["payload"])
    with udp_socket(config["guest_ip"]) as sock:
        print(json.dumps({"ready_port": sock.getsockname()[1]}), flush=True)
        result = exchange(sock, (config["host_ip"], config["host_port"]), payload)
        print(json.dumps(result), flush=True)


def host(args):
    payload = (os.urandom(16) + bytes(args.payload_size))[:args.payload_size]
    with udp_socket(args.host_ip) as sock:
        config = {
            "host_ip": args.host_ip, "host_port": sock.getsockname()[1],
            "guest_ip": args.guest_ip, "payload": payload.hex(),
        }
        command = [
            args.sandbox_ctl, "exec", "--sandbox-id", args.sandbox_id,
            "--run-root", args.run_root, "--", "python3", "-u", "-c",
            Path(__file__).read_text(), "--guest", json.dumps(config),
        ]
        process = subprocess.Popen(command, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True)
        try:
            if not select.select([process.stdout], [], [], 30)[0]:
                raise RuntimeError("guest UDP receiver did not become ready")
            ready = json.loads(process.stdout.readline())
            host_result = exchange(sock, (args.guest_ip, ready["ready_port"]), payload)
            output, errors = process.communicate(timeout=15)
            if process.returncode:
                raise RuntimeError(f"guest UDP probe exited {process.returncode}: {errors[-4000:]}")
            guest_result = json.loads(output)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    result = {
        "mode": args.mode, "payload_size": args.payload_size,
        "offered_pps_per_direction": OFFERED_PPS, "warmup_seconds": WARMUP,
        "configured_bandwidth_per_direction": BANDWIDTH if args.mode in ("bandwidth", "pps") else 0,
        "configured_pps_per_direction": 10 if args.mode == "low-pps" else PPS if args.mode != "unlimited" else 0,
        "guest_to_host": host_result, "host_to_guest": guest_result,
    }
    if args.mode == "low-pps":
        # Characterize CH's known discrete-packet/cooldown boundary without
        # claiming that this very low requested rate is a strict upper bound.
        for direction in ("guest_to_host", "host_to_guest"):
            result[direction]["observed_to_requested_pps"] = result[direction]["pps"] / 10
        result["assertion"] = {"nonzero_traffic": True, "scope": "low-PPS characterization"}
        Path(args.output).write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, sort_keys=True), flush=True)
        if any(result[direction]["received_packets"] == 0
               for direction in ("guest_to_host", "host_to_guest")):
            raise RuntimeError("low-PPS observation received no traffic")
        return
    if args.mode == "bandwidth":
        # IPv4/UDP + Ethernet + CH's virtio header are charged in addition to
        # payload. The 100 ms ordinary cooldown can admit one final frame per
        # cycle; twelve frames/s also allow measurement-window edges.
        lower = 0.70 * BANDWIDTH * args.payload_size / (args.payload_size + 54)
        upper = BANDWIDTH + 12 * args.payload_size
        metric = "payload_bytes_per_second"
    elif args.mode == "pps":
        lower, upper = 0.70 * PPS, PPS + 12
        metric = "pps"
    else:
        lower, upper = 2 * PPS, 2 * OFFERED_PPS
        metric = "pps"
    result["assertion"] = {"metric": metric, "lower": lower, "upper": upper}
    Path(args.output).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, sort_keys=True), flush=True)
    for direction in ("guest_to_host", "host_to_guest"):
        observed = result[direction][metric]
        if not lower <= observed <= upper:
            raise RuntimeError(
                f"{args.mode} {direction}: {metric}={observed}, expected [{lower}, {upper}]")
        if args.mode == "unlimited" and result[direction]["payload_bytes_per_second"] < 2 * BANDWIDTH:
            raise RuntimeError(f"restore retained a bandwidth ceiling in {direction}")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--guest":
        guest(json.loads(sys.argv[2]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--sandbox-ctl", required=True)
        parser.add_argument("--sandbox-id", required=True)
        parser.add_argument("--run-root", required=True)
        parser.add_argument("--host-ip", required=True)
        parser.add_argument("--guest-ip", required=True)
        parser.add_argument("--payload-size", type=int, choices=(64, 1200), required=True)
        parser.add_argument("--mode", choices=("bandwidth", "pps", "low-pps", "unlimited"), required=True)
        parser.add_argument("--output", required=True)
        host(parser.parse_args())

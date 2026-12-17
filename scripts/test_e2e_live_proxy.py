#!/usr/bin/env python3
"""Exercise Live disk relay shutdown with idle TCP peers, without a VM."""
from pathlib import Path
import socket
import threading
import unittest


class LiveProxyTest(unittest.TestCase):
    def test_disconnect_wakes_both_idle_peers(self):
        case = Path(__file__).resolve().parents[1] / "test/e2e/cases/snapshot.live-publish.sh"
        text = case.read_text()
        start = text.index("def slow_proxy(")
        scope = {"socket": socket, "threading": threading, "event": lambda *args, **kwargs: None}
        exec(text[start:text.index("def disk_latency(", start)], scope)

        with socket.socket() as source:
            source.bind(("127.0.0.1", 0))
            source.listen()
            source.settimeout(5)
            endpoint = f"tcp:127.0.0.1:{source.getsockname()[1]}"
            address, stop = scope["slow_proxy"](endpoint, "idle")
            self.addCleanup(stop)
            with socket.create_connection(("127.0.0.1", int(address.rsplit(":", 1)[1])), timeout=5) as reader:
                peer, _ = source.accept()
                with peer:
                    peer.settimeout(5)
                    # Both relays have forwarded data. Neither peer will write
                    # again or initiate shutdown on the proxy's behalf.
                    reader.sendall(b"r")
                    self.assertEqual(peer.recv(1), b"r")
                    peer.sendall(b"s")
                    self.assertEqual(reader.recv(1), b"s")
                    stop()
                    self.assertEqual(reader.recv(1), b"")
                    self.assertEqual(peer.recv(1), b"")


if __name__ == "__main__":
    unittest.main()

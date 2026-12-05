import io
from pathlib import Path
import tarfile
import tempfile
import unittest

from checkpoint_tar import open_carrier


def fixture(path, extents=((0, 64),), logical=64, extra=False, packed_adjustment=0):
    # Valid GNU sparse 1.0 framing. The marker body also has a zero signed
    # tar-header checksum: treating it as a header creates a phantom empty name.
    entries = list(extents) + [(logical, 0)]
    mapping = (str(len(entries)) + "\n" + "".join(f"{off}\n{size}\n" for off, size in entries)).encode()
    mapping += b"\0" * (-len(mapping) % 512)
    packed = b"a" * sum(size for _, size in extents)
    with tarfile.open(path, "w", format=tarfile.PAX_FORMAT) as archive:
        header = tarfile.TarInfo("GNUSparseFile.0/sandbox")
        header.size = len(mapping) + len(packed)
        header.pax_headers = {
            "GNU.sparse.major": "1", "GNU.sparse.minor": "0",
            "GNU.sparse.name": "sandbox", "GNU.sparse.realsize": str(logical),
            "path": header.name, "size": str(header.size + packed_adjustment),
        }
        archive.addfile(header, io.BytesIO(mapping + packed))
        marker = tarfile.TarInfo(".kuasar.digest.fixture")
        marker.size = 40
        body = bytearray(40)
        body[7:11] = bytes((64, 128, 128, 192))
        archive.addfile(marker, io.BytesIO(body))
        if extra:
            other = tarfile.TarInfo("unexpected")
            other.size = 1
            archive.addfile(other, io.BytesIO(b"x"))


class CheckpointTarTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "carrier.tar"

    def test_marker_is_a_real_member_not_a_phantom_header(self):
        fixture(self.path)
        with open_carrier(self.path) as archive:
            members = archive.getmembers()
            self.assertEqual([m.name for m in members], ["sandbox", ".kuasar.digest.fixture"])
            self.assertEqual(archive.extractfile(members[0]).read(), b"a" * 64)

    def test_multiple_sparse_map_blocks_and_holes(self):
        fixture(self.path, [(n * 2, 1) for n in range(128)], 256)
        with open_carrier(self.path) as archive:
            members = archive.getmembers()
            self.assertEqual([m.name for m in members], ["sandbox", ".kuasar.digest.fixture"])
            self.assertEqual(archive.extractfile(members[0]).read(), b"a\0" * 128)

    def test_extra_payload_remains_visible_to_strict_case_assertion(self):
        fixture(self.path, extra=True)
        with open_carrier(self.path) as archive:
            payloads = [m for m in archive if m.isfile() and not m.name.startswith(".kuasar.")]
            self.assertEqual([m.name for m in payloads], ["sandbox", "unexpected"])
            with self.assertRaises(AssertionError):
                assert len(payloads) == 1, payloads

    def test_invalid_sparse_packed_size_is_rejected(self):
        fixture(self.path, packed_adjustment=1)
        with self.assertRaises(tarfile.ReadError):
            open_carrier(self.path)

    def test_dense_tar_is_unchanged(self):
        with tarfile.open(self.path, "w") as archive:
            member = tarfile.TarInfo("sandbox")
            member.size = 3
            archive.addfile(member, io.BytesIO(b"zip"))
        with open_carrier(self.path) as archive:
            members = archive.getmembers()
            self.assertEqual([m.name for m in members], ["sandbox"])
            self.assertEqual(archive.extractfile(members[0]).read(), b"zip")


if __name__ == "__main__":
    unittest.main()

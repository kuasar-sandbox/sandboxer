"""GNU sparse 1.0 reader for the checkpoint E2E carrier assertions."""
import tarfile


class SparseTarInfo(tarfile.TarInfo):
    def _proc_pax(self, archive):
        member = super()._proc_pax(archive)
        pax = member.pax_headers
        if (pax.get("GNU.sparse.major"), pax.get("GNU.sparse.minor")) == ("1", "0") and "size" in pax:
            # CPython reapplies the packed PAX size after consuming the sparse
            # map, then adds that size to offset_data, counting the map twice.
            # The next header follows the stored extents, not the map again.
            packed = sum(length for _, length in member.sparse)
            map_size = int(pax["size"]) - packed
            if map_size <= 0 or map_size % tarfile.BLOCKSIZE:
                raise tarfile.ReadError("invalid GNU sparse 1.0 packed size")
            archive.offset = member.offset_data + member._block(packed)
            member.size = int(pax["GNU.sparse.realsize"])
            member.name = pax["GNU.sparse.name"]
        return member


def open_carrier(path):
    return tarfile.open(path, tarinfo=SparseTarInfo)

"""Read the release pointer from the expected filesystem using Linux direct I/O."""
import mmap
import os
import re
import stat
import sys


def read_pointer(path, device):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_DIRECT
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}" != device:
            raise ValueError("release pointer is on a different device")
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= mmap.PAGESIZE:
            raise ValueError("expected a nonempty regular release pointer")

        # Anonymous mmap provides the aligned buffer required by O_DIRECT.
        # Keep the same descriptor across fstat and read if a release is published.
        with mmap.mmap(-1, mmap.PAGESIZE) as page:
            count = os.readv(fd, [page])
            if count != info.st_size:
                raise ValueError("short direct read of release pointer")
            if not re.fullmatch(rb"[A-Za-z0-9_-]+", page[:count].strip()):
                raise ValueError("invalid release identifier")
    finally:
        os.close(fd)


if __name__ == "__main__":
    try:
        read_pointer(sys.argv[1], sys.argv[2])
    except (OSError, ValueError) as exc:
        sys.exit(f"provider release pointer: {exc}")

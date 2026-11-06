"""Bounded cross-process ownership for one content-addressed file publication."""
from contextlib import contextmanager
import os
import time


@contextmanager
def publication_lock(target,*,timeout=5):
    # Keep the sidecar inode: unlinking a lock lets a third writer lock a new
    # inode while an existing waiter still owns the original one.
    with target.with_name(target.name+'.lock').open('a+b') as stream:
        # Windows byte-range locks may extend beyond EOF. Do not initialize a
        # byte before locking: another process may already own that empty range.
        deadline=time.monotonic()+timeout
        while True:
            try:
                if os.name=='nt':
                    import msvcrt
                    stream.seek(0);msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except (BlockingIOError,PermissionError):
                if time.monotonic()>=deadline:raise TimeoutError('Immutable artifact publication lock expired')
                time.sleep(.01)
        try:
            yield
        finally:
            if os.name=='nt':
                stream.seek(0);msvcrt.locking(stream.fileno(),msvcrt.LK_UNLCK,1)
            else:
                fcntl.flock(stream.fileno(),fcntl.LOCK_UN)

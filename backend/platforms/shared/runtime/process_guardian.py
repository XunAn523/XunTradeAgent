"""Kill a registered command's tree if the owner's private pipe closes.

The owner holds the sole write end; neither this process nor its descendants
inherit it. EOF therefore works for abrupt exits without Python cleanup, on
Windows and POSIX. No service credential or OS-wide process search is needed.
"""
from contextlib import suppress
import os
import subprocess
import sys
import threading

import psutil


def main():
    command=sys.argv[1:]
    if command[:1]==['--']:
        command=command[1:]
    if not command:
        raise SystemExit(2)
    owner_lost=threading.Event()
    def ownership():
        try:
            while os.read(sys.stdin.fileno(),1):
                pass
        finally:
            owner_lost.set()
    threading.Thread(target=ownership,daemon=True).start()
    if owner_lost.is_set():
        raise SystemExit(125)
    child=subprocess.Popen(command,stdin=subprocess.DEVNULL,close_fds=True,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
    root=psutil.Process(child.pid)
    members={child.pid:root}
    try:
        while child.poll() is None:
            with suppress(psutil.NoSuchProcess):
                members.update((process.pid,process) for process in root.children(recursive=True))
            if owner_lost.wait(.02):
                break
    finally:
        # Also stop tracked descendants if the direct command exited first.
        with suppress(psutil.NoSuchProcess):
            members.update((process.pid,process) for process in root.children(recursive=True))
        for process in reversed(list(members.values())):
            with suppress(psutil.NoSuchProcess):
                process.kill()
        child.wait(timeout=5)
        psutil.wait_procs(list(members.values()),timeout=5)
    raise SystemExit(125 if owner_lost.is_set() else child.returncode)


if __name__=='__main__':
    main()

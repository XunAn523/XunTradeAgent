"""Narrow inputs for known compute phases, without source or service credentials."""
from contextlib import contextmanager
import builtins
import hashlib
import io
import json
import os
from pathlib import Path
import socket


def write_packet(path:Path,*,role,run_id,request_hash,payload) -> str:
    raw=json.dumps({"schema_version":"factor-mining-phase-v1","role":role,"run_id":run_id,
        "request_hash":request_hash,"payload":payload},sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def read_packet(path:Path,*,role,expected_hash,max_bytes=128*1024**2) -> dict:
    if path.stat().st_size>max_bytes:
        raise ValueError("phase input exceeds its byte budget")
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=expected_hash:
        raise ValueError("phase input checksum mismatch")
    packet=json.loads(raw)
    if packet.get("schema_version")!="factor-mining-phase-v1" or packet.get("role")!=role:
        raise PermissionError("phase input capability has the wrong role")
    return packet


def compute_environment() -> dict:
    allowed={"PATH","SYSTEMROOT","WINDIR","TEMP","TMP","LOCALAPPDATA","APPDATA","USERPROFILE",
             "HOMEDRIVE","HOMEPATH","LANG","LC_ALL","LD_LIBRARY_PATH"}
    environment={key:value for key,value in os.environ.items() if key.upper() in allowed}
    environment.update(XUNTRADE_LOAD_LOCAL_CONFIG="0",PYTHONUTF8="1",PYTHONIOENCODING="utf-8",
                       OMP_NUM_THREADS="1",OPENBLAS_NUM_THREADS="1",MKL_NUM_THREADS="1")
    return environment


@contextmanager
def compute_capabilities(*,read_paths:tuple[Path,...],write_paths:tuple[Path,...]):
    """Guard ordinary file/network APIs after trusted modules are imported.

    This is an input capability boundary for registered templates, not a claim
    that arbitrary Python programs are safe to execute inside this process.
    """
    def normalized(path):
        return os.path.normcase(str(Path(path).resolve()))
    reads={normalized(path) for path in read_paths}
    writes={normalized(path) for path in write_paths}
    original_open,original_io,original_os,original_socket=builtins.open,io.open,os.open,socket.socket
    def check(file,writing):
        if isinstance(file,int):
            if file in {0,1,2}:
                return
            raise PermissionError("unregistered file descriptor is outside the phase capability")
        if normalized(file) not in (writes if writing else reads):
            raise PermissionError("file is outside the phase input/output capability")
    def guarded_open(file,mode="r",*args,**kwargs):
        check(file,any(flag in mode for flag in "wax+"))
        return original_open(file,mode,*args,**kwargs)
    def guarded_io(file,mode="r",*args,**kwargs):
        check(file,any(flag in mode for flag in "wax+"))
        return original_io(file,mode,*args,**kwargs)
    def guarded_os(file,flags,*args,**kwargs):
        check(file,bool(flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND)))
        return original_os(file,flags,*args,**kwargs)
    def no_network(*args,**kwargs):
        raise PermissionError("compute phase has no network capability")
    builtins.open,io.open,os.open,socket.socket=guarded_open,guarded_io,guarded_os,no_network
    try:
        yield
    finally:
        builtins.open,io.open,os.open,socket.socket=original_open,original_io,original_os,original_socket

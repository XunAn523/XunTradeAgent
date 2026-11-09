"""Optional interpreter and exact frozen bundle, with no import in the API."""
import hashlib
import os
from pathlib import Path
from platforms.factor_hub.domain.alpha_qualified import source_manifest

def configured_runtime():
    python=Path(os.environ.get('XUNTRADE_ALPHA_PYTHON','')).resolve()
    bundle=Path(os.environ.get('XUNTRADE_ALPHA_BUNDLE','')).resolve()
    if not python.is_file() or not bundle.is_dir():raise RuntimeError('Qualified AlphaMaster interpreter/bundle is not configured')
    expected=source_manifest()
    inventory={p.relative_to(bundle).as_posix() for p in bundle.rglob('*.py')}|{'LICENSE'}
    if inventory!=set(expected):raise RuntimeError('Qualified AlphaMaster inventory does not match')
    for name,sha in expected.items():
        p=bundle/name
        if p.is_symlink() or not p.resolve().is_relative_to(bundle) or hashlib.sha256(p.read_bytes()).hexdigest()!=sha:
            raise RuntimeError('Qualified AlphaMaster source checksum does not match')
    return python,bundle

def status():
    try:configured_runtime();return 'READY'
    except (RuntimeError,OSError):return 'NOT_CONFIGURED'

import hashlib
import json
from pathlib import Path
import pytest
from scripts.alpha_discovery import freeze_source
from platforms.factor_hub.adapters.alpha_discovery_worker import run


def test_source_freeze_has_content_identity_and_retains_license_without_local_credentials(tmp_path):
    source=tmp_path/'source';bundle=tmp_path/'bundle'
    for name,text in {'LICENSE':'test license','model_core/engine.py':'# test source',
            'strategy_manager/__init__.py':'','strategy_manager/signal.py':'# signal',
            '.env':'SECRET=must-not-copy','config.py':'SECRET=must-not-copy'}.items():
        path=source/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text(text,encoding='utf-8')
    manifest=freeze_source(source,bundle)
    assert set(manifest)=={'LICENSE','model_core/engine.py','strategy_manager/__init__.py','strategy_manager/signal.py'}
    assert not (bundle/'.env').exists() and not (bundle/'config.py').exists()
    for name,sha in manifest.items():assert hashlib.sha256((bundle/name).read_bytes()).hexdigest()==sha
    with pytest.raises(FileExistsError):freeze_source(source,bundle)


def test_worker_rejects_changed_input_before_optional_runtime_import(tmp_path):
    path=tmp_path/'input.json';path.write_text('{}',encoding='utf-8')
    with pytest.raises(ValueError,match='checksum'):run(path,'0'*64)


def test_worker_rejects_unexpected_source_inventory_before_import(tmp_path):
    bundle=tmp_path/'upstream';bundle.mkdir();(bundle/'extra.py').write_text('raise RuntimeError()',encoding='utf-8')
    raw=json.dumps({'schema_version':'alpha-discovery.v1','source_manifest':{'LICENSE':'0'*64}}).encode()
    path=tmp_path/'input.json';path.write_bytes(raw)
    with pytest.raises(ValueError,match='inventory'):run(path,hashlib.sha256(raw).hexdigest())


def test_worker_rejects_changed_adapter_before_importing_upstream(tmp_path):
    bundle=tmp_path/'upstream';bundle.mkdir();(bundle/'LICENSE').write_bytes(b'license')
    raw=json.dumps({'schema_version':'alpha-discovery.v1','source_manifest':{'LICENSE':hashlib.sha256(b'license').hexdigest()},
        'adapter_sha256':'0'*64}).encode()
    path=tmp_path/'input.json';path.write_bytes(raw)
    with pytest.raises(ValueError,match='adapter'):run(path,hashlib.sha256(raw).hexdigest())

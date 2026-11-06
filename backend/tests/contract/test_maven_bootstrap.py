import hashlib
import io
import urllib.error
import zipfile

import pytest

from scripts.install_maven import download,install,VERSION


def test_unreachable_primary_uses_verified_official_fallback():
    content=b'controlled distribution payload';calls=[]
    def open_(request,timeout):
        calls.append((request.full_url,timeout))
        if len(calls)<=2:raise urllib.error.URLError('controlled network outage')
        return io.BytesIO(content)
    result=download(opener=open_,pause=lambda _:None,expected=hashlib.sha512(content).hexdigest())
    assert result==content and len(calls)==3
    assert 'dlcdn.apache.org' in calls[-1][0] and all(value==10 for _,value in calls)


def test_completed_unverified_download_is_refused_before_another_source():
    calls=[]
    def open_(request,timeout):
        calls.append(request.full_url);return io.BytesIO(b'not the signed distribution')
    with pytest.raises(ValueError,match='checksum'):download(opener=open_,pause=lambda _:None)
    assert len(calls)==1


def test_all_source_failures_have_a_finite_attempt_budget():
    calls=[]
    def open_(request,timeout):
        calls.append(request.full_url);raise TimeoutError()
    with pytest.raises(RuntimeError,match='official sources'):download(opener=open_,pause=lambda _:None)
    assert len(calls)==6


def test_verified_extraction_rejects_archive_traversal_and_preserves_version(tmp_path):
    for entry,valid in [('../outside',False),('apache-maven-'+VERSION+'/bin/mvn',True)]:
        payload=io.BytesIO()
        with zipfile.ZipFile(payload,'w') as archive:
            archive.writestr(entry,'controlled test executable')
            archive.writestr('apache-maven-'+VERSION+'/bin/mvn.cmd','controlled test executable')
        data=payload.getvalue();expected=hashlib.sha512(data).hexdigest()
        root=tmp_path/'install'
        if valid:
            assert install(root,data,expected=expected)==root/('apache-maven-'+VERSION)/'bin'
        else:
            with pytest.raises(ValueError):install(root,data,expected=expected)
            assert not root.exists() and not (tmp_path/'outside').exists()

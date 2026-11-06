"""Install the pinned Maven archive with bounded official-source failover."""
import argparse
import hashlib
import http.client
import io
import os
from pathlib import Path
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse
import zipfile

VERSION='3.10.0'
SHA512='22d31676d5b92ed53308c19ecded3245d0efd0cddfec51ec7bab62f4f13ad70ddddceff8e62940e0e8e2421f3cde8106737f4becec0aa034ffeff2a754e88337'
MAX_ARCHIVE_BYTES=64*1024*1024
SOURCES=(
    'https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.10.0/apache-maven-3.10.0-bin.zip',
    'https://dlcdn.apache.org/maven/maven-3/3.10.0/binaries/apache-maven-3.10.0-bin.zip',
    'https://archive.apache.org/dist/maven/maven-3/3.10.0/binaries/apache-maven-3.10.0-bin.zip',
)


def verify(data,expected=SHA512):
    if len(data)>MAX_ARCHIVE_BYTES or hashlib.sha512(data).hexdigest()!=expected:
        raise ValueError('Pinned Maven archive checksum or size mismatch')
    return data


def download(*,opener=urllib.request.urlopen,pause=time.sleep,expected=SHA512):
    for url in SOURCES:
        for attempt in range(2):
            try:
                request=urllib.request.Request(url,headers={'User-Agent':'XunTradeAgent-CI/1'})
                with opener(request,timeout=10) as response:data=response.read(MAX_ARCHIVE_BYTES+1)
            except urllib.error.HTTPError as error:
                print('Maven source unavailable:',urlparse(url).hostname,'HTTP',error.code)
                if error.code not in {408,429,500,502,503,504}:break
            except (OSError,http.client.HTTPException) as error:
                print('Maven source unavailable:',urlparse(url).hostname,type(error).__name__)
            else:
                # A completed but untrusted response is never executed or masked.
                return verify(data,expected)
            if attempt==0:pause(.5)
    raise RuntimeError('Pinned Maven could not be downloaded from the official sources')


def install(root,data,*,expected=SHA512):
    verify(data,expected)
    root=Path(root).resolve()
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        for entry in archive.infolist():(root/entry.filename).resolve().relative_to(root)
        root.mkdir(parents=True,exist_ok=True)
        archive.extractall(root)
    executable=root/('apache-maven-'+VERSION)/'bin'
    if not (executable/'mvn').is_file() or not (executable/'mvn.cmd').is_file():
        raise ValueError('Pinned Maven executable is missing from the archive')
    (executable/'mvn').chmod(0o755)
    return executable


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path)
    parser.add_argument('--archive',type=Path)
    arguments=parser.parse_args()
    root=arguments.root or Path(os.environ['RUNNER_TEMP'])/('xuntrade-maven-'+VERSION)
    data=arguments.archive.read_bytes() if arguments.archive else download()
    executable=install(root,data)
    if any(value in str(executable) for value in ('\r','\n')):raise ValueError('Invalid Maven PATH entry')
    if os.getenv('GITHUB_PATH'):
        with open(os.environ['GITHUB_PATH'],'a',encoding='utf-8') as output:output.write(str(executable)+'\n')
    print('Verified Maven',VERSION,'installed at',executable)


if __name__=='__main__':main()

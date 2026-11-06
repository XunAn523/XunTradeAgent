"""Validate normalized development deployment without starting a Docker daemon."""
import json
import os
from pathlib import Path
import subprocess


def main():
    repository = Path(__file__).resolve().parents[2]
    image = 'flink:1.20.0-scala_2.12-java17@sha256:b46dcc4c70cde81859ef0daa2210a4c2f7bb3f96eb0fee5c9a1229f95176551e'
    for port in ('9094', '19094'):
        result = subprocess.run(['docker', 'compose', '-f', 'infra/compose/compose.yaml',
            '--profile', 'core', '--profile', 'platform', 'config', '--format', 'json'],
            cwd=repository, env={**os.environ, 'KAFKA_EXTERNAL_PORT': port},
            check=True, capture_output=True, text=True, encoding='utf-8', timeout=20)
        services = json.loads(result.stdout)['services']
        for name in ('flink-jobmanager', 'flink-taskmanager', 'flink-volume-init', 'flink-normalize-bars'):
            if services[name]['image'] != image:
                raise RuntimeError('Compose Flink image differs from the verified pipeline release')
        kafka = services['kafka']
        if (kafka['environment']['KAFKA_ADVERTISED_LISTENERS'] !=
                'PLAINTEXT://kafka:19092,PLAINTEXT_HOST://host.docker.internal:' + port):
            raise RuntimeError('Kafka advertised external port differs from the published host port')
        if not any(row['target'] == 9092 and str(row['published']) == port for row in kafka['ports']):
            raise RuntimeError('Kafka published host port is missing')
        if 'market.raw.rejected.v1' not in str(services['kafka-init']['entrypoint']):
            raise RuntimeError('Required raw-input quarantine topic is missing')
        print(f'Compose normalized configuration verified: Kafka host port {port}, pinned Flink release')


if __name__ == '__main__':
    main()

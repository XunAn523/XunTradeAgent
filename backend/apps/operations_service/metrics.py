from prometheus_client import CollectorRegistry,generate_latest
from prometheus_client.core import GaugeMetricFamily


def runtime_metrics(snapshot):
    class SnapshotCollector:
        def collect(self):
            dependencies=GaugeMetricFamily('xuntrade_runtime_dependency_up','Required dependency probe result',labels=['dependency'])
            for item in snapshot['dependencies']:
                if item['required']:
                    dependencies.add_metric([item['dependency']],int(item['state']=='UP'))
            yield dependencies
            flink=next((row.get('job') for row in snapshot['dependencies'] if row['dependency']=='flink' and row['state']=='UP'),None)
            if flink:
                for field in ('checkpoint_age_seconds','checkpoints_completed'):
                    checkpoint=GaugeMetricFamily('xuntrade_runtime_flink_'+field,'Confirmed normalizer checkpoint observation')
                    checkpoint.add_metric([],flink[field])
                    yield checkpoint
            workers=GaugeMetricFamily('xuntrade_runtime_worker_ready','Confirmed fresh required worker',labels=['component'])
            for item in snapshot['workers']:
                if item['required']:
                    workers.add_metric([item['component']],int(item['state']=='READY'))
            yield workers
            for name in ('outbox','consumption','replays','strategies'):
                values=snapshot['queues'][name]
                if values is None:
                    continue
                metric=GaugeMetricFamily('xuntrade_runtime_'+name+'_count','Durable scoped runtime counts',labels=['state'])
                for key,value in values.items():
                    if type(value) is int:
                        metric.add_metric([key],value)
                yield metric
                for field in ('oldest_pending_seconds','oldest_wait_seconds','processing_latency_p95_seconds','fill_latency_p95_seconds'):
                    if field in values and values[field] is not None:
                        age=GaugeMetricFamily('xuntrade_runtime_'+name+'_'+field,'Age from the database authority')
                        age.add_metric([],values[field])
                        yield age
            streams=snapshot.get('streams')
            if streams is not None:
                known=GaugeMetricFamily('xuntrade_runtime_kafka_lag_known','Whether every partition has a valid committed position',labels=['component'])
                lag=GaugeMetricFamily('xuntrade_runtime_kafka_lag_records','End minus committed offset; unknown positions are omitted',labels=['component'])
                for stream in streams:
                    known.add_metric([stream['component']],int(stream['state']=='KNOWN'))
                    if stream['lag_records'] is not None:lag.add_metric([stream['component']],stream['lag_records'])
                yield known;yield lag
            task_streams=snapshot.get('task_streams')
            if task_streams is not None:
                known=GaugeMetricFamily('xuntrade_runtime_task_kafka_lag_known','Task partition positions are known',labels=['component','topic'])
                lag=GaugeMetricFamily('xuntrade_runtime_task_kafka_lag_records','Task lag; unknown positions are omitted',labels=['component','topic'])
                for stream in task_streams:
                    identity=[stream['component'],stream['topic']]
                    known.add_metric(identity,int(stream['state']=='KNOWN'))
                    if stream['lag_records'] is not None:lag.add_metric(identity,stream['lag_records'])
                yield known;yield lag
    registry=CollectorRegistry();registry.register(SnapshotCollector())
    return generate_latest(registry)

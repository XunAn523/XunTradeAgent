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
            workers=GaugeMetricFamily('xuntrade_runtime_worker_ready','Confirmed fresh required worker',labels=['component'])
            for item in snapshot['workers']:
                if item['required']:
                    workers.add_metric([item['component']],int(item['state']=='READY'))
            yield workers
            for name in ('outbox','consumption','replays'):
                values=snapshot['queues'][name]
                if values is None:
                    continue
                metric=GaugeMetricFamily('xuntrade_runtime_'+name+'_count','Durable scoped runtime counts',labels=['state'])
                for key,value in values.items():
                    if type(value) is int:
                        metric.add_metric([key],value)
                yield metric
                for field in ('oldest_pending_seconds','oldest_wait_seconds'):
                    if field in values:
                        age=GaugeMetricFamily('xuntrade_runtime_'+name+'_'+field,'Age from the database authority')
                        age.add_metric([],values[field])
                        yield age
    registry=CollectorRegistry();registry.register(SnapshotCollector())
    return generate_latest(registry)

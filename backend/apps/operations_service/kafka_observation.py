"""Read broker bounds and committed offsets without joining or moving groups."""
from contextlib import AsyncExitStack
from collections import defaultdict


class KafkaTopicUnavailable(RuntimeError):pass


async def observe_kafka(bootstrap_servers,groups,*,required_topics=()):
    from aiokafka.admin import AIOKafkaAdminClient
    from aiokafka.structs import TopicPartition
    from aiokafka.protocol.metadata import MetadataRequest
    from aiokafka.protocol.offset import OffsetRequest
    admin=AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers,request_timeout_ms=1000)
    async with AsyncExitStack() as cleanup:
        cleanup.push_async_callback(admin.close)
        await admin.start();await admin.describe_cluster()
        requested={topic for _,_,topic in groups}|set(required_topics)
        if not requested:return []
        # aiokafka 0.15 does not expose a consumer auto-create switch. Use only
        # its pinned read protocols, with creation explicitly disabled, and no
        # consumer instance, subscription, assignment or commit machinery.
        response=await admin._send_request(MetadataRequest(sorted(requested),allow_auto_topic_creation=False))
        if response.API_VERSION<4:raise KafkaTopicUnavailable('Broker does not support read-only metadata observation')
        metadata=response.to_object()['topics']
        partitions={}
        leaders=defaultdict(lambda:defaultdict(list))
        for item in metadata:
            if item.get('error_code') or not 1<=len(item['partitions'])<=64:
                raise KafkaTopicUnavailable('Required stream metadata is unavailable or exceeds its partition budget')
            partitions[item['topic']]=[TopicPartition(item['topic'],row['partition']) for row in item['partitions']]
            for row in item['partitions']:
                if row.get('error_code') or row['leader']<0:raise KafkaTopicUnavailable('Stream partition leader is unavailable')
                leaders[row['leader']][item['topic']].append(row['partition'])
        if set(partitions)!=requested:raise KafkaTopicUnavailable('Required stream metadata is missing')
        async def bounds(timestamp):
            result={}
            for leader,topics in leaders.items():
                response=await admin._send_request(OffsetRequest(-1,0,[(topic,[(part,timestamp) for part in values]) for topic,values in topics.items()]),leader)
                for topic,values in response.topics:
                    for part,error,*information in values:
                        if error or response.API_VERSION==0:raise KafkaTopicUnavailable('Stream offset bounds are unavailable')
                        result[TopicPartition(topic,part)]=information[1]
            if set(result)!={key for values in partitions.values() for key in values}:
                raise KafkaTopicUnavailable('Stream offset bounds are incomplete')
            return result
        ends=await bounds(-1);beginnings=await bounds(-2)
        result=[]
        for component,group,topic in groups:
            commits=await admin.list_consumer_group_offsets(group,partitions=partitions[topic])
            rows=[]
            for key in sorted(partitions[topic],key=lambda item:item.partition):
                value=commits.get(key);committed=value.offset if value and value.offset>=0 else None
                state='UNINITIALIZED' if committed is None else 'OUT_OF_RANGE' if not beginnings[key]<=committed<=ends[key] else 'KNOWN'
                rows.append({'partition':key.partition,'beginning_offset':beginnings[key],'end_offset':ends[key],
                    'committed_offset':committed,'lag_records':ends[key]-committed if state=='KNOWN' else None,'state':state})
            state='OUT_OF_RANGE' if any(row['state']=='OUT_OF_RANGE' for row in rows) else 'UNINITIALIZED' if any(row['state']=='UNINITIALIZED' for row in rows) else 'KNOWN'
            result.append({'component':component,'topic':topic,'state':state,'partitions':rows,
                'lag_records':sum(row['lag_records'] for row in rows) if state=='KNOWN' else None})
        return result

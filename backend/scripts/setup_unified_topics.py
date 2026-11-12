"""Create explicit versioned dispatch topics; auto creation remains disabled."""
import argparse,asyncio,os
from pathlib import Path
from platforms.shared.kernel.dispatch import dispatch_topics,PRESERVED_EVENT_TOPICS


async def main(check=False):
    from aiokafka.admin import AIOKafkaAdminClient,NewTopic
    from aiokafka.errors import TopicAlreadyExistsError
    admin=AIOKafkaAdminClient(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'])
    await admin.start()
    try:
        topics=set(await admin.list_topics())
        contracts=Path(__file__).resolve().parents[1]/'proto/events'
        legacy={path.name.removesuffix('.schema.json') for path in contracts.glob('*.schema.json') if path.name!='event-envelope.v1.schema.json'}
        missing=(set(dispatch_topics())|legacy|set(PRESERVED_EVENT_TOPICS))-topics
        if check:
            if missing:raise RuntimeError('Missing unified dispatch topics: '+','.join(sorted(missing)))
        else:
            for topic in sorted(missing):
                try:await admin.create_topics([NewTopic(topic,3,int(os.getenv('KAFKA_REPLICATION_FACTOR','1')))])
                except TopicAlreadyExistsError:pass
        print('Unified dispatch topic catalogue verified' if check else 'Unified dispatch topics provisioned')
    finally:await admin.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--check',action='store_true')
    asyncio.run(main(parser.parse_args().check))

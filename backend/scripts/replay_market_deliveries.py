"""Inspect and request exact-message recovery without rewinding Kafka offsets."""
import argparse
import asyncio
import hashlib
import json
import os
from uuid import UUID

from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from platforms.shared.runtime.database import resolve_database_url


async def execute(args):
    repository=PostgresConsumerReplayRepository(resolve_database_url(),consumer_name=args.consumer_name)
    try:
        if args.action=='list':
            return await repository.list_deliveries(limit=args.limit,offset=args.offset)
        if args.action=='status':
            return await repository.get_request(str(args.replay_id))
        key=args.request_key or 'replay:'+hashlib.sha256(json.dumps([str(args.delivery_id),args.reason],ensure_ascii=False).encode()).hexdigest()
        return await repository.submit(str(args.delivery_id),reason=args.reason,request_key=key)
    finally:
        await repository.close()


def main():
    from apps.market_gateway.config import MarketGatewaySettings
    MarketGatewaySettings.from_environment()
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--consumer-name',default=os.getenv('PAPER_MATCHING_GROUP_ID','xuntradeagent-paper-matching-v1'))
    actions=parser.add_subparsers(dest='action',required=True)
    listing=actions.add_parser('list');listing.add_argument('--limit',type=int,default=20);listing.add_argument('--offset',type=int,default=0)
    request=actions.add_parser('request');request.add_argument('--delivery-id',type=UUID,required=True)
    request.add_argument('--reason',required=True);request.add_argument('--request-key')
    status=actions.add_parser('status');status.add_argument('--replay-id',type=UUID,required=True)
    print(json.dumps(asyncio.run(execute(parser.parse_args())),ensure_ascii=False))


if __name__=='__main__':
    main()

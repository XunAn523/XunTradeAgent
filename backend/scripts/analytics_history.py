"""Plan/enqueue historical projections or restore exact report JSON for application rollback."""
import argparse,asyncio,json
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.adapters.analytics_migration import enqueue_history,enqueue_bar_history,restore_reports,SOURCES
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


async def main():
    parser=argparse.ArgumentParser();group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--plan',action='store_true');group.add_argument('--enqueue',action='store_true')
    group.add_argument('--restore-reports',action='store_true');parser.add_argument('--include-bars',action='store_true')
    args=parser.parse_args()
    settings=MarketGatewaySettings.from_environment()
    store=AnalyticsStore(settings.database_url)
    try:
        if args.plan:
            pool=await store.repository.pool()
            counts={name:await pool.fetchval('select count(*) from '+table+' where tenant_id=$1::uuid and '+predicate,LOCAL_TENANT_ID)
                    for name,(table,key,predicate,fingerprint) in SOURCES.items()}
            print(json.dumps({'mode':'READ_ONLY_PLAN','sources':counts}))
        elif args.restore_reports:print(json.dumps({'exact_reports_restored':await restore_reports(store)}))
        else:
            result=await enqueue_history(store)
            if args.include_bars:result.update(await enqueue_bar_history(store))
            print(json.dumps({'mode':'KAFKA_ENQUEUED','sources':result}))
    finally:await store.close()


if __name__=='__main__':asyncio.run(main())

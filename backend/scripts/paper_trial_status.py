"""Read-only synthetic trial evidence; elapsed-session count is not acceptance."""
import asyncio
import json
import argparse
import hashlib
import os
from pathlib import Path
import asyncpg
from scripts.synthetic_paper_feed import validate_target, LABEL
from platforms.shared.runtime.database import resolve_database_url


async def observe(connection):
    async with connection.transaction(isolation='repeatable_read', readonly=True):
        marker = await connection.fetchrow('select * from core.synthetic_paper_trial where singleton')
        if not marker or marker['data_label'] != LABEL:
            raise ValueError('Expected an initialized synthetic trial')
        cash_errors = await connection.fetchval("""select count(*) from trading.account_balances b where
            b.reserved_cash<>0 or b.available_cash<>(select coalesce(sum(e.amount),0) from trading.cash_ledger_entries e
                where e.account_id=b.account_id and e.currency=b.currency)""")
        lot_errors = await connection.fetchval("""select count(*) from (
            select account_id,instrument_id,sum(quantity) quantity from (
                select account_id,instrument_id,net_quantity quantity from trading.positions
                union all select account_id,instrument_id,-remaining_quantity from trading.position_lots
            ) quantities group by account_id,instrument_id having sum(quantity)<>0) mismatches""")
        sessions = await connection.fetch("""select distinct (s.open_time at time zone 'Asia/Shanghai')::date session
            from strategy.paper_signal_runs s join strategy.paper_execution_bindings b using(binding_id)
            join core.synthetic_paper_trial t on t.singleton
            join market.market_calendar_sessions c on c.calendar_id='CN.SSE_EQUITY_DAILY' and c.calendar_version=t.calendar_version
                and c.open_at=s.open_time and c.is_trading_day
            where s.state='SUCCEEDED' and c.close_at>b.effective_from and c.close_at>t.started_at
                and c.close_at<=s.processed_at and s.processed_at<=clock_timestamp()
                and (s.processed_at at time zone 'Asia/Shanghai')::date=c.trading_date order by session""")
        counts = {}
        for name, table in {'signals':'strategy.paper_signal_runs','orders':'trading.orders','fills':'trading.fills'}.items():
            counts[name] = await connection.fetchval('select count(*) from '+table)
        failed = await connection.fetchval("select count(*) from strategy.paper_signal_runs where state<>'SUCCEEDED'")
        return {'data_label': LABEL, 'checked_at': str(await connection.fetchval('select clock_timestamp()')),
            'started_at': str(marker['started_at']), 'seed_end': str(marker['seed_end']), **counts,
            'observed_sessions': [str(row['session']) for row in sessions],
            'required_observed_sessions': 2,
            'multiday_state': 'SUFFICIENT_DATES_PENDING_RECOVERY_REVIEW' if len(sessions)>=2 else 'WAITING_FOR_ACTUAL_TRADING_SESSIONS',
            'cash_ledger_mismatches': cash_errors, 'position_lot_mismatches': lot_errors,
            'non_success_signals': failed,
            'state': 'RECONCILIATION_FAILED' if cash_errors or lot_errors or failed else 'OBSERVING',
            'acceptance': 'PENDING_MANUAL_REVIEW_OF_MULTIDAY_AND_RECOVERY_EVIDENCE'}


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,help='New immutable evidence directory; never replaces an earlier observation')
    args=parser.parse_args()
    url = resolve_database_url(); validate_target(url)
    connection = await asyncpg.connect(url, command_timeout=10)
    try:
        result = await observe(connection)
        if args.output:write_evidence(args.output,result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        if result['state'] == 'RECONCILIATION_FAILED': raise SystemExit(1)
    finally: await connection.close()


def write_evidence(directory,result):
    directory=directory.resolve();directory.mkdir(parents=True,exist_ok=False)
    raw=json.dumps(result,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode('utf-8')
    def write(name,data):
        with (directory/name).open('xb') as stream:stream.write(data);stream.flush();os.fsync(stream.fileno())
    write('status.json',raw)
    write('receipt.json',json.dumps({'schema_version':'paper-trial-observation.v1','state':'COMMITTED',
        'status_sha256':hashlib.sha256(raw).hexdigest(),'status_bytes':len(raw),
        'multiday_accepted':False,'requires_review':['ACTUAL_DATES','RESTART','MISSING_DATA_RECOVERY','FINANCIAL_LEDGER']},
        sort_keys=True,separators=(',',':')).encode())


if __name__ == '__main__': asyncio.run(main())

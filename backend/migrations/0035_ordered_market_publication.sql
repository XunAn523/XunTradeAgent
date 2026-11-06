-- PostgreSQL 16 is the supported persistence runtime. Stop publishers while
-- applying this migration and deploying the matching publisher/normalizer.
lock table core.outbox_events in access exclusive mode;
create or replace function core.market_event_stream_key(scope_tenant uuid,scope_event text,scope_payload jsonb)
returns text language sql immutable parallel safe as $$
    with scope as (
        select case when scope_event='market.raw.normalized.v1' then scope_payload->'bar'->'source'->'provider_id'
                    when scope_event='market.bar.closed.v1' then scope_payload->'provider_id' end as provider,
               case when scope_event='market.raw.normalized.v1' then scope_payload->'bar'->'instrument_id'
                    when scope_event='market.bar.closed.v1' then scope_payload->'instrument_id' end as instrument,
               case when scope_event='market.raw.normalized.v1' then scope_payload->'bar'->'timeframe'
                    when scope_event='market.bar.closed.v1' then scope_payload->'timeframe' end as timeframe
    ) select case when scope_tenant is not null and jsonb_typeof(provider)='string'
        and jsonb_typeof(instrument)='string' and jsonb_typeof(timeframe)='string'
        and length(btrim(provider#>>'{}')) between 1 and 160
        and length(btrim(instrument#>>'{}')) between 1 and 160
        and length(btrim(timeframe#>>'{}')) between 1 and 160
        then 'market-series-v1:['||to_jsonb(scope_tenant::text)::text||','||provider::text||','||instrument::text||','||timeframe::text||']'
        end from scope;
$$;
alter table core.outbox_events add column if not exists stream_key text null;
alter table core.outbox_events add column if not exists publication_sequence bigint null;
create sequence if not exists core.outbox_publication_sequence;
alter sequence core.outbox_publication_sequence owned by core.outbox_events.publication_sequence;

-- Existing canonical market rows are ordered by their actual bar timestamp.
-- Invalid historical timestamps do not abort migration or rewrite payloads.
with ranked as (
    select event_id,row_number() over(order by
        case when event_type in ('market.raw.normalized.v1','market.bar.closed.v1')
                and pg_input_is_valid(coalesce(payload->'bar'->>'open_time',payload->>'open_time'),'timestamp with time zone')
             then coalesce(payload->'bar'->>'open_time',payload->>'open_time')::timestamptz else created_at end,
        created_at,event_id) as ordinal
    from core.outbox_events where publication_sequence is null
), baseline as (select coalesce(max(publication_sequence),0) as maximum from core.outbox_events)
update core.outbox_events e set publication_sequence=b.maximum+r.ordinal,
    stream_key=core.market_event_stream_key(e.tenant_id,e.event_type,e.payload)
from ranked r cross join baseline b where e.event_id=r.event_id;
select setval('core.outbox_publication_sequence',greatest(
    (select coalesce(max(publication_sequence),0) from core.outbox_events),
    (select last_value from core.outbox_publication_sequence),1),
    (select is_called from core.outbox_publication_sequence) or exists(select 1 from core.outbox_events));

alter table core.outbox_events alter column publication_sequence set not null;
create unique index if not exists uq_outbox_publication_sequence on core.outbox_events(publication_sequence);
create index if not exists idx_outbox_pending_market_stream on core.outbox_events
    (tenant_id,event_type,stream_key,publication_sequence) where stream_key is not null and publish_status<>'PUBLISHED';
do $$ begin
    if not exists(select 1 from pg_constraint where conrelid='core.outbox_events'::regclass and conname='outbox_stream_scope_matches') then
        alter table core.outbox_events add constraint outbox_stream_scope_matches
            check(stream_key is not distinct from core.market_event_stream_key(tenant_id,event_type,payload));
    end if;
end $$;

create or replace function core.assign_outbox_publication_sequence() returns trigger language plpgsql as $$
begin
    new.stream_key:=core.market_event_stream_key(new.tenant_id,new.event_type,new.payload);
    if new.stream_key is not null then
        perform pg_advisory_xact_lock(hashtextextended('outbox-stream:'||new.event_type||':'||new.stream_key,0));
    end if;
    -- Allocate only after the stream lock, including for older producer code.
    new.publication_sequence:=nextval('core.outbox_publication_sequence');
    return new;
end $$;
drop trigger if exists outbox_publication_sequence on core.outbox_events;
create trigger outbox_publication_sequence before insert on core.outbox_events
    for each row execute function core.assign_outbox_publication_sequence();

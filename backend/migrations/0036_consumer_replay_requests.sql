alter table core.consumer_deliveries add column if not exists replay_generation integer not null default 0 check(replay_generation>=0);
alter table core.consumer_deliveries add column if not exists parent_delivery_id uuid null;
alter table core.consumer_deliveries add column if not exists replay_request_id uuid null;
do $$ declare item record; begin
    for item in select conname from pg_constraint where conrelid='core.consumer_deliveries'::regclass and contype='u'
        and pg_get_constraintdef(oid)='UNIQUE (tenant_id, consumer_name, topic, kafka_partition, kafka_offset, raw_sha)' loop
        execute format('alter table core.consumer_deliveries drop constraint %I',item.conname);
    end loop;
end $$;
create unique index if not exists uq_consumer_transport_generation on core.consumer_deliveries
    (tenant_id,consumer_name,topic,kafka_partition,kafka_offset,raw_sha,replay_generation);
create unique index if not exists uq_consumer_scoped_delivery on core.consumer_deliveries(delivery_id,tenant_id,consumer_name);
create unique index if not exists uq_consumer_parent_generation on core.consumer_deliveries(parent_delivery_id,replay_generation)
    where parent_delivery_id is not null;

create table if not exists core.consumer_replay_requests (
    replay_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    consumer_name text not null,
    original_delivery_id uuid not null,
    replay_delivery_id uuid not null,
    generation integer not null check(generation>0),
    protocol_version text not null default 'consumer-replay-v1' check(protocol_version='consumer-replay-v1'),
    max_attempts integer not null default 3 check(max_attempts between 1 and 10),
    request_key text not null,
    request_hash char(64) not null,
    reason text not null check(length(btrim(reason)) between 1 and 500),
    state text not null default 'QUEUED' check(state in ('QUEUED','RUNNING','SUCCEEDED','QUARANTINED','FAILED')),
    attempt_count integer not null default 0 check(attempt_count>=0),
    lease_token uuid null,
    lease_owner text null,
    lease_until timestamptz null,
    error_class text null,
    result_json jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    available_at timestamptz not null default now(),
    started_at timestamptz null,
    completed_at timestamptz null,
    unique(tenant_id,consumer_name,request_key),
    foreign key(original_delivery_id,tenant_id,consumer_name) references core.consumer_deliveries(delivery_id,tenant_id,consumer_name),
    foreign key(replay_delivery_id,tenant_id,consumer_name) references core.consumer_deliveries(delivery_id,tenant_id,consumer_name) deferrable initially deferred,
    check((state='RUNNING' and lease_token is not null and lease_owner is not null and lease_until is not null)
       or (state<>'RUNNING' and lease_token is null and lease_owner is null and lease_until is null))
);
create unique index if not exists uq_active_consumer_replay on core.consumer_replay_requests(original_delivery_id)
    where state in ('QUEUED','RUNNING');
create index if not exists idx_consumer_replay_queue on core.consumer_replay_requests(tenant_id,consumer_name,state,created_at);
do $$ begin
    if not exists(select 1 from pg_constraint where conrelid='core.consumer_deliveries'::regclass and conname='consumer_replay_parent_scope') then
        alter table core.consumer_deliveries add constraint consumer_replay_parent_scope
            foreign key(parent_delivery_id,tenant_id,consumer_name) references core.consumer_deliveries(delivery_id,tenant_id,consumer_name);
        alter table core.consumer_deliveries add constraint consumer_replay_request
            foreign key(replay_request_id) references core.consumer_replay_requests(replay_id) deferrable initially deferred;
        alter table core.consumer_deliveries add constraint consumer_replay_metadata
            check((replay_generation=0 and parent_delivery_id is null and replay_request_id is null)
               or (replay_generation>0 and parent_delivery_id is not null and replay_request_id is not null));
    end if;
end $$;
alter table core.consumer_deliveries drop constraint if exists consumer_deliveries_attempt_count_check;
alter table core.consumer_deliveries add constraint consumer_deliveries_attempt_count_check check(attempt_count>=0 and (replay_generation>0 or attempt_count>0));
alter table core.consumer_deliveries drop constraint if exists consumer_deliveries_receive_count_check;
alter table core.consumer_deliveries add constraint consumer_deliveries_receive_count_check check(receive_count>=0 and (replay_generation>0 or receive_count>0));

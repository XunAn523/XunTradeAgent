alter table core.outbox_events
    drop constraint if exists outbox_events_publish_status_check;

alter table core.outbox_events
    add constraint outbox_events_publish_status_check
    check (publish_status in ('PENDING', 'LEASED', 'PUBLISHED', 'FAILED', 'DEAD'));

create table if not exists core.outbox_dead_letters (
    dead_letter_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    event_id uuid not null unique references core.outbox_events(event_id),
    event_type text not null,
    aggregate_type text not null,
    aggregate_id text not null,
    failure_class text not null,
    retry_count integer not null check (retry_count > 0),
    payload jsonb not null,
    created_at timestamptz not null default now(),
    replayed_at timestamptz null
);

create index if not exists idx_core_outbox_dead_letters_pending
    on core.outbox_dead_letters (created_at) where replayed_at is null;

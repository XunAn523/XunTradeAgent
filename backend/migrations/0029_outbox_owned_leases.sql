alter table core.outbox_events add column if not exists lease_token uuid null;
alter table core.outbox_events add column if not exists lease_owner text null;
alter table core.outbox_events add column if not exists lease_count integer not null default 0 check (lease_count>=0);
alter table core.outbox_events add column if not exists last_failure_class text null;
create index if not exists idx_outbox_expired_leases on core.outbox_events(tenant_id,lease_until)
    where publish_status='LEASED';

create table if not exists core.outbox_delivery_attempts (
    event_id uuid not null references core.outbox_events(event_id),
    attempt integer not null check (attempt>0),
    lease_token uuid not null,
    lease_owner text not null,
    state text not null check (state in ('LEASED','PUBLISHED','FAILED','EXPIRED','DEAD')),
    lease_until timestamptz not null,
    leased_at timestamptz not null default now(),
    completed_at timestamptz null,
    failure_class text null,
    primary key(event_id,attempt)
);

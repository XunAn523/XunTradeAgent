-- Only automatic public refreshes participate. Omit closed history and redrives.
create index dispatch_open_public_refresh
    on core.dispatch_tasks (tenant_id, kind, request_hash)
    where state in ('PENDING','RUNNING','WAITING')
        and idempotency_key like 'public-refresh:v1:%';

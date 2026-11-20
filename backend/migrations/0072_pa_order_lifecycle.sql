create table pa.order_commands (
    command_id uuid primary key,
    run_id uuid not null references pa.runs(run_id),
    order_id uuid not null unique references trading.orders(order_id),
    dispatch_id uuid not null unique references core.dispatch_tasks(dispatch_id),
    principal_id uuid not null references core.principals(principal_id),
    initiator text not null check(initiator in ('HUMAN','RUN_CANCEL')),
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_order_command_retained before update or delete on pa.order_commands for each row execute function workflow.retain_research_result();
create table pa.order_command_results (
    command_id uuid primary key references pa.order_commands(command_id),
    receipt jsonb not null,
    receipt_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_order_result_retained before update or delete on pa.order_command_results for each row execute function workflow.retain_research_result();
create table pa.expiry_requests (
    plan_id uuid primary key references pa.plan_versions(plan_id),
    dispatch_id uuid not null unique references core.dispatch_tasks(dispatch_id),
    expires_at timestamptz not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_expiry_request_retained before update or delete on pa.expiry_requests for each row execute function workflow.retain_research_result();
create table pa.plan_terminations (
    plan_id uuid primary key references pa.expiry_requests(plan_id),
    receipt jsonb not null,
    receipt_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_termination_retained before update or delete on pa.plan_terminations for each row execute function workflow.retain_research_result();

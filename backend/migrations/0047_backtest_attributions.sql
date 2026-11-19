create table workflow.attributions (
    attribution_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    backtest_run_id uuid not null references trading.versioned_backtest_runs(run_id),
    source_hash char(64) not null,
    dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    state text not null check (state in ('QUEUED','SUCCEEDED','CANCELLED','BUDGET_EXHAUSTED')),
    result jsonb,
    result_hash char(64),
    attempts integer not null default 0,
    created_at timestamptz not null default clock_timestamp(),
    completed_at timestamptz,
    unique(run_id,backtest_run_id,source_hash),
    check ((result is null)=(result_hash is null))
);

create function workflow.retain_attribution() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Attribution history is retained'; end if;
    if (new.attribution_id,new.run_id,new.backtest_run_id,new.source_hash,new.created_at)
       is distinct from (old.attribution_id,old.run_id,old.backtest_run_id,old.source_hash,old.created_at)
       or new.attempts<old.attempts
       or (old.result is not null and (new.result,new.result_hash) is distinct from (old.result,old.result_hash)) then
        raise exception 'Attribution identity and completed report are immutable';
    end if;
    return new;
end $$;
create trigger attribution_immutable before update or delete on workflow.attributions
    for each row execute function workflow.retain_attribution();

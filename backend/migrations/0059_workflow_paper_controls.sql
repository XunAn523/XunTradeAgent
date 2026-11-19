create table workflow.paper_binding_commands (
    command_id uuid primary key default gen_random_uuid(),
    sequence bigint generated always as identity unique,
    binding_id uuid not null references workflow.paper_bindings(binding_id),
    source text not null check(source in ('BINDING','WORKFLOW')),
    action text not null check(action in ('PAUSE','RESUME','CANCEL')),
    state_changed boolean not null,
    idempotency_key text not null check(length(idempotency_key) between 8 and 160),
    request_hash char(64) not null,
    result jsonb,
    result_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    unique(binding_id,idempotency_key),
    check((result is null)=(result_hash is null))
);
create index paper_command_timeline on workflow.paper_binding_commands(binding_id,sequence desc) where state_changed;
create trigger paper_command_immutable before update or delete on workflow.paper_binding_commands
    for each row execute function workflow.retain_research_result();

create function workflow.record_paper_workflow_control() returns trigger language plpgsql as $$
declare operation text;
begin
    if new.state=old.state then return new; end if;
    operation=case when new.state='PAUSED' then 'PAUSE' when new.state='CANCELLED' then 'CANCEL'
                   when old.state='PAUSED' and new.state in ('QUEUED','RUNNING','WAITING','OBSERVING') then 'RESUME' end;
    if operation is not null then
        insert into workflow.paper_binding_commands(binding_id,source,action,state_changed,idempotency_key,request_hash)
            select binding_id,'WORKFLOW',operation,true,'workflow-control:'||gen_random_uuid()::text,
                encode(sha256(convert_to(new.run_id::text||':'||new.version::text||':'||operation,'UTF8')),'hex')
            from workflow.paper_bindings where run_id=new.run_id;
    end if;
    return new;
end $$;
create trigger paper_workflow_control after update of state on workflow.runs
    for each row execute function workflow.record_paper_workflow_control();

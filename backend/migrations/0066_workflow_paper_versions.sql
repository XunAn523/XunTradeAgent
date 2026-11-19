create table workflow.paper_version_lineages (
    root_run_id uuid primary key references workflow.runs(run_id),
    active_binding_id uuid not null references workflow.paper_bindings(binding_id),
    revision integer not null default 0 check(revision>=0),
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp()
);
create function workflow.retain_paper_lineage() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Paper version history is retained'; end if;
    if (new.root_run_id,new.created_at) is distinct from (old.root_run_id,old.created_at)
       or new.revision<>old.revision+1 or new.active_binding_id=old.active_binding_id then
        raise exception 'Paper lineage identity and version sequence are immutable';
    end if;
    return new;
end $$;
create trigger paper_lineage_retained before update or delete on workflow.paper_version_lineages
    for each row execute function workflow.retain_paper_lineage();
create table workflow.paper_version_commands (
    command_id uuid primary key,
    root_run_id uuid not null references workflow.paper_version_lineages(root_run_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    result jsonb not null,
    result_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(root_run_id,idempotency_key)
);
create trigger paper_version_command_immutable before update or delete on workflow.paper_version_commands
    for each row execute function workflow.retain_research_result();

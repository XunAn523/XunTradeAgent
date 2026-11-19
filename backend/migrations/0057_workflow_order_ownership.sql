create or replace function workflow.guard_paper_account() returns trigger language plpgsql as $$
declare owner_binding workflow.paper_bindings;
begin
    select * into owner_binding from workflow.paper_bindings where account_id=new.account_id;
    if found then
        if new.source_type not in ('QUANT_STRATEGY','PROTECTION')
           or new.execution_context->'workflow_bundle_target'->>'binding_id' is distinct from owner_binding.binding_id::text then
            raise exception 'Dedicated workflow Paper account requires its fixed target source';
        end if;
        if not exists(select 1 from workflow.paper_targets t where t.binding_id=owner_binding.binding_id and t.target_id::text=new.source_id) then
            raise exception 'Dedicated workflow order requires its accepted target receipt';
        end if;
    elsif new.source_type='QUANT_STRATEGY' then
        raise exception 'Workflow target requires a dedicated Paper account';
    end if;
    return new;
end $$;
drop trigger workflow_paper_account_guard on trading.order_intents;
create trigger workflow_paper_account_guard before insert or update on trading.order_intents
    for each row execute function workflow.guard_paper_account();

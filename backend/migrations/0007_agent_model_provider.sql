-- The selected model route is run-level audit evidence, not a secret.

alter table analysis_runs
    add column if not exists model_provider_id text not null default 'deterministic';

create index if not exists idx_analysis_runs_model_provider_created
    on analysis_runs (model_provider_id, created_at desc);

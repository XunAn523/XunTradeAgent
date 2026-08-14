-- Strategy MVP execution metadata.  Strategy state is deliberately separate
-- from publication channel: an ACTIVE strategy can generate research signals,
-- but cannot route an order until a future Paper/Live deployment is approved.

alter table strategy.strategies
    drop constraint if exists strategies_state_check;

alter table strategy.strategies
    add constraint strategies_state_check
    check (state in ('DRAFT', 'ACTIVE', 'PAUSED', 'ARCHIVED'));

alter table strategy.strategies
    add column if not exists last_evaluated_at timestamptz null,
    add column if not exists last_signal_at timestamptz null;

alter table strategy.strategy_revisions
    add column if not exists risk_rules jsonb not null default '{"max_target_exposure":1,"stop_loss_price":null,"take_profit_price":null,"time_in_force":"DAY"}'::jsonb,
    add column if not exists revision_note text null;

alter table strategy.strategy_signal_runs
    add column if not exists snapshot_id uuid null references market.dataset_snapshots(snapshot_id),
    add column if not exists signal_artifact_id uuid null references core.artifacts(artifact_id),
    add column if not exists signal_hash char(64) null,
    add column if not exists generated_at timestamptz not null default now();

create unique index if not exists uq_strategy_signal_closed_bar
    on strategy.strategy_signal_runs (
        strategy_id, strategy_revision, instrument_id, timeframe, open_time, bar_revision
    );

create index if not exists idx_strategy_signal_runs_latest
    on strategy.strategy_signal_runs (strategy_id, strategy_revision, generated_at desc);

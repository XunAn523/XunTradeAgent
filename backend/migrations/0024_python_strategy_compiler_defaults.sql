-- New revisions always identify the Python static compiler even if they are
-- inserted by a maintenance tool rather than the application service.

alter table strategy.user_strategy_revisions
    alter column compiler_id set default 'python_strategy_compiler';
alter table strategy.user_strategy_revisions
    alter column compiler_version set default 'python_strategy.v1';

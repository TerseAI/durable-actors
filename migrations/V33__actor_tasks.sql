CREATE TABLE durable_actors_task (
    project_id TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    method TEXT NOT NULL,
    args TEXT NOT NULL,
    run_at_ms BIGINT NOT NULL,
    queued_at_ms BIGINT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (project_id, actor_name, actor_id, task_id)
);

CREATE INDEX durable_actors_task_due ON durable_actors_task (run_at_ms);

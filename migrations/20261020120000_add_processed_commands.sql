-- +goose Up
-- +goose StatementBegin
CREATE TABLE processed_commands (
    command_id   UUID PRIMARY KEY,
    trip_id      UUID NOT NULL REFERENCES trips(id) ON DELETE CASCADE,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX processed_commands_processed_at_idx
    ON processed_commands (processed_at);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS processed_commands;
-- +goose StatementEnd

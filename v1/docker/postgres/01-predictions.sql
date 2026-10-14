-- Một dòng là một lần chấm điểm một Máy. Không có khóa chính: ghi ít nhất một lần nên dòng trùng được phép.
CREATE TABLE predictions (
    machine_id    text             NOT NULL,
    window_end    timestamptz      NOT NULL,
    cycle         integer          NOT NULL,
    rul_pred      double precision NOT NULL,
    failing_prob  double precision NOT NULL,
    model_version text             NOT NULL,
    written_at    timestamptz      NOT NULL DEFAULT now()
);
CREATE INDEX ON predictions (window_end);
CREATE INDEX ON predictions (machine_id, window_end);

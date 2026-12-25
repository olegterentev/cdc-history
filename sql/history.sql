-- В один момент действует последняя версия по порядку фиксации в WAL.
WITH ranked AS (
    SELECT *, row_number() OVER (
        PARTITION BY account_id, effective_at ORDER BY end_lsn DESC, seq DESC
    ) AS rn
    FROM events
), states AS (
    SELECT *, lag(owner_name) OVER w AS prev_owner,
           lag(status) OVER w AS prev_status, lag(op) OVER w AS prev_op
    FROM ranked WHERE rn = 1
    WINDOW w AS (PARTITION BY account_id ORDER BY effective_at)
), boundaries AS (
    SELECT * FROM states
    WHERE op = 'D' OR prev_op IS NULL OR prev_op = 'D'
       OR owner_name IS DISTINCT FROM prev_owner
       OR status IS DISTINCT FROM prev_status
), spans AS (
    SELECT account_id, owner_name, status, op, effective_at AS valid_from,
           lead(effective_at) OVER (PARTITION BY account_id ORDER BY effective_at) AS valid_to
    FROM boundaries
)
-- DELETE закрывает интервал, но сам версией счёта не становится.
SELECT account_id, owner_name, status, valid_from, valid_to, valid_to IS NULL AS is_current
FROM spans WHERE op <> 'D'
ORDER BY account_id, valid_from;

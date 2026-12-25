SELECT account_id, owner_name, status
FROM history
WHERE account_id = $id
  AND valid_from <= $at_time
  AND (valid_to IS NULL OR $at_time < valid_to);

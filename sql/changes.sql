UPDATE accounts SET owner_name='Борис', effective_at='2026-03-03 12:00+00' WHERE account_id=101;
-- Техническая запись без смены владельца или статуса.
UPDATE accounts SET effective_at='2026-03-05 08:00+00' WHERE account_id=101;
UPDATE accounts SET status='blocked', effective_at='2026-03-12 09:00+00' WHERE account_id=101;
UPDATE accounts SET status='closed', effective_at='2026-03-04 15:00+00' WHERE account_id=202;
DELETE FROM accounts WHERE account_id=303;

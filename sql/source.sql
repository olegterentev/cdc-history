-- Учебная база создаётся отдельно. Публикация охватывает только справочник.
CREATE TABLE IF NOT EXISTS public.accounts (
    account_id bigint PRIMARY KEY,
    owner_name varchar(80) NOT NULL,
    status varchar(16) NOT NULL CHECK (status IN ('active', 'blocked', 'closed')),
    effective_at timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS demo_steps (step int PRIMARY KEY);
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'accounts_pub') THEN
        CREATE PUBLICATION accounts_pub FOR TABLE public.accounts
            WITH (publish = 'insert, update, delete');
    END IF;
END $$;

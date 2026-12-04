-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/tables/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/tables/new.sql (pg_dump version 18.6)
--
-- Review it, then apply it with: psql -v ON_ERROR_STOP=1 -f patch.sql

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;
SET default_tablespace = '';
SET default_table_access_method = heap;

BEGIN;

-- ============================================================
-- Drop objects that were removed or are re-created below
-- ============================================================

-- Drop CHECK CONSTRAINT event_id_chk on public.event (changed; re-created below)
ALTER TABLE IF EXISTS public.event DROP CONSTRAINT IF EXISTS event_id_chk;

-- Drop CHECK CONSTRAINT account_flag_chk on public.account (removed)
ALTER TABLE IF EXISTS public.account DROP CONSTRAINT IF EXISTS account_flag_chk;

-- Drop CHECK CONSTRAINT account_balance_chk on public.account (changed; re-created below)
ALTER TABLE IF EXISTS public.account DROP CONSTRAINT IF EXISTS account_balance_chk;

-- ============================================================
-- Create and change objects
-- ============================================================

-- Add TYPE public.tier
CREATE TYPE public.tier AS ENUM (
    'basic',
    'gold'
);

-- Change TABLE public.account
-- NOTE: if "Renamed Col" is a renamed "Mixed Name", replace this statement with
--     ALTER TABLE public.account RENAME COLUMN "Mixed Name" TO "Renamed Col";
-- and remove the DROP COLUMN of the old name in the DESTRUCTIVE section.
ALTER TABLE public.account ADD COLUMN "Renamed Col" integer;
ALTER TABLE public.account ADD COLUMN opened date DEFAULT CURRENT_DATE NOT NULL;
-- Add SEQUENCE public.account_serial_no_seq, which the new column serial_no uses
CREATE SEQUENCE public.account_serial_no_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER TABLE public.account ADD COLUMN serial_no integer NOT NULL DEFAULT nextval('public.account_serial_no_seq'::regclass);
ALTER TABLE public.account ADD COLUMN ident bigint NOT NULL GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.account_ident_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);
ALTER TABLE public.account ADD COLUMN tripled integer GENERATED ALWAYS AS ((account_id * 3)) STORED;
ALTER TABLE public.account ADD COLUMN tier public.tier;
-- WARNING: required is NOT NULL and has no default, so adding it fails if the table has rows.
ALTER TABLE public.account ADD COLUMN required text NOT NULL;
-- WARNING: code changes type from text to character varying(30).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.account ALTER COLUMN code TYPE character varying(30) COLLATE pg_catalog."C" USING code::character varying(30);
ALTER TABLE public.account ALTER COLUMN label TYPE text COLLATE pg_catalog."C";
ALTER TABLE public.account ALTER COLUMN label DROP NOT NULL;
ALTER TABLE public.account ALTER COLUMN balance DROP DEFAULT;
-- WARNING: balance changes type from numeric(12,2) to numeric(14,2).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.account ALTER COLUMN balance TYPE numeric(14,2) USING balance::numeric(14,2);
ALTER TABLE public.account ALTER COLUMN balance SET DEFAULT 1;
ALTER TABLE public.account ALTER COLUMN status SET DEFAULT CASE
    WHEN false THEN 'x'::text
    ELSE NULL::text
END;
-- WARNING: setting NOT NULL on status fails if the column has NULL values.
ALTER TABLE public.account ALTER COLUMN status SET NOT NULL;
-- NOTE: SET EXPRESSION needs PostgreSQL 17 or later.
ALTER TABLE public.account ALTER COLUMN doubled SET EXPRESSION AS ((account_id * 4));
ALTER TABLE public.account ALTER COLUMN frozen DROP EXPRESSION;
ALTER TABLE ONLY public.account ALTER COLUMN label SET STATISTICS 300;

-- Re-create CHECK CONSTRAINT account_balance_chk on public.account
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.account
    ADD CONSTRAINT account_balance_chk CHECK ((balance >= (1)::numeric));
COMMENT ON CONSTRAINT account_balance_chk ON public.account IS 'Balance check';

-- Add CHECK CONSTRAINT account_code_chk on public.account
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.account
    ADD CONSTRAINT account_code_chk CHECK (((code)::text <> ''::text));

-- Add COMMENT on COLUMN account."Renamed Col" in schema public
COMMENT ON COLUMN public.account."Renamed Col" IS 'Renamed in new.sql';

-- Add SEQUENCE OWNED BY public.account_serial_no_seq
ALTER SEQUENCE public.account_serial_no_seq OWNED BY public.account.serial_no;

-- Change TABLE public.base_item
ALTER TABLE public.base_item ADD COLUMN price integer;

-- Change TABLE public.event
ALTER TABLE public.event ADD COLUMN info text DEFAULT ''::text NOT NULL;
ALTER TABLE public.event ADD COLUMN note text;
-- WARNING: event_id changes type from bigint to numeric(20,0).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.event ALTER COLUMN event_id TYPE numeric(20,0) USING event_id::numeric(20,0);

-- Re-create CHECK CONSTRAINT event_id_chk on public.event
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.event
    ADD CONSTRAINT event_id_chk CHECK ((event_id >= (0)::numeric));

-- Change SEQUENCE public.ledger_ledger_id_seq
ALTER TABLE public.ledger ALTER COLUMN ledger_id SET GENERATED ALWAYS
    SET START WITH 1
    SET INCREMENT BY 10
    SET NO MINVALUE
    SET NO MAXVALUE
    SET CACHE 1;

-- Change TABLE public.special_item
ALTER TABLE public.special_item ADD COLUMN more integer;

-- ============================================================
-- DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop COLUMN old_flag from TABLE public.account (removed)
ALTER TABLE IF EXISTS public.account DROP COLUMN IF EXISTS old_flag;

-- Drop COLUMN "Mixed Name" from TABLE public.account (removed)
ALTER TABLE IF EXISTS public.account DROP COLUMN IF EXISTS "Mixed Name";

-- Drop COLUMN "user" from TABLE public.account (removed)
ALTER TABLE IF EXISTS public.account DROP COLUMN IF EXISTS "user";

COMMIT;

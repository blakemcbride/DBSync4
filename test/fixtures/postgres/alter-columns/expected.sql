-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/alter-columns/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/alter-columns/new.sql (pg_dump version 18.6)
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

-- Drop FK CONSTRAINT invoice_customer_fkey on public.invoice (changed; re-created below)
ALTER TABLE IF EXISTS public.invoice DROP CONSTRAINT IF EXISTS invoice_customer_fkey;

-- Drop INDEX public.invoice_issued_idx (changed; re-created below)
DROP INDEX IF EXISTS public.invoice_issued_idx;

-- Drop CHECK CONSTRAINT customer_status_chk on public.customer (changed; re-created below)
ALTER TABLE IF EXISTS public.customer DROP CONSTRAINT IF EXISTS customer_status_chk;

-- ============================================================
-- Create and change objects
-- ============================================================

-- Change TABLE public.customer
-- WARNING: name changes type from character varying(40) to character varying(80).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.customer ALTER COLUMN name TYPE character varying(80) USING name::character varying(80);
-- WARNING: setting NOT NULL on email fails if the column has NULL values.
ALTER TABLE public.customer ALTER COLUMN email SET NOT NULL;
ALTER TABLE public.customer ALTER COLUMN status SET DEFAULT 'I'::bpchar;

-- Re-create CHECK CONSTRAINT customer_status_chk on public.customer
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.customer
    ADD CONSTRAINT customer_status_chk CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar) OR (status = 'D'::bpchar)));

-- Change TABLE public.invoice
ALTER TABLE public.invoice ADD COLUMN paid_on date;
ALTER TABLE public.invoice ALTER COLUMN amount DROP DEFAULT;
-- WARNING: amount changes type from integer to bigint.
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.invoice ALTER COLUMN amount TYPE bigint USING amount::bigint;

-- Add INDEX public.customer_email_idx
-- WARNING: this fails if existing rows have duplicate values.
CREATE UNIQUE INDEX customer_email_idx ON public.customer USING btree (email);

-- Re-create INDEX public.invoice_issued_idx
CREATE INDEX invoice_issued_idx ON public.invoice USING btree (issued DESC);

-- Re-create FK CONSTRAINT invoice_customer_fkey on public.invoice
-- WARNING: this fails if existing rows refer to rows that do not exist.
ALTER TABLE ONLY public.invoice
    ADD CONSTRAINT invoice_customer_fkey FOREIGN KEY (customer_id) REFERENCES public.customer(customer_id) ON DELETE CASCADE;

-- ============================================================
-- DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop TABLE public.obsolete (removed)
DROP TABLE IF EXISTS public.obsolete;

-- Drop COLUMN legacy_code from TABLE public.customer (removed)
ALTER TABLE IF EXISTS public.customer DROP COLUMN IF EXISTS legacy_code;

COMMIT;

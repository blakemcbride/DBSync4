-- DBSync4 patch
--   from: test/fixtures/postgres/alter-columns/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/alter-columns/new.sql (pg_dump version 18.6)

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

-- ============================================================
-- Drop objects that were removed or are re-created below
-- ============================================================

-- Drop FK CONSTRAINT invoice_customer_fkey on public.invoice (changed; re-created below)
ALTER TABLE IF EXISTS public.invoice DROP CONSTRAINT IF EXISTS invoice_customer_fkey;

-- Drop INDEX public.invoice_issued_idx (changed; re-created below)
DROP INDEX IF EXISTS public.invoice_issued_idx;

-- ============================================================
-- Create and change objects
-- ============================================================

-- MANUAL: TABLE public.customer changed: changing tables is not supported yet.
-- Old definition:
--     CREATE TABLE public.customer (
--         customer_id integer NOT NULL,
--         name character varying(40) NOT NULL,
--         email character varying(80),
--         status character(1) DEFAULT 'A'::bpchar NOT NULL,
--         notes text,
--         legacy_code character(4),
--         CONSTRAINT customer_status_chk CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar)))
--     );
-- New definition:
--     CREATE TABLE public.customer (
--         customer_id integer NOT NULL,
--         name character varying(80) NOT NULL,
--         email character varying(80) NOT NULL,
--         status character(1) DEFAULT 'I'::bpchar NOT NULL,
--         notes text,
--         CONSTRAINT customer_status_chk CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar) OR (status = 'D'::bpchar)))
--     );

-- MANUAL: TABLE public.invoice changed: changing tables is not supported yet.
-- Old definition:
--     CREATE TABLE public.invoice (
--         invoice_id bigint NOT NULL,
--         customer_id integer NOT NULL,
--         amount integer DEFAULT 0 NOT NULL,
--         issued date NOT NULL
--     );
-- New definition:
--     CREATE TABLE public.invoice (
--         invoice_id bigint NOT NULL,
--         customer_id integer NOT NULL,
--         amount bigint NOT NULL,
--         issued date NOT NULL,
--         paid_on date
--     );

-- Add INDEX public.customer_email_idx
CREATE UNIQUE INDEX customer_email_idx ON public.customer USING btree (email);

-- Re-create INDEX public.invoice_issued_idx
CREATE INDEX invoice_issued_idx ON public.invoice USING btree (issued DESC);

-- Re-create FK CONSTRAINT invoice_customer_fkey on public.invoice
ALTER TABLE ONLY public.invoice
    ADD CONSTRAINT invoice_customer_fkey FOREIGN KEY (customer_id) REFERENCES public.customer(customer_id) ON DELETE CASCADE;

-- ============================================================
-- DESTRUCTIVE: drop removed tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop TABLE public.obsolete (removed)
DROP TABLE IF EXISTS public.obsolete;

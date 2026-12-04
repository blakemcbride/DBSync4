-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/booklion-pg18/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/booklion-pg18/new.sql (pg_dump version 18.6)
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

-- Drop CHECK CONSTRAINT login_user_banned_chk on public.login_user (removed)
ALTER TABLE IF EXISTS public.login_user DROP CONSTRAINT IF EXISTS login_user_banned_chk;

-- ============================================================
-- Create and change objects
-- ============================================================

-- Change TABLE public.login_user
-- WARNING: record_change_date is NOT NULL and has no default, so adding it fails if the table has rows.
ALTER TABLE public.login_user ADD COLUMN record_change_date timestamp without time zone NOT NULL;
-- WARNING: record_change_type is NOT NULL and has no default, so adding it fails if the table has rows.
ALTER TABLE public.login_user ADD COLUMN record_change_type character(1) NOT NULL;
-- WARNING: record_user_id is NOT NULL and has no default, so adding it fails if the table has rows.
ALTER TABLE public.login_user ADD COLUMN record_user_id bigint NOT NULL;
ALTER TABLE public.login_user ADD COLUMN user_status character(1) DEFAULT 'A'::bpchar NOT NULL;

-- Add CHECK CONSTRAINT login_rct_chk on public.login_user
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.login_user
    ADD CONSTRAINT login_rct_chk CHECK (((record_change_type = 'N'::bpchar) OR (record_change_type = 'M'::bpchar) OR (record_change_type = 'D'::bpchar)));

-- Add CHECK CONSTRAINT login_user_status_chk on public.login_user
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.login_user
    ADD CONSTRAINT login_user_status_chk CHECK (((user_status = 'A'::bpchar) OR (user_status = 'D'::bpchar) OR (user_status = 'B'::bpchar)));

-- Add COMMENT on COLUMN login_user.user_status in schema public
COMMENT ON COLUMN public.login_user.user_status IS 'Active / Deleted / Banned';

-- Add TABLE public.login_user_h
CREATE TABLE public.login_user_h (
    history_id bigint NOT NULL,
    user_id bigint NOT NULL,
    user_password character(80) NOT NULL,
    user_fname character varying(20) NOT NULL,
    user_lname character varying(20) NOT NULL,
    email_address character varying(80) NOT NULL,
    birth_date integer NOT NULL,
    sex character(1) DEFAULT 'U'::bpchar NOT NULL,
    when_added timestamp without time zone NOT NULL,
    when_authorized timestamp without time zone,
    administrator character(1) DEFAULT 'N'::bpchar NOT NULL,
    current_uuid character(36),
    uuid_last_used timestamp without time zone,
    new_email character varying(80),
    new_password character(80),
    user_status character(1) DEFAULT 'A'::bpchar NOT NULL,
    record_change_date timestamp without time zone NOT NULL,
    record_change_type character(1) NOT NULL,
    record_user_id bigint NOT NULL,
    CONSTRAINT loginh_rct_chk CHECK (((record_change_type = 'N'::bpchar) OR (record_change_type = 'M'::bpchar) OR (record_change_type = 'D'::bpchar))),
    CONSTRAINT loginh_user_admin_chk CHECK (((administrator = 'N'::bpchar) OR (administrator = 'Y'::bpchar))),
    CONSTRAINT loginh_user_sex_chk CHECK (((sex = 'U'::bpchar) OR (sex = 'M'::bpchar) OR (sex = 'F'::bpchar))),
    CONSTRAINT loginh_user_status_chk CHECK (((user_status = 'A'::bpchar) OR (user_status = 'D'::bpchar) OR (user_status = 'B'::bpchar)))
);

-- Add SEQUENCE public.login_user_h_history_id_seq
CREATE SEQUENCE public.login_user_h_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- Add SEQUENCE OWNED BY public.login_user_h_history_id_seq
ALTER SEQUENCE public.login_user_h_history_id_seq OWNED BY public.login_user_h.history_id;

-- Add DEFAULT history_id on public.login_user_h
ALTER TABLE ONLY public.login_user_h ALTER COLUMN history_id SET DEFAULT nextval('public.login_user_h_history_id_seq'::regclass);

-- Add CONSTRAINT login_user_h_pkey on public.login_user_h
ALTER TABLE ONLY public.login_user_h
    ADD CONSTRAINT login_user_h_pkey PRIMARY KEY (history_id);

-- Add INDEX public.login_user_h_record_user_idx
CREATE INDEX login_user_h_record_user_idx ON public.login_user_h USING btree (record_user_id);

-- Add INDEX public.login_user_record_user_idx
CREATE INDEX login_user_record_user_idx ON public.login_user USING btree (record_user_id);

-- Add FK CONSTRAINT login_user_rec_user_fkey on public.login_user
-- WARNING: this fails if existing rows refer to rows that do not exist.
ALTER TABLE ONLY public.login_user
    ADD CONSTRAINT login_user_rec_user_fkey FOREIGN KEY (record_user_id) REFERENCES public.login_user(user_id);

-- Add FK CONSTRAINT login_user_rech_user_fkey on public.login_user_h
ALTER TABLE ONLY public.login_user_h
    ADD CONSTRAINT login_user_rech_user_fkey FOREIGN KEY (record_user_id) REFERENCES public.login_user(user_id);

-- ============================================================
-- DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop COLUMN user_banned from TABLE public.login_user (removed)
ALTER TABLE IF EXISTS public.login_user DROP COLUMN IF EXISTS user_banned;

COMMIT;

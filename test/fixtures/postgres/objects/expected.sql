-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/objects/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/objects/new.sql (pg_dump version 18.6)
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

-- Drop POLICY item_all on public.item (changed; re-created below)
DROP POLICY IF EXISTS item_all ON public.item;

-- Drop FK CONSTRAINT item_note_legacy_fkey on public.item_note (removed)
ALTER TABLE IF EXISTS public.item_note DROP CONSTRAINT IF EXISTS item_note_legacy_fkey;

-- Drop FK CONSTRAINT item_note_item_fkey on public.item_note (changed; re-created below)
ALTER TABLE IF EXISTS public.item_note DROP CONSTRAINT IF EXISTS item_note_item_fkey;

-- Drop FK CONSTRAINT item_note_code_fkey on public.item_note (re-created below because a key it references is re-created)
ALTER TABLE IF EXISTS public.item_note DROP CONSTRAINT IF EXISTS item_note_code_fkey;

-- Drop TRIGGER item_touch on public.item (changed; re-created below)
DROP TRIGGER IF EXISTS item_touch ON public.item;

-- Drop INDEX public.item_price_idx (changed; re-created below)
DROP INDEX IF EXISTS public.item_price_idx;

-- Drop INDEX public.item_gone_idx (removed)
DROP INDEX IF EXISTS public.item_gone_idx;

-- Drop CONSTRAINT item_code_key on public.item (changed; re-created below)
ALTER TABLE IF EXISTS public.item DROP CONSTRAINT IF EXISTS item_code_key;

-- Drop MATERIALIZED VIEW public.item_stats (changed; re-created below)
DROP MATERIALIZED VIEW IF EXISTS public.item_stats;

-- Drop VIEW public.item_old_view (removed)
DROP VIEW IF EXISTS public.item_old_view;

-- Drop VIEW public.item_active (changed; re-created below)
DROP VIEW IF EXISTS public.item_active;

-- Drop COMMENT on COLUMN item.price in schema public (removed)
COMMENT ON COLUMN public.item.price IS NULL;

-- Drop FUNCTION public.item_total() (changed; re-created below)
DROP FUNCTION IF EXISTS public.item_total();

-- ============================================================
-- Create and change objects
-- ============================================================

-- Add SCHEMA rpt
CREATE SCHEMA rpt;

-- Add EXTENSION citext
CREATE EXTENSION IF NOT EXISTS citext WITH SCHEMA public;

-- Add COMMENT on EXTENSION citext
COMMENT ON EXTENSION citext IS 'data type for case-insensitive character strings';

-- Add TYPE public.item_kind
CREATE TYPE public.item_kind AS ENUM (
    'basic',
    'premium'
);

-- Add DOMAIN public.positive_int
CREATE DOMAIN public.positive_int AS integer
	CONSTRAINT positive_int_check CHECK ((VALUE > 0));

-- Change COMMENT on COLUMN item.code in schema public
COMMENT ON COLUMN public.item.code IS 'Item code (unique)';

-- Add FUNCTION public.item_label(public.item)
CREATE FUNCTION public.item_label(i public.item) RETURNS text
    LANGUAGE sql STABLE
    BEGIN ATOMIC
 SELECT ((((i).code)::text || ':'::text) || (i).item_id);
END;

-- Add PROCEDURE public.item_reset()
CREATE PROCEDURE public.item_reset()
    LANGUAGE sql
    AS $$ UPDATE public.item SET seq_no = 0 $$;

-- Re-create FUNCTION public.item_total()
-- WARNING: its result type changed, so it is dropped and created again.  Views, indexes,
-- defaults and the like that use it are re-created too, but the drop fails if another
-- routine with a SQL-standard body or a generated column uses it.
CREATE FUNCTION public.item_total() RETURNS bigint
    LANGUAGE sql
    AS $$ SELECT count(*) FROM public.item $$;

-- Change FUNCTION public.item_touch()
CREATE OR REPLACE FUNCTION public.item_touch() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN NEW.seq_no := NEW.seq_no + 1; RETURN NEW; END; $$;

-- Add TABLE public.event
CREATE TABLE public.event (
    event_id bigint NOT NULL,
    happened date NOT NULL,
    info text
)
PARTITION BY RANGE (happened);

-- Add TABLE public.event_2026
CREATE TABLE public.event_2026 (
    event_id bigint CONSTRAINT event_event_id_not_null NOT NULL,
    happened date CONSTRAINT event_happened_not_null NOT NULL,
    info text
);

-- Re-create VIEW public.item_active
CREATE VIEW public.item_active AS
 SELECT item_id,
    code,
    price
   FROM public.item
  WHERE active;
COMMENT ON VIEW public.item_active IS 'Active items';
GRANT SELECT ON TABLE public.item_active TO PUBLIC;

-- Add COMMENT on TABLE item_note in schema public
COMMENT ON TABLE public.item_note IS 'Notes about items';

-- Change SEQUENCE public.item_seq
ALTER SEQUENCE public.item_seq
    START WITH 1
    INCREMENT BY 10
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- Re-create MATERIALIZED VIEW public.item_stats
-- WARNING: it is created again without data; refresh it after the patch.
CREATE MATERIALIZED VIEW public.item_stats AS
 SELECT count(*) AS n,
    max(price) AS top
   FROM public.item
  WITH NO DATA;

-- Add TABLE public.item_tag
CREATE TABLE public.item_tag (
    tag public.citext NOT NULL,
    kind public.item_kind DEFAULT 'basic'::public.item_kind NOT NULL,
    weight public.positive_int
);

-- Add SEQUENCE public.note_seq
CREATE SEQUENCE public.note_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

-- Add SEQUENCE OWNED BY public.note_seq
ALTER SEQUENCE public.note_seq OWNED BY public.item_note.note_id;

-- Add TABLE rpt.daily
CREATE TABLE rpt.daily (
    day date NOT NULL,
    total numeric
);

-- Add TABLE ATTACH public.event_2026
ALTER TABLE ONLY public.event ATTACH PARTITION public.event_2026 FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');

-- Add DEFAULT note_id on public.item_note
ALTER TABLE ONLY public.item_note ALTER COLUMN note_id SET DEFAULT nextval('public.note_seq'::regclass);

-- Re-create CONSTRAINT item_code_key on public.item
-- WARNING: this fails if existing rows have duplicate values.
ALTER TABLE ONLY public.item
    ADD CONSTRAINT item_code_key UNIQUE (code) WITH (fillfactor='90');

-- Add CONSTRAINT item_tag_pkey on public.item_tag
ALTER TABLE ONLY public.item_tag
    ADD CONSTRAINT item_tag_pkey PRIMARY KEY (tag);

-- Add CONSTRAINT daily_pkey on rpt.daily
ALTER TABLE ONLY rpt.daily
    ADD CONSTRAINT daily_pkey PRIMARY KEY (day);

-- Add INDEX public.event_happened_idx
CREATE INDEX event_happened_idx ON ONLY public.event USING btree (happened);

-- Add INDEX public.event_2026_happened_idx
CREATE INDEX event_2026_happened_idx ON public.event_2026 USING btree (happened);

-- Add INDEX public.item_code_lower_idx
CREATE INDEX item_code_lower_idx ON public.item USING btree (lower((code)::text)) WHERE active;

-- Re-create INDEX public.item_price_idx
CREATE INDEX item_price_idx ON public.item USING btree (price DESC);

-- Add INDEX ATTACH public.event_2026_happened_idx
ALTER INDEX public.event_happened_idx ATTACH PARTITION public.event_2026_happened_idx;

-- Re-create TRIGGER item_touch on public.item
CREATE TRIGGER item_touch BEFORE INSERT OR UPDATE ON public.item FOR EACH ROW EXECUTE FUNCTION public.item_touch();

-- Re-create FK CONSTRAINT item_note_code_fkey on public.item_note
ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_code_fkey FOREIGN KEY (code) REFERENCES public.item(code);

-- Re-create FK CONSTRAINT item_note_item_fkey on public.item_note
-- WARNING: this fails if existing rows refer to rows that do not exist.
ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_item_fkey FOREIGN KEY (item_id) REFERENCES public.item(item_id) ON DELETE CASCADE;

-- Re-create POLICY item_all on public.item
CREATE POLICY item_all ON public.item USING (active);

-- ============================================================
-- DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop SEQUENCE public.unused_seq (removed)
DROP SEQUENCE IF EXISTS public.unused_seq;

-- Drop TABLE public.legacy (removed)
DROP TABLE IF EXISTS public.legacy;

-- Drop TABLE old_rpt.summary (removed)
DROP TABLE IF EXISTS old_rpt.summary;

-- Drop FUNCTION public.old_helper(integer) (removed)
DROP FUNCTION IF EXISTS public.old_helper(integer);

-- Drop EXTENSION pg_trgm (removed)
DROP EXTENSION IF EXISTS pg_trgm;

-- Drop SCHEMA old_rpt (removed)
DROP SCHEMA IF EXISTS old_rpt;

COMMIT;

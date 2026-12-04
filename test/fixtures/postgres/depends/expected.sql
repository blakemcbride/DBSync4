-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/depends/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/depends/new.sql (pg_dump version 18.6)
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

-- ============================================================
-- Add enum values.  Each commits on its own, before the transaction, because a value
-- added inside a transaction cannot be used until the transaction commits.
-- ============================================================

-- Change TYPE public.mood
ALTER TYPE public.mood ADD VALUE IF NOT EXISTS 'happy' BEFORE 'ok';
ALTER TYPE public.mood ADD VALUE IF NOT EXISTS 'meh' AFTER 'ok';
ALTER TYPE public.mood ADD VALUE IF NOT EXISTS 'angry' AFTER 'sad';

BEGIN;

-- ============================================================
-- Drop objects that were removed or are re-created below
-- ============================================================

-- Drop POLICY person_named on public.person (re-created below because something it uses is dropped or changed)
DROP POLICY IF EXISTS person_named ON public.person;

-- Drop TRIGGER person_names_ins on public.person_names (re-created below because something it uses is dropped or changed)
DROP TRIGGER IF EXISTS person_names_ins ON public.person_names;

-- Drop TRIGGER person_name_trg on public.person (re-created below because something it uses is dropped or changed)
DROP TRIGGER IF EXISTS person_name_trg ON public.person;

-- Drop INDEX public.name_counts_name_idx (re-created below because something it uses is dropped or changed)
DROP INDEX IF EXISTS public.name_counts_name_idx;

-- Drop VIEW public.person_names_upper (re-created below because something it uses is dropped or changed)
DROP VIEW IF EXISTS public.person_names_upper;

-- Drop VIEW public.person_calc (re-created below because something it uses is dropped or changed)
DROP VIEW IF EXISTS public.person_calc;

-- Drop MATERIALIZED VIEW public.name_counts (re-created below because something it uses is dropped or changed)
DROP MATERIALIZED VIEW IF EXISTS public.name_counts;

-- Drop VIEW public.person_names (re-created below because something it uses is dropped or changed)
DROP VIEW IF EXISTS public.person_names;

-- Drop the default of v on TABLE public.calc_log (set again below because a routine it calls is re-created)
ALTER TABLE IF EXISTS public.calc_log ALTER COLUMN v DROP DEFAULT;

-- Drop VIEW public.active_names (re-created below because something it uses is dropped or changed)
DROP VIEW IF EXISTS public.active_names;

-- Drop VIEW public.active_people (changed; re-created below)
DROP VIEW IF EXISTS public.active_people;

-- Drop FUNCTION public.calc(integer) (changed; re-created below)
DROP FUNCTION IF EXISTS public.calc(integer);

-- ============================================================
-- Create and change objects
-- ============================================================

-- Re-create FUNCTION public.calc(integer)
-- WARNING: its result type changed, so it is dropped and created again.  Views, indexes,
-- defaults and the like that use it are re-created too, but the drop fails if another
-- routine with a SQL-standard body or a generated column uses it.
CREATE FUNCTION public.calc(a integer) RETURNS bigint
    LANGUAGE sql IMMUTABLE
    AS $$ SELECT a * 2 $$;

-- Change TABLE public.person
-- WARNING: name changes type from character varying(20) to character varying(40).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE public.person ALTER COLUMN name TYPE character varying(40) USING name::character varying(40);
ALTER TABLE public.person ALTER COLUMN mood SET DEFAULT 'meh'::public.mood;

-- Add CHECK CONSTRAINT person_mood_chk on public.person
-- WARNING: this fails if existing rows do not pass the check.
ALTER TABLE public.person
    ADD CONSTRAINT person_mood_chk CHECK ((mood <> 'angry'::public.mood));

-- Re-create VIEW public.active_people
CREATE VIEW public.active_people AS
 SELECT person_id,
    name,
    score
   FROM public.person
  WHERE (score > 10);

-- Re-create VIEW public.active_names
CREATE VIEW public.active_names AS
 SELECT person_id
   FROM public.active_people;

-- Set the default of v on TABLE public.calc_log again
ALTER TABLE public.calc_log ALTER COLUMN v SET DEFAULT public.calc(1);

-- Re-create VIEW public.person_names
CREATE VIEW public.person_names AS
 SELECT person_id,
    name
   FROM public.person;
COMMENT ON VIEW public.person_names IS 'Names';
GRANT SELECT ON TABLE public.person_names TO PUBLIC;

-- Re-create MATERIALIZED VIEW public.name_counts
-- WARNING: it is created again without data; refresh it after the patch.
CREATE MATERIALIZED VIEW public.name_counts AS
 SELECT name,
    count(*) AS n
   FROM public.person_names
  GROUP BY name
  WITH NO DATA;

-- Re-create VIEW public.person_calc
CREATE VIEW public.person_calc AS
 SELECT person_id,
    public.calc(score) AS c
   FROM public.person;

-- Re-create VIEW public.person_names_upper
CREATE VIEW public.person_names_upper AS
 SELECT person_id,
    upper((name)::text) AS uname
   FROM public.person_names;

-- Re-create INDEX public.name_counts_name_idx
CREATE INDEX name_counts_name_idx ON public.name_counts USING btree (name);

-- Re-create TRIGGER person_name_trg on public.person
CREATE TRIGGER person_name_trg BEFORE UPDATE OF name ON public.person FOR EACH ROW EXECUTE FUNCTION public.touch();

-- Re-create TRIGGER person_names_ins on public.person_names
CREATE TRIGGER person_names_ins INSTEAD OF INSERT ON public.person_names FOR EACH ROW EXECUTE FUNCTION public.person_names_ins();

-- Re-create POLICY person_named on public.person
CREATE POLICY person_named ON public.person USING (((name)::text <> ''::text));

COMMIT;

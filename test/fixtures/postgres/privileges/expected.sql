-- DBSync4 5.0 patch
--   from: test/fixtures/postgres/privileges/old.sql (pg_dump version 18.6)
--   to:   test/fixtures/postgres/privileges/new.sql (pg_dump version 18.6)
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

-- Drop VIEW app.v (re-created below because something it uses is dropped or changed)
DROP VIEW IF EXISTS app.v;

-- ============================================================
-- Create and change objects
-- ============================================================

-- Add SCHEMA extra
CREATE SCHEMA extra;
ALTER SCHEMA extra OWNER TO dbsync_alice;

-- Change DEFAULT PRIVILEGES FOR TABLES of postgres in schema app
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA app REVOKE SELECT ON TABLES FROM dbsync_alice;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA app GRANT INSERT ON TABLES TO dbsync_bob;

-- Set DEFAULT PRIVILEGES FOR SEQUENCES of dbsync_bob
ALTER DEFAULT PRIVILEGES FOR ROLE dbsync_bob GRANT USAGE ON SEQUENCES TO dbsync_alice;

-- Change the owner of FUNCTION app.g()
ALTER FUNCTION app.g() OWNER TO dbsync_alice;

-- Add TABLE app.fresh
CREATE TABLE app.fresh (
    id integer
);
ALTER TABLE app.fresh OWNER TO dbsync_bob;

-- Change the owner of TABLE app.owned
ALTER TABLE app.owned OWNER TO dbsync_bob;

-- Change TABLE app.t
-- WARNING: a changes type from text to character varying(20).
-- This can rewrite the table, and fails if a value does not convert.
ALTER TABLE app.t ALTER COLUMN a TYPE character varying(20) USING a::character varying(20);

-- Re-create VIEW app.v
CREATE VIEW app.v AS
 SELECT id,
    a
   FROM app.t;
ALTER VIEW app.v OWNER TO postgres;
GRANT SELECT,INSERT ON TABLE app.v TO dbsync_bob;

-- Add SEQUENCE extra.seq
CREATE SEQUENCE extra.seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE extra.seq OWNER TO postgres;

-- Reset privileges on TYPE mood in schema app
GRANT ALL ON TYPE app.mood TO PUBLIC;

-- Change privileges on SCHEMA app
REVOKE USAGE ON SCHEMA app FROM dbsync_alice;
GRANT CREATE ON SCHEMA app TO dbsync_bob;

-- Change privileges on FUNCTION f(x integer) in schema app
REVOKE ALL ON FUNCTION app.f(x integer) FROM dbsync_alice;
GRANT ALL ON FUNCTION app.f(x integer) TO PUBLIC;
GRANT ALL ON FUNCTION app.f(x integer) TO dbsync_alice;

-- Set privileges on TABLE fresh in schema app
GRANT SELECT ON TABLE app.fresh TO dbsync_alice;

-- Reset privileges on SEQUENCE s2 in schema app
REVOKE USAGE ON SEQUENCE app.s2 FROM dbsync_bob;

-- Change privileges on SEQUENCE s in schema app
REVOKE USAGE ON SEQUENCE app.s FROM dbsync_bob;
GRANT USAGE ON SEQUENCE app.s TO dbsync_bob;
GRANT SELECT,UPDATE ON SEQUENCE app.s TO dbsync_alice;

-- Change privileges on TABLE t in schema app
REVOKE SELECT ON TABLE app.t FROM dbsync_alice;
GRANT SELECT,INSERT ON TABLE app.t TO dbsync_alice;

-- Change privileges on COLUMN t.a in schema app
REVOKE SELECT(a) ON TABLE app.t FROM dbsync_bob;
GRANT SELECT(a),UPDATE(a) ON TABLE app.t TO dbsync_bob;

-- Reset privileges on COLUMN t.b in schema app
REVOKE UPDATE(b) ON TABLE app.t FROM dbsync_bob;

-- ============================================================
-- DESTRUCTIVE: drop removed columns, tables, sequences, routines, types, schemas and extensions
-- ============================================================

-- Drop TABLE app.gone (removed)
DROP TABLE IF EXISTS app.gone;

COMMIT;

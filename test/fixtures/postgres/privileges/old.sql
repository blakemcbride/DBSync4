--
-- PostgreSQL database dump
--

\restrict dbsync

-- Dumped from database version 18.6
-- Dumped by pg_dump version 18.6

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

--
-- Name: app; Type: SCHEMA; Schema: -; Owner: postgres
--

CREATE SCHEMA app;


ALTER SCHEMA app OWNER TO postgres;

--
-- Name: mood; Type: TYPE; Schema: app; Owner: postgres
--

CREATE TYPE app.mood AS ENUM (
    'sad',
    'happy'
);


ALTER TYPE app.mood OWNER TO postgres;

--
-- Name: f(integer); Type: FUNCTION; Schema: app; Owner: postgres
--

CREATE FUNCTION app.f(x integer) RETURNS integer
    LANGUAGE sql
    AS $$SELECT x + 1$$;


ALTER FUNCTION app.f(x integer) OWNER TO postgres;

--
-- Name: g(); Type: FUNCTION; Schema: app; Owner: postgres
--

CREATE FUNCTION app.g() RETURNS integer
    LANGUAGE sql
    AS $$SELECT 1$$;


ALTER FUNCTION app.g() OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: gone; Type: TABLE; Schema: app; Owner: postgres
--

CREATE TABLE app.gone (
    id integer
);


ALTER TABLE app.gone OWNER TO postgres;

--
-- Name: owned; Type: TABLE; Schema: app; Owner: dbsync_alice
--

CREATE TABLE app.owned (
    id integer
);


ALTER TABLE app.owned OWNER TO dbsync_alice;

--
-- Name: s; Type: SEQUENCE; Schema: app; Owner: postgres
--

CREATE SEQUENCE app.s
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE app.s OWNER TO postgres;

--
-- Name: s2; Type: SEQUENCE; Schema: app; Owner: postgres
--

CREATE SEQUENCE app.s2
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE app.s2 OWNER TO postgres;

--
-- Name: t; Type: TABLE; Schema: app; Owner: postgres
--

CREATE TABLE app.t (
    id integer NOT NULL,
    a text,
    b text
);


ALTER TABLE app.t OWNER TO postgres;

--
-- Name: v; Type: VIEW; Schema: app; Owner: postgres
--

CREATE VIEW app.v AS
 SELECT id,
    a
   FROM app.t;


ALTER VIEW app.v OWNER TO postgres;

--
-- Name: t t_pkey; Type: CONSTRAINT; Schema: app; Owner: postgres
--

ALTER TABLE ONLY app.t
    ADD CONSTRAINT t_pkey PRIMARY KEY (id);


--
-- Name: SCHEMA app; Type: ACL; Schema: -; Owner: postgres
--

GRANT USAGE ON SCHEMA app TO dbsync_alice;


--
-- Name: TYPE mood; Type: ACL; Schema: app; Owner: postgres
--

REVOKE ALL ON TYPE app.mood FROM PUBLIC;


--
-- Name: FUNCTION f(x integer); Type: ACL; Schema: app; Owner: postgres
--

REVOKE ALL ON FUNCTION app.f(x integer) FROM PUBLIC;
GRANT ALL ON FUNCTION app.f(x integer) TO dbsync_alice;


--
-- Name: TABLE gone; Type: ACL; Schema: app; Owner: postgres
--

GRANT SELECT ON TABLE app.gone TO dbsync_bob;


--
-- Name: SEQUENCE s; Type: ACL; Schema: app; Owner: postgres
--

GRANT USAGE ON SEQUENCE app.s TO dbsync_bob;


--
-- Name: SEQUENCE s2; Type: ACL; Schema: app; Owner: postgres
--

GRANT USAGE ON SEQUENCE app.s2 TO dbsync_bob;


--
-- Name: TABLE t; Type: ACL; Schema: app; Owner: postgres
--

GRANT SELECT ON TABLE app.t TO dbsync_alice;


--
-- Name: COLUMN t.a; Type: ACL; Schema: app; Owner: postgres
--

GRANT SELECT(a) ON TABLE app.t TO dbsync_bob;


--
-- Name: COLUMN t.b; Type: ACL; Schema: app; Owner: postgres
--

GRANT UPDATE(b) ON TABLE app.t TO dbsync_bob;


--
-- Name: TABLE v; Type: ACL; Schema: app; Owner: postgres
--

GRANT SELECT ON TABLE app.v TO dbsync_alice WITH GRANT OPTION;


--
-- Name: DEFAULT PRIVILEGES FOR TABLES; Type: DEFAULT ACL; Schema: app; Owner: postgres
--

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA app GRANT SELECT ON TABLES TO dbsync_alice;


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


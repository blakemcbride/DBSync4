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
-- Name: mood; Type: TYPE; Schema: public; Owner: postgres
--

CREATE TYPE public.mood AS ENUM (
    'happy',
    'ok',
    'meh',
    'sad',
    'angry'
);


ALTER TYPE public.mood OWNER TO postgres;

--
-- Name: calc(integer); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.calc(a integer) RETURNS bigint
    LANGUAGE sql IMMUTABLE
    AS $$ SELECT a * 2 $$;


ALTER FUNCTION public.calc(a integer) OWNER TO postgres;

--
-- Name: person_names_ins(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.person_names_ins() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN RETURN NULL; END; $$;


ALTER FUNCTION public.person_names_ins() OWNER TO postgres;

--
-- Name: touch(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.touch() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN RETURN NEW; END; $$;


ALTER FUNCTION public.touch() OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: person; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.person (
    person_id integer NOT NULL,
    name character varying(40) NOT NULL,
    score integer DEFAULT 0 NOT NULL,
    mood public.mood DEFAULT 'meh'::public.mood,
    CONSTRAINT person_mood_chk CHECK ((mood <> 'angry'::public.mood))
);


ALTER TABLE public.person OWNER TO postgres;

--
-- Name: active_people; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.active_people AS
 SELECT person_id,
    name,
    score
   FROM public.person
  WHERE (score > 10);


ALTER VIEW public.active_people OWNER TO postgres;

--
-- Name: active_names; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.active_names AS
 SELECT person_id
   FROM public.active_people;


ALTER VIEW public.active_names OWNER TO postgres;

--
-- Name: calc_log; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.calc_log (
    id integer NOT NULL,
    v integer DEFAULT public.calc(1)
);


ALTER TABLE public.calc_log OWNER TO postgres;

--
-- Name: person_names; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.person_names AS
 SELECT person_id,
    name
   FROM public.person;


ALTER VIEW public.person_names OWNER TO postgres;

--
-- Name: VIEW person_names; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON VIEW public.person_names IS 'Names';


--
-- Name: name_counts; Type: MATERIALIZED VIEW; Schema: public; Owner: postgres
--

CREATE MATERIALIZED VIEW public.name_counts AS
 SELECT name,
    count(*) AS n
   FROM public.person_names
  GROUP BY name
  WITH NO DATA;


ALTER MATERIALIZED VIEW public.name_counts OWNER TO postgres;

--
-- Name: person_calc; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.person_calc AS
 SELECT person_id,
    public.calc(score) AS c
   FROM public.person;


ALTER VIEW public.person_calc OWNER TO postgres;

--
-- Name: person_names_upper; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.person_names_upper AS
 SELECT person_id,
    upper((name)::text) AS uname
   FROM public.person_names;


ALTER VIEW public.person_names_upper OWNER TO postgres;

--
-- Name: person_scores; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.person_scores AS
 SELECT person_id,
    score
   FROM public.person;


ALTER VIEW public.person_scores OWNER TO postgres;

--
-- Name: person person_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.person
    ADD CONSTRAINT person_pkey PRIMARY KEY (person_id);


--
-- Name: name_counts_name_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX name_counts_name_idx ON public.name_counts USING btree (name);


--
-- Name: person person_name_trg; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER person_name_trg BEFORE UPDATE OF name ON public.person FOR EACH ROW EXECUTE FUNCTION public.touch();


--
-- Name: person_names person_names_ins; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER person_names_ins INSTEAD OF INSERT ON public.person_names FOR EACH ROW EXECUTE FUNCTION public.person_names_ins();


--
-- Name: person; Type: ROW SECURITY; Schema: public; Owner: postgres
--

ALTER TABLE public.person ENABLE ROW LEVEL SECURITY;

--
-- Name: person person_named; Type: POLICY; Schema: public; Owner: postgres
--

CREATE POLICY person_named ON public.person USING (((name)::text <> ''::text));


--
-- Name: TABLE person_names; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT ON TABLE public.person_names TO PUBLIC;


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


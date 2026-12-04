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
-- Name: old_rpt; Type: SCHEMA; Schema: -; Owner: postgres
--

CREATE SCHEMA old_rpt;


ALTER SCHEMA old_rpt OWNER TO postgres;

--
-- Name: pg_trgm; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;


--
-- Name: EXTENSION pg_trgm; Type: COMMENT; Schema: -; Owner: 
--

COMMENT ON EXTENSION pg_trgm IS 'text similarity measurement and index searching based on trigrams';


--
-- Name: item_total(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.item_total() RETURNS integer
    LANGUAGE sql
    AS $$ SELECT count(*)::integer FROM public.item $$;


ALTER FUNCTION public.item_total() OWNER TO postgres;

--
-- Name: item_touch(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.item_touch() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN RETURN NEW; END; $$;


ALTER FUNCTION public.item_touch() OWNER TO postgres;

--
-- Name: old_helper(integer); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.old_helper(a integer) RETURNS integer
    LANGUAGE sql IMMUTABLE
    AS $$ SELECT a + 1 $$;


ALTER FUNCTION public.old_helper(a integer) OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: summary; Type: TABLE; Schema: old_rpt; Owner: postgres
--

CREATE TABLE old_rpt.summary (
    k text NOT NULL,
    v integer
);


ALTER TABLE old_rpt.summary OWNER TO postgres;

--
-- Name: item; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.item (
    item_id integer NOT NULL,
    code character varying(20) NOT NULL,
    price numeric(10,2) NOT NULL,
    active boolean DEFAULT true NOT NULL,
    seq_no integer NOT NULL
);


ALTER TABLE public.item OWNER TO postgres;

--
-- Name: COLUMN item.code; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public.item.code IS 'Item code';


--
-- Name: COLUMN item.price; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public.item.price IS 'Unit price';


--
-- Name: item_active; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.item_active AS
 SELECT item_id,
    code
   FROM public.item
  WHERE active;


ALTER VIEW public.item_active OWNER TO postgres;

--
-- Name: VIEW item_active; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON VIEW public.item_active IS 'Active items';


--
-- Name: item_note; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.item_note (
    note_id integer NOT NULL,
    code character varying(20) NOT NULL,
    item_id integer NOT NULL,
    body text NOT NULL,
    legacy_id integer
);


ALTER TABLE public.item_note OWNER TO postgres;

--
-- Name: item_old_view; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.item_old_view AS
 SELECT item_id
   FROM public.item;


ALTER VIEW public.item_old_view OWNER TO postgres;

--
-- Name: item_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.item_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.item_seq OWNER TO postgres;

--
-- Name: item_stats; Type: MATERIALIZED VIEW; Schema: public; Owner: postgres
--

CREATE MATERIALIZED VIEW public.item_stats AS
 SELECT count(*) AS n
   FROM public.item
  WITH NO DATA;


ALTER MATERIALIZED VIEW public.item_stats OWNER TO postgres;

--
-- Name: legacy; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.legacy (
    legacy_id integer NOT NULL,
    label text
);


ALTER TABLE public.legacy OWNER TO postgres;

--
-- Name: legacy_legacy_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.legacy_legacy_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.legacy_legacy_id_seq OWNER TO postgres;

--
-- Name: legacy_legacy_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.legacy_legacy_id_seq OWNED BY public.legacy.legacy_id;


--
-- Name: unused_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.unused_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.unused_seq OWNER TO postgres;

--
-- Name: legacy legacy_id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.legacy ALTER COLUMN legacy_id SET DEFAULT nextval('public.legacy_legacy_id_seq'::regclass);


--
-- Name: summary summary_pkey; Type: CONSTRAINT; Schema: old_rpt; Owner: postgres
--

ALTER TABLE ONLY old_rpt.summary
    ADD CONSTRAINT summary_pkey PRIMARY KEY (k);


--
-- Name: item item_code_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item
    ADD CONSTRAINT item_code_key UNIQUE (code);


--
-- Name: item_note item_note_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_pkey PRIMARY KEY (note_id);


--
-- Name: item item_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item
    ADD CONSTRAINT item_pkey PRIMARY KEY (item_id);


--
-- Name: legacy legacy_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.legacy
    ADD CONSTRAINT legacy_pkey PRIMARY KEY (legacy_id);


--
-- Name: item_gone_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX item_gone_idx ON public.item USING btree (seq_no);


--
-- Name: item_price_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX item_price_idx ON public.item USING btree (price);


--
-- Name: item item_touch; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER item_touch BEFORE UPDATE ON public.item FOR EACH ROW EXECUTE FUNCTION public.item_touch();


--
-- Name: item_note item_note_code_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_code_fkey FOREIGN KEY (code) REFERENCES public.item(code);


--
-- Name: item_note item_note_item_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_item_fkey FOREIGN KEY (item_id) REFERENCES public.item(item_id);


--
-- Name: item_note item_note_legacy_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_legacy_fkey FOREIGN KEY (legacy_id) REFERENCES public.legacy(legacy_id);


--
-- Name: item; Type: ROW SECURITY; Schema: public; Owner: postgres
--

ALTER TABLE public.item ENABLE ROW LEVEL SECURITY;

--
-- Name: item item_all; Type: POLICY; Schema: public; Owner: postgres
--

CREATE POLICY item_all ON public.item USING (true);


--
-- Name: TABLE item_active; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT ON TABLE public.item_active TO PUBLIC;


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


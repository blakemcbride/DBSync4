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
-- Name: rpt; Type: SCHEMA; Schema: -; Owner: postgres
--

CREATE SCHEMA rpt;


ALTER SCHEMA rpt OWNER TO postgres;

--
-- Name: citext; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS citext WITH SCHEMA public;


--
-- Name: EXTENSION citext; Type: COMMENT; Schema: -; Owner: 
--

COMMENT ON EXTENSION citext IS 'data type for case-insensitive character strings';


--
-- Name: item_kind; Type: TYPE; Schema: public; Owner: postgres
--

CREATE TYPE public.item_kind AS ENUM (
    'basic',
    'premium'
);


ALTER TYPE public.item_kind OWNER TO postgres;

--
-- Name: positive_int; Type: DOMAIN; Schema: public; Owner: postgres
--

CREATE DOMAIN public.positive_int AS integer
	CONSTRAINT positive_int_check CHECK ((VALUE > 0));


ALTER DOMAIN public.positive_int OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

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

COMMENT ON COLUMN public.item.code IS 'Item code (unique)';


--
-- Name: item_label(public.item); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.item_label(i public.item) RETURNS text
    LANGUAGE sql STABLE
    BEGIN ATOMIC
 SELECT ((((i).code)::text || ':'::text) || (i).item_id);
END;


ALTER FUNCTION public.item_label(i public.item) OWNER TO postgres;

--
-- Name: item_reset(); Type: PROCEDURE; Schema: public; Owner: postgres
--

CREATE PROCEDURE public.item_reset()
    LANGUAGE sql
    AS $$ UPDATE public.item SET seq_no = 0 $$;


ALTER PROCEDURE public.item_reset() OWNER TO postgres;

--
-- Name: item_total(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.item_total() RETURNS bigint
    LANGUAGE sql
    AS $$ SELECT count(*) FROM public.item $$;


ALTER FUNCTION public.item_total() OWNER TO postgres;

--
-- Name: item_touch(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.item_touch() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN NEW.seq_no := NEW.seq_no + 1; RETURN NEW; END; $$;


ALTER FUNCTION public.item_touch() OWNER TO postgres;

--
-- Name: event; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.event (
    event_id bigint NOT NULL,
    happened date NOT NULL,
    info text
)
PARTITION BY RANGE (happened);


ALTER TABLE public.event OWNER TO postgres;

--
-- Name: event_2026; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.event_2026 (
    event_id bigint CONSTRAINT event_event_id_not_null NOT NULL,
    happened date CONSTRAINT event_happened_not_null NOT NULL,
    info text
);


ALTER TABLE public.event_2026 OWNER TO postgres;

--
-- Name: item_active; Type: VIEW; Schema: public; Owner: postgres
--

CREATE VIEW public.item_active AS
 SELECT item_id,
    code,
    price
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
-- Name: TABLE item_note; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON TABLE public.item_note IS 'Notes about items';


--
-- Name: item_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.item_seq
    START WITH 1
    INCREMENT BY 10
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.item_seq OWNER TO postgres;

--
-- Name: item_stats; Type: MATERIALIZED VIEW; Schema: public; Owner: postgres
--

CREATE MATERIALIZED VIEW public.item_stats AS
 SELECT count(*) AS n,
    max(price) AS top
   FROM public.item
  WITH NO DATA;


ALTER MATERIALIZED VIEW public.item_stats OWNER TO postgres;

--
-- Name: item_tag; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.item_tag (
    tag public.citext NOT NULL,
    kind public.item_kind DEFAULT 'basic'::public.item_kind NOT NULL,
    weight public.positive_int
);


ALTER TABLE public.item_tag OWNER TO postgres;

--
-- Name: note_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.note_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.note_seq OWNER TO postgres;

--
-- Name: note_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.note_seq OWNED BY public.item_note.note_id;


--
-- Name: daily; Type: TABLE; Schema: rpt; Owner: postgres
--

CREATE TABLE rpt.daily (
    day date NOT NULL,
    total numeric
);


ALTER TABLE rpt.daily OWNER TO postgres;

--
-- Name: event_2026; Type: TABLE ATTACH; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.event ATTACH PARTITION public.event_2026 FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');


--
-- Name: item_note note_id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note ALTER COLUMN note_id SET DEFAULT nextval('public.note_seq'::regclass);


--
-- Name: item item_code_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item
    ADD CONSTRAINT item_code_key UNIQUE (code) WITH (fillfactor='90');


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
-- Name: item_tag item_tag_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_tag
    ADD CONSTRAINT item_tag_pkey PRIMARY KEY (tag);


--
-- Name: daily daily_pkey; Type: CONSTRAINT; Schema: rpt; Owner: postgres
--

ALTER TABLE ONLY rpt.daily
    ADD CONSTRAINT daily_pkey PRIMARY KEY (day);


--
-- Name: event_happened_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX event_happened_idx ON ONLY public.event USING btree (happened);


--
-- Name: event_2026_happened_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX event_2026_happened_idx ON public.event_2026 USING btree (happened);


--
-- Name: item_code_lower_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX item_code_lower_idx ON public.item USING btree (lower((code)::text)) WHERE active;


--
-- Name: item_price_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX item_price_idx ON public.item USING btree (price DESC);


--
-- Name: event_2026_happened_idx; Type: INDEX ATTACH; Schema: public; Owner: postgres
--

ALTER INDEX public.event_happened_idx ATTACH PARTITION public.event_2026_happened_idx;


--
-- Name: item item_touch; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER item_touch BEFORE INSERT OR UPDATE ON public.item FOR EACH ROW EXECUTE FUNCTION public.item_touch();


--
-- Name: item_note item_note_code_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_code_fkey FOREIGN KEY (code) REFERENCES public.item(code);


--
-- Name: item_note item_note_item_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.item_note
    ADD CONSTRAINT item_note_item_fkey FOREIGN KEY (item_id) REFERENCES public.item(item_id) ON DELETE CASCADE;


--
-- Name: item; Type: ROW SECURITY; Schema: public; Owner: postgres
--

ALTER TABLE public.item ENABLE ROW LEVEL SECURITY;

--
-- Name: item item_all; Type: POLICY; Schema: public; Owner: postgres
--

CREATE POLICY item_all ON public.item USING (active);


--
-- Name: TABLE item_active; Type: ACL; Schema: public; Owner: postgres
--

GRANT SELECT ON TABLE public.item_active TO PUBLIC;


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


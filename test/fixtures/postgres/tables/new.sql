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
-- Name: tier; Type: TYPE; Schema: public; Owner: postgres
--

CREATE TYPE public.tier AS ENUM (
    'basic',
    'gold'
);


ALTER TYPE public.tier OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: account; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.account (
    account_id integer NOT NULL,
    code character varying(30) NOT NULL COLLATE pg_catalog."C",
    label text COLLATE pg_catalog."C",
    balance numeric(14,2) DEFAULT 1 NOT NULL,
    status text DEFAULT 
CASE
    WHEN false THEN 'x'::text
    ELSE NULL::text
END NOT NULL,
    doubled integer GENERATED ALWAYS AS ((account_id * 4)) STORED,
    frozen integer,
    "Renamed Col" integer,
    opened date DEFAULT CURRENT_DATE NOT NULL,
    serial_no integer NOT NULL,
    ident bigint NOT NULL,
    tripled integer GENERATED ALWAYS AS ((account_id * 3)) STORED,
    tier public.tier,
    required text NOT NULL,
    CONSTRAINT account_balance_chk CHECK ((balance >= (1)::numeric)),
    CONSTRAINT account_code_chk CHECK (((code)::text <> ''::text))
);
ALTER TABLE ONLY public.account ALTER COLUMN label SET STATISTICS 300;


ALTER TABLE public.account OWNER TO postgres;

--
-- Name: COLUMN account."Renamed Col"; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON COLUMN public.account."Renamed Col" IS 'Renamed in new.sql';


--
-- Name: CONSTRAINT account_balance_chk ON account; Type: COMMENT; Schema: public; Owner: postgres
--

COMMENT ON CONSTRAINT account_balance_chk ON public.account IS 'Balance check';


--
-- Name: account_ident_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

ALTER TABLE public.account ALTER COLUMN ident ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.account_ident_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: account_serial_no_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.account_serial_no_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.account_serial_no_seq OWNER TO postgres;

--
-- Name: account_serial_no_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.account_serial_no_seq OWNED BY public.account.serial_no;


--
-- Name: base_item; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.base_item (
    id integer NOT NULL,
    name text,
    price integer
);


ALTER TABLE public.base_item OWNER TO postgres;

--
-- Name: event; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.event (
    event_id numeric(20,0) NOT NULL,
    happened date NOT NULL,
    info text DEFAULT ''::text NOT NULL,
    note text,
    CONSTRAINT event_id_chk CHECK ((event_id >= (0)::numeric))
)
PARTITION BY RANGE (happened);


ALTER TABLE public.event OWNER TO postgres;

--
-- Name: event_2026; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.event_2026 (
    event_id numeric(20,0) CONSTRAINT event_event_id_not_null NOT NULL,
    happened date CONSTRAINT event_happened_not_null NOT NULL,
    info text DEFAULT ''::text CONSTRAINT event_info_not_null NOT NULL,
    note text,
    CONSTRAINT event_id_chk CHECK ((event_id >= (0)::numeric))
);


ALTER TABLE public.event_2026 OWNER TO postgres;

--
-- Name: ledger; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.ledger (
    ledger_id integer NOT NULL,
    amount integer NOT NULL
);


ALTER TABLE public.ledger OWNER TO postgres;

--
-- Name: ledger_ledger_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

ALTER TABLE public.ledger ALTER COLUMN ledger_id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.ledger_ledger_id_seq
    START WITH 1
    INCREMENT BY 10
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: reordered; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.reordered (
    c date,
    a integer,
    b text
);


ALTER TABLE public.reordered OWNER TO postgres;

--
-- Name: special_item; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.special_item (
    extra text,
    more integer
)
INHERITS (public.base_item);


ALTER TABLE public.special_item OWNER TO postgres;

--
-- Name: event_2026; Type: TABLE ATTACH; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.event ATTACH PARTITION public.event_2026 FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');


--
-- Name: account serial_no; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.account ALTER COLUMN serial_no SET DEFAULT nextval('public.account_serial_no_seq'::regclass);


--
-- Name: account account_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.account
    ADD CONSTRAINT account_pkey PRIMARY KEY (account_id);


--
-- Name: account_doubled_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX account_doubled_idx ON public.account USING btree (doubled);


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


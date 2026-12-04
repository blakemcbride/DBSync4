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

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: customer; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.customer (
    customer_id integer NOT NULL,
    name character varying(40) NOT NULL,
    email character varying(80),
    status character(1) DEFAULT 'A'::bpchar NOT NULL,
    notes text,
    legacy_code character(4),
    CONSTRAINT customer_status_chk CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar)))
);


ALTER TABLE public.customer OWNER TO postgres;

--
-- Name: invoice; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.invoice (
    invoice_id bigint NOT NULL,
    customer_id integer NOT NULL,
    amount integer DEFAULT 0 NOT NULL,
    issued date NOT NULL
);


ALTER TABLE public.invoice OWNER TO postgres;

--
-- Name: obsolete; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.obsolete (
    obsolete_id integer NOT NULL
);


ALTER TABLE public.obsolete OWNER TO postgres;

--
-- Name: customer customer_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.customer
    ADD CONSTRAINT customer_pkey PRIMARY KEY (customer_id);


--
-- Name: invoice invoice_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.invoice
    ADD CONSTRAINT invoice_pkey PRIMARY KEY (invoice_id);


--
-- Name: obsolete obsolete_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.obsolete
    ADD CONSTRAINT obsolete_pkey PRIMARY KEY (obsolete_id);


--
-- Name: customer_name_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX customer_name_idx ON public.customer USING btree (name);


--
-- Name: invoice_issued_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX invoice_issued_idx ON public.invoice USING btree (issued);


--
-- Name: invoice invoice_customer_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.invoice
    ADD CONSTRAINT invoice_customer_fkey FOREIGN KEY (customer_id) REFERENCES public.customer(customer_id);


--
-- PostgreSQL database dump complete
--

\unrestrict dbsync


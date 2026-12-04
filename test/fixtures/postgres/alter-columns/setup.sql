-- Base schema for the alter-columns case.  It uses only the column types the
-- original parser understands, so the case exercises the alter paths of the
-- diff rather than the parser.  test/make-fixtures.sh dumps it as old.sql.

CREATE TABLE public.customer (
	customer_id integer NOT NULL,
	name character varying(40) NOT NULL,
	email character varying(80),
	status character(1) DEFAULT 'A'::bpchar NOT NULL,
	notes text,
	legacy_code character(4),
	CONSTRAINT customer_status_chk CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar)))
);
ALTER TABLE ONLY public.customer ADD CONSTRAINT customer_pkey PRIMARY KEY (customer_id);
CREATE INDEX customer_name_idx ON public.customer USING btree (name);

CREATE TABLE public.invoice (
	invoice_id bigint NOT NULL,
	customer_id integer NOT NULL,
	amount integer DEFAULT 0 NOT NULL,
	issued date NOT NULL
);
ALTER TABLE ONLY public.invoice ADD CONSTRAINT invoice_pkey PRIMARY KEY (invoice_id);
ALTER TABLE ONLY public.invoice ADD CONSTRAINT invoice_customer_fkey FOREIGN KEY (customer_id) REFERENCES public.customer(customer_id);
CREATE INDEX invoice_issued_idx ON public.invoice USING btree (issued);

CREATE TABLE public.obsolete (
	obsolete_id integer NOT NULL
);
ALTER TABLE ONLY public.obsolete ADD CONSTRAINT obsolete_pkey PRIMARY KEY (obsolete_id);

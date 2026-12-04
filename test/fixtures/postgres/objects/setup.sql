-- Base schema for the objects case.  changes.sql adds, removes and changes
-- every kind of object except the columns of existing tables, so this case
-- tests milestone 2's whole-object diff.  test/make-fixtures.sh dumps this
-- schema as old.sql and the changed schema as new.sql.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA old_rpt;
CREATE TABLE old_rpt.summary (k text NOT NULL, v integer);
ALTER TABLE ONLY old_rpt.summary ADD CONSTRAINT summary_pkey PRIMARY KEY (k);

CREATE TABLE public.item (
	item_id integer NOT NULL,
	code character varying(20) NOT NULL,
	price numeric(10,2) NOT NULL,
	active boolean DEFAULT true NOT NULL,
	seq_no integer NOT NULL
);
ALTER TABLE ONLY public.item ADD CONSTRAINT item_pkey PRIMARY KEY (item_id);
ALTER TABLE ONLY public.item ADD CONSTRAINT item_code_key UNIQUE (code);
CREATE INDEX item_price_idx ON public.item USING btree (price);
CREATE INDEX item_gone_idx ON public.item USING btree (seq_no);
COMMENT ON COLUMN public.item.code IS 'Item code';
COMMENT ON COLUMN public.item.price IS 'Unit price';
ALTER TABLE public.item ENABLE ROW LEVEL SECURITY;
CREATE POLICY item_all ON public.item USING (true);

CREATE TABLE public.legacy (
	legacy_id serial NOT NULL,
	label text
);
ALTER TABLE ONLY public.legacy ADD CONSTRAINT legacy_pkey PRIMARY KEY (legacy_id);

CREATE TABLE public.item_note (
	note_id integer NOT NULL,
	code character varying(20) NOT NULL,
	item_id integer NOT NULL,
	body text NOT NULL,
	legacy_id integer
);
ALTER TABLE ONLY public.item_note ADD CONSTRAINT item_note_pkey PRIMARY KEY (note_id);
ALTER TABLE ONLY public.item_note ADD CONSTRAINT item_note_code_fkey FOREIGN KEY (code) REFERENCES public.item(code);
ALTER TABLE ONLY public.item_note ADD CONSTRAINT item_note_item_fkey FOREIGN KEY (item_id) REFERENCES public.item(item_id);
ALTER TABLE ONLY public.item_note ADD CONSTRAINT item_note_legacy_fkey FOREIGN KEY (legacy_id) REFERENCES public.legacy(legacy_id);

CREATE SEQUENCE public.item_seq;
CREATE SEQUENCE public.unused_seq;

CREATE FUNCTION public.item_total() RETURNS integer LANGUAGE sql
	AS $$ SELECT count(*)::integer FROM public.item $$;
CREATE FUNCTION public.item_touch() RETURNS trigger LANGUAGE plpgsql
	AS $$ BEGIN RETURN NEW; END; $$;
CREATE FUNCTION public.old_helper(a integer) RETURNS integer LANGUAGE sql IMMUTABLE
	AS $$ SELECT a + 1 $$;
CREATE TRIGGER item_touch BEFORE UPDATE ON public.item FOR EACH ROW EXECUTE FUNCTION public.item_touch();

CREATE VIEW public.item_active AS SELECT item_id, code FROM public.item WHERE active;
COMMENT ON VIEW public.item_active IS 'Active items';
GRANT SELECT ON public.item_active TO PUBLIC;
CREATE VIEW public.item_old_view AS SELECT item_id FROM public.item;
CREATE MATERIALIZED VIEW public.item_stats AS SELECT count(*) AS n FROM public.item WITH NO DATA;

-- Changes to every kind of object except the columns of existing tables.
-- Applied to setup.sql by test/make-fixtures.sh to produce new.sql.

-- Extensions and schemas: one of each added and removed.
CREATE EXTENSION IF NOT EXISTS citext;
DROP EXTENSION pg_trgm;
DROP TABLE old_rpt.summary;
DROP SCHEMA old_rpt;
CREATE SCHEMA rpt;
CREATE TABLE rpt.daily (day date PRIMARY KEY, total numeric);

-- New types, and a new table that uses them.
CREATE TYPE public.item_kind AS ENUM ('basic', 'premium');
CREATE DOMAIN public.positive_int AS integer CHECK (VALUE > 0);
CREATE TABLE public.item_tag (
	tag public.citext PRIMARY KEY,
	kind public.item_kind DEFAULT 'basic' NOT NULL,
	weight public.positive_int
);

-- Indexes: changed, removed, and added (an expression index with a WHERE clause).
DROP INDEX public.item_price_idx;
CREATE INDEX item_price_idx ON public.item USING btree (price DESC);
DROP INDEX public.item_gone_idx;
CREATE INDEX item_code_lower_idx ON public.item USING btree (lower((code)::text)) WHERE active;

-- A unique constraint that an unchanged foreign key depends on is changed, so
-- the foreign key must be dropped first and created again afterwards.
ALTER TABLE public.item_note DROP CONSTRAINT item_note_code_fkey;
ALTER TABLE public.item DROP CONSTRAINT item_code_key;
ALTER TABLE public.item ADD CONSTRAINT item_code_key UNIQUE (code) WITH (fillfactor='90');
ALTER TABLE public.item_note ADD CONSTRAINT item_note_code_fkey FOREIGN KEY (code) REFERENCES public.item(code);

-- A foreign key that gains ON DELETE CASCADE.
ALTER TABLE public.item_note DROP CONSTRAINT item_note_item_fkey;
ALTER TABLE public.item_note ADD CONSTRAINT item_note_item_fkey
	FOREIGN KEY (item_id) REFERENCES public.item(item_id) ON DELETE CASCADE;

-- A removed table that a kept table's foreign key referenced.  Its serial
-- sequence, default and primary key go with it.
ALTER TABLE public.item_note DROP CONSTRAINT item_note_legacy_fkey;
DROP TABLE public.legacy;

-- Sequences: changed, removed, and added as an owned default on an existing column.
ALTER SEQUENCE public.item_seq INCREMENT BY 10;
DROP SEQUENCE public.unused_seq;
CREATE SEQUENCE public.note_seq;
ALTER SEQUENCE public.note_seq OWNED BY public.item_note.note_id;
ALTER TABLE public.item_note ALTER COLUMN note_id SET DEFAULT nextval('public.note_seq');

-- Functions: a body change (used by a trigger), a result type change, a removed
-- function, a new function with a SQL-standard body, and a new procedure.
CREATE OR REPLACE FUNCTION public.item_touch() RETURNS trigger LANGUAGE plpgsql
	AS $$ BEGIN NEW.seq_no := NEW.seq_no + 1; RETURN NEW; END; $$;
DROP FUNCTION public.item_total();
CREATE FUNCTION public.item_total() RETURNS bigint LANGUAGE sql
	AS $$ SELECT count(*) FROM public.item $$;
DROP FUNCTION public.old_helper(integer);
CREATE FUNCTION public.item_label(i public.item) RETURNS text LANGUAGE sql STABLE
	BEGIN ATOMIC SELECT i.code || ':' || i.item_id; END;
CREATE PROCEDURE public.item_reset() LANGUAGE sql
	AS $$ UPDATE public.item SET seq_no = 0 $$;

-- A changed trigger.
DROP TRIGGER item_touch ON public.item;
CREATE TRIGGER item_touch BEFORE INSERT OR UPDATE ON public.item FOR EACH ROW EXECUTE FUNCTION public.item_touch();

-- Views: one changed (it keeps its comment and grant), one removed, and a
-- changed materialized view.
CREATE OR REPLACE VIEW public.item_active AS SELECT item_id, code, price FROM public.item WHERE active;
DROP VIEW public.item_old_view;
DROP MATERIALIZED VIEW public.item_stats;
CREATE MATERIALIZED VIEW public.item_stats AS SELECT count(*) AS n, max(price) AS top FROM public.item WITH NO DATA;

-- A changed policy.
DROP POLICY item_all ON public.item;
CREATE POLICY item_all ON public.item USING (active);

-- Comments: changed, removed and added.
COMMENT ON COLUMN public.item.code IS 'Item code (unique)';
COMMENT ON COLUMN public.item.price IS NULL;
COMMENT ON TABLE public.item_note IS 'Notes about items';

-- A new partitioned table with a partition and a partitioned index.
CREATE TABLE public.event (
	event_id bigint NOT NULL,
	happened date NOT NULL,
	info text
) PARTITION BY RANGE (happened);
CREATE TABLE public.event_2026 PARTITION OF public.event FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE INDEX event_happened_idx ON public.event USING btree (happened);

-- Base schema for the depends case.  changes.sql makes changes that PostgreSQL
-- refuses while other objects use what changes, and adds enum values that the
-- same patch then uses, so this case tests milestone 4.  test/make-fixtures.sh
-- dumps this schema as old.sql and the changed schema as new.sql.

CREATE TYPE public.mood AS ENUM ('ok', 'sad');

CREATE TABLE public.person (
	person_id integer NOT NULL,
	name character varying(20) NOT NULL,
	score integer DEFAULT 0 NOT NULL,
	mood public.mood
);
ALTER TABLE ONLY public.person ADD CONSTRAINT person_pkey PRIMARY KEY (person_id);
ALTER TABLE public.person ENABLE ROW LEVEL SECURITY;
CREATE POLICY person_named ON public.person USING (name <> '');

CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER person_name_trg BEFORE UPDATE OF name ON public.person
	FOR EACH ROW EXECUTE FUNCTION public.touch();

-- Views that use person.name, which changes type: the first directly, the
-- others through the first.  The first has a comment, a grant and an INSTEAD
-- OF trigger; the materialized view has an index.
CREATE VIEW public.person_names AS SELECT person_id, name FROM public.person;
COMMENT ON VIEW public.person_names IS 'Names';
GRANT SELECT ON public.person_names TO PUBLIC;
CREATE VIEW public.person_names_upper AS SELECT person_id, upper(name::text) AS uname FROM public.person_names;
CREATE MATERIALIZED VIEW public.name_counts AS
	SELECT name, count(*) AS n FROM public.person_names GROUP BY name WITH NO DATA;
CREATE INDEX name_counts_name_idx ON public.name_counts USING btree (name);
CREATE FUNCTION public.person_names_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;
CREATE TRIGGER person_names_ins INSTEAD OF INSERT ON public.person_names
	FOR EACH ROW EXECUTE FUNCTION public.person_names_ins();

-- A view of columns that do not change, which is left alone.
CREATE VIEW public.person_scores AS SELECT person_id, score FROM public.person;

-- A view that changes, and an unchanged view that uses it.
CREATE VIEW public.active_people AS SELECT person_id, name, score FROM public.person WHERE score > 0;
CREATE VIEW public.active_names AS SELECT person_id FROM public.active_people;

-- A function whose result type changes, used by a view and a column default.
CREATE FUNCTION public.calc(a integer) RETURNS integer LANGUAGE sql IMMUTABLE AS $$ SELECT a * 2 $$;
CREATE VIEW public.person_calc AS SELECT person_id, public.calc(score) AS c FROM public.person;
CREATE TABLE public.calc_log (id integer NOT NULL, v integer DEFAULT public.calc(1));

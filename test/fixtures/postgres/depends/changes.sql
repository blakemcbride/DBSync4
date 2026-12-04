-- Changes that PostgreSQL refuses while other objects use what changes.
-- Applied to setup.sql by test/make-fixtures.sh to produce new.sql.

-- New enum values, used below in a default and a CHECK constraint.
ALTER TYPE public.mood ADD VALUE 'happy' BEFORE 'ok';
ALTER TYPE public.mood ADD VALUE 'meh' AFTER 'ok';
ALTER TYPE public.mood ADD VALUE 'angry';
ALTER TABLE public.person ALTER COLUMN mood SET DEFAULT 'meh';
ALTER TABLE public.person ADD CONSTRAINT person_mood_chk CHECK (mood <> 'angry');

-- A column type change.  The views, policy and trigger that use the column
-- have to be dropped first and created again afterwards.
DROP MATERIALIZED VIEW public.name_counts;
DROP VIEW public.person_names_upper;
DROP VIEW public.active_names;
DROP VIEW public.active_people;
DROP VIEW public.person_names;
DROP POLICY person_named ON public.person;
DROP TRIGGER person_name_trg ON public.person;
ALTER TABLE public.person ALTER COLUMN name TYPE character varying(40);
CREATE VIEW public.person_names AS SELECT person_id, name FROM public.person;
COMMENT ON VIEW public.person_names IS 'Names';
GRANT SELECT ON public.person_names TO PUBLIC;
CREATE VIEW public.person_names_upper AS SELECT person_id, upper(name::text) AS uname FROM public.person_names;
CREATE MATERIALIZED VIEW public.name_counts AS
	SELECT name, count(*) AS n FROM public.person_names GROUP BY name WITH NO DATA;
CREATE INDEX name_counts_name_idx ON public.name_counts USING btree (name);
CREATE TRIGGER person_names_ins INSTEAD OF INSERT ON public.person_names
	FOR EACH ROW EXECUTE FUNCTION public.person_names_ins();
CREATE POLICY person_named ON public.person USING (name <> '');
CREATE TRIGGER person_name_trg BEFORE UPDATE OF name ON public.person
	FOR EACH ROW EXECUTE FUNCTION public.touch();

-- A changed view, and the unchanged view that uses it.
CREATE VIEW public.active_people AS SELECT person_id, name, score FROM public.person WHERE score > 10;
CREATE VIEW public.active_names AS SELECT person_id FROM public.active_people;

-- A function whose result type changes, used by a view and a column default.
DROP VIEW public.person_calc;
ALTER TABLE public.calc_log ALTER COLUMN v DROP DEFAULT;
DROP FUNCTION public.calc(integer);
CREATE FUNCTION public.calc(a integer) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT a * 2 $$;
CREATE VIEW public.person_calc AS SELECT person_id, public.calc(score) AS c FROM public.person;
ALTER TABLE public.calc_log ALTER COLUMN v SET DEFAULT public.calc(1);

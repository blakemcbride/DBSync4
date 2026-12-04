-- Changes to existing tables, columns, constraints and indexes.
-- Applied to setup.sql by test/make-fixtures.sh to produce new.sql.

-- Column changes: widen a type that an index uses, change nullability and
-- defaults, change an integer to bigint, drop a column.
ALTER TABLE public.customer ALTER COLUMN name TYPE character varying(80);
ALTER TABLE public.customer ALTER COLUMN email SET NOT NULL;
ALTER TABLE public.customer ALTER COLUMN status SET DEFAULT 'I'::bpchar;
ALTER TABLE public.customer DROP COLUMN legacy_code;
ALTER TABLE public.invoice ALTER COLUMN amount TYPE bigint;
ALTER TABLE public.invoice ALTER COLUMN amount DROP DEFAULT;
ALTER TABLE public.invoice ADD COLUMN paid_on date;

-- A CHECK constraint with a new condition under the same name.
ALTER TABLE public.customer DROP CONSTRAINT customer_status_chk;
ALTER TABLE public.customer ADD CONSTRAINT customer_status_chk
	CHECK (((status = 'A'::bpchar) OR (status = 'I'::bpchar) OR (status = 'D'::bpchar)));

-- A foreign key that gains ON DELETE CASCADE.
ALTER TABLE public.invoice DROP CONSTRAINT invoice_customer_fkey;
ALTER TABLE ONLY public.invoice ADD CONSTRAINT invoice_customer_fkey
	FOREIGN KEY (customer_id) REFERENCES public.customer(customer_id) ON DELETE CASCADE;

-- An index whose column becomes descending, and a new unique index.
DROP INDEX public.invoice_issued_idx;
CREATE INDEX invoice_issued_idx ON public.invoice USING btree (issued DESC);
CREATE UNIQUE INDEX customer_email_idx ON public.customer USING btree (email);

-- A table that is removed.
DROP TABLE public.obsolete;

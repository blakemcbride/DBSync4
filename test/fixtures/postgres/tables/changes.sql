-- Changes to the columns of existing tables.
-- Applied to setup.sql by test/make-fixtures.sh to produce new.sql.

CREATE TYPE public.tier AS ENUM ('basic', 'gold');

-- New columns: with a default, serial (a new sequence and a separate default),
-- identity, generated, of a new type, and NOT NULL without a default.
ALTER TABLE public.account ADD COLUMN opened date DEFAULT CURRENT_DATE NOT NULL;
ALTER TABLE public.account ADD COLUMN serial_no serial NOT NULL;
ALTER TABLE public.account ADD COLUMN ident bigint GENERATED ALWAYS AS IDENTITY;
ALTER TABLE public.account ADD COLUMN tripled integer GENERATED ALWAYS AS (account_id * 3) STORED;
ALTER TABLE public.account ADD COLUMN tier public.tier;
ALTER TABLE public.account ADD COLUMN required text NOT NULL;

-- Changed columns: type, collation, default (also with a type change),
-- nullability, a multi-line default, and generated expressions.
ALTER TABLE public.account ALTER COLUMN code TYPE character varying(30) COLLATE "C";
ALTER TABLE public.account ALTER COLUMN label TYPE text COLLATE "C";
ALTER TABLE public.account ALTER COLUMN label DROP NOT NULL;
ALTER TABLE public.account ALTER COLUMN balance DROP DEFAULT;
ALTER TABLE public.account ALTER COLUMN balance TYPE numeric(14,2);
ALTER TABLE public.account ALTER COLUMN balance SET DEFAULT 1;
ALTER TABLE public.account ALTER COLUMN status SET DEFAULT CASE WHEN false THEN 'x' ELSE NULL END;
ALTER TABLE public.account ALTER COLUMN status SET NOT NULL;
ALTER TABLE public.account ALTER COLUMN doubled SET EXPRESSION AS (account_id * 4);
ALTER TABLE public.account ALTER COLUMN frozen DROP EXPRESSION;
ALTER TABLE public.account ALTER COLUMN label SET STATISTICS 300;

-- Removed columns: one with a comment and a CHECK, one with a storage setting,
-- and a renamed one, which the diff sees as a drop and an add.
ALTER TABLE public.account DROP COLUMN old_flag;
ALTER TABLE public.account DROP COLUMN "user";
ALTER TABLE public.account RENAME COLUMN "Mixed Name" TO "Renamed Col";

-- CHECK constraints written inside the table: one changed, one new.
ALTER TABLE public.account DROP CONSTRAINT account_balance_chk;
ALTER TABLE public.account ADD CONSTRAINT account_balance_chk CHECK (balance >= 1);
COMMENT ON CONSTRAINT account_balance_chk ON public.account IS 'Balance check';
ALTER TABLE public.account ADD CONSTRAINT account_code_chk CHECK (code <> '');

-- Identity options.
ALTER TABLE public.ledger ALTER COLUMN ledger_id SET GENERATED ALWAYS;
ALTER TABLE public.ledger ALTER COLUMN ledger_id SET INCREMENT BY 10;

-- Column order only.
DROP TABLE public.reordered;
CREATE TABLE public.reordered (c date, a integer, b text);

-- The partitioned parent: new columns, a type change and a changed CHECK.
ALTER TABLE public.event ADD COLUMN info text DEFAULT '' NOT NULL;
ALTER TABLE public.event ADD COLUMN note text;
ALTER TABLE public.event ALTER COLUMN event_id TYPE numeric(20,0);
ALTER TABLE public.event DROP CONSTRAINT event_id_chk;
ALTER TABLE public.event ADD CONSTRAINT event_id_chk CHECK (event_id >= 0);

-- Inheritance: a column on the parent and one on the child.
ALTER TABLE public.base_item ADD COLUMN price integer;
ALTER TABLE public.special_item ADD COLUMN more integer;

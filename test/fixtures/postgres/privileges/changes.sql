-- Changes to privileges and owners.  Default privileges change first, so the
-- objects created below get the new defaults, as they do when the patch runs.

ALTER DEFAULT PRIVILEGES IN SCHEMA app REVOKE SELECT ON TABLES FROM dbsync_alice;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT INSERT ON TABLES TO dbsync_bob;
ALTER DEFAULT PRIVILEGES FOR ROLE dbsync_bob GRANT USAGE ON SEQUENCES TO dbsync_alice;

-- Changed privileges, on a table and its columns, a sequence, a function, a
-- type and a schema.
GRANT INSERT ON app.t TO dbsync_alice;
REVOKE UPDATE (b) ON app.t FROM dbsync_bob;
GRANT UPDATE (a) ON app.t TO dbsync_bob;
GRANT SELECT, UPDATE ON SEQUENCE app.s TO dbsync_alice;
REVOKE ALL ON SEQUENCE app.s2 FROM dbsync_bob;
GRANT EXECUTE ON FUNCTION app.f(integer) TO PUBLIC;
GRANT USAGE ON TYPE app.mood TO PUBLIC;
REVOKE ALL ON SCHEMA app FROM dbsync_alice;
GRANT CREATE ON SCHEMA app TO dbsync_bob;

-- A view that is re-created, because the type of a column it uses changes,
-- with other grants.
DROP VIEW app.v;
ALTER TABLE app.t ALTER COLUMN a TYPE varchar(20);
CREATE VIEW app.v AS SELECT id, a FROM app.t;
GRANT SELECT ON app.v TO dbsync_bob;

-- A removed table takes its grants with it.
DROP TABLE app.gone;

-- New objects: a table with another owner and a grant, a schema with another
-- owner, and a sequence in it.
CREATE TABLE app.fresh (id integer);
ALTER TABLE app.fresh OWNER TO dbsync_bob;
GRANT SELECT ON app.fresh TO dbsync_alice;
CREATE SCHEMA extra AUTHORIZATION dbsync_alice;
CREATE SEQUENCE extra.seq;

-- Changed owners.
ALTER TABLE app.owned OWNER TO dbsync_bob;
ALTER FUNCTION app.g() OWNER TO dbsync_alice;

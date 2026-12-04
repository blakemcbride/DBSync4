-- Objects with privileges, default privileges and owners, for --privileges and
-- --owners.  roles.sql creates the roles.

CREATE SCHEMA app;
CREATE TABLE app.t (id integer PRIMARY KEY, a text, b text);
CREATE VIEW app.v AS SELECT id, a FROM app.t;
CREATE SEQUENCE app.s;
CREATE SEQUENCE app.s2;
CREATE FUNCTION app.f(x integer) RETURNS integer LANGUAGE sql AS 'SELECT x + 1';
CREATE FUNCTION app.g() RETURNS integer LANGUAGE sql AS 'SELECT 1';
CREATE TABLE app.gone (id integer);
CREATE TABLE app.owned (id integer);
CREATE TYPE app.mood AS ENUM ('sad', 'happy');

GRANT USAGE ON SCHEMA app TO dbsync_alice;
GRANT SELECT ON app.t TO dbsync_alice;
GRANT SELECT (a), UPDATE (b) ON app.t TO dbsync_bob;
GRANT SELECT ON app.v TO dbsync_alice WITH GRANT OPTION;
GRANT USAGE ON SEQUENCE app.s TO dbsync_bob;
GRANT USAGE ON SEQUENCE app.s2 TO dbsync_bob;
REVOKE EXECUTE ON FUNCTION app.f(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION app.f(integer) TO dbsync_alice;
GRANT SELECT ON app.gone TO dbsync_bob;
REVOKE USAGE ON TYPE app.mood FROM PUBLIC;
ALTER TABLE app.owned OWNER TO dbsync_alice;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO dbsync_alice;

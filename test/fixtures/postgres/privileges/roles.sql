-- Roles the privileges case uses.  Roles belong to the cluster, not to a dump,
-- so the test scripts create them before loading the case's dumps.
CREATE ROLE dbsync_alice;
CREATE ROLE dbsync_bob;

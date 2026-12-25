CREATE TABLE scopes (
    scope TEXT PRIMARY KEY,
    seq INTEGER NOT NULL
);
INSERT INTO scopes SELECT DISTINCT scope, 1 FROM facts;
ALTER TABLE facts ADD COLUMN changed INTEGER NOT NULL DEFAULT 1;
ALTER TABLE facts ADD COLUMN updated INTEGER NOT NULL DEFAULT 0;
ALTER TABLE facts ADD COLUMN vector BLOB;
ALTER TABLE facts ADD COLUMN model TEXT NOT NULL DEFAULT '';
CREATE INDEX facts_changed ON facts (scope, changed);
ALTER TABLE events ADD COLUMN created INTEGER NOT NULL DEFAULT 0;
CREATE INDEX events_name ON events (scope, name);
CREATE TABLE revisions (
    scope TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    data BLOB NOT NULL,
    updated INTEGER NOT NULL,
    PRIMARY KEY (scope, name, version)
);
INSERT INTO revisions SELECT scope, name, version, data, 0 FROM facts WHERE data IS NOT NULL;
-- amber v0.3.0 can open this database. Its Forget would leave the revisions
-- and tell no other process, so it must fail, as its other writes do.
CREATE TRIGGER facts_changed_only BEFORE UPDATE OF data ON facts WHEN NEW.changed = OLD.changed
BEGIN
    SELECT RAISE(ABORT, 'this database needs amber v0.4.0 or later');
END;

-- Scopes get a number, which the other tables hold instead of a hash of 70
-- bytes. The tables get the names that New uses, so that earlier versions of
-- amber fail to open the database instead of misreading it.
CREATE TABLE amber_scopes (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    seq INTEGER NOT NULL,
    cleared INTEGER NOT NULL DEFAULT 0
);
INSERT INTO amber_scopes (name, seq) SELECT scope, seq FROM scopes;
CREATE TABLE amber_facts (
    scope INTEGER NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    data BLOB,
    changed INTEGER NOT NULL,
    updated INTEGER NOT NULL,
    expires INTEGER NOT NULL DEFAULT 0,
    vector BLOB,
    PRIMARY KEY (scope, name)
);
INSERT INTO amber_facts (scope, name, version, data, changed, updated, expires)
SELECT s.id, f.name, f.version, f.data, f.changed, f.updated,
    CASE WHEN json_valid(CAST(f.data AS TEXT)) THEN
        max(0, COALESCE(unixepoch(json_extract(CAST(f.data AS TEXT), '$.Expires')), 0)) * 1000000
    ELSE 0 END
FROM facts f JOIN amber_scopes s ON s.name = f.scope;
CREATE INDEX amber_facts_changed ON amber_facts (scope, changed);
CREATE INDEX amber_facts_expires ON amber_facts (expires) WHERE expires > 0;
-- source is a digest of the source, or the source itself in rows from before.
CREATE TABLE amber_events (
    scope INTEGER NOT NULL,
    source BLOB NOT NULL,
    name TEXT NOT NULL,
    digest BLOB NOT NULL,
    version INTEGER NOT NULL,
    candidate BLOB,
    created INTEGER NOT NULL,
    PRIMARY KEY (scope, source)
) WITHOUT ROWID;
INSERT INTO amber_events
SELECT s.id, CAST(e.source AS BLOB), e.name, e.digest, e.version, e.candidate, e.created
FROM events e JOIN amber_scopes s ON s.name = e.scope;
CREATE INDEX amber_events_open ON amber_events (scope, name) WHERE candidate IS NOT NULL OR version < 0;
-- Only the versions before the current one.
CREATE TABLE amber_revisions (
    scope INTEGER NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    data BLOB NOT NULL,
    updated INTEGER NOT NULL,
    PRIMARY KEY (scope, name, version)
);
INSERT INTO amber_revisions
SELECT s.id, r.name, r.version, r.data, r.updated
FROM revisions r JOIN amber_scopes s ON s.name = r.scope JOIN facts f ON f.scope = r.scope AND f.name = r.name
WHERE r.version < f.version;
DROP TABLE facts;
DROP TABLE events;
DROP TABLE revisions;
DROP TABLE scopes;

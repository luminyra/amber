CREATE TABLE facts (
    scope TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    data BLOB,
    PRIMARY KEY (scope, name)
);
CREATE TABLE events (
    scope TEXT NOT NULL,
    source TEXT NOT NULL,
    name TEXT NOT NULL,
    digest BLOB NOT NULL,
    version INTEGER NOT NULL,
    candidate BLOB,
    PRIMARY KEY (scope, source)
);

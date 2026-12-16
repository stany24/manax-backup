-- The mirrored files. `save_point` is -1 for the main server's data folder: NULL would not be unique.
CREATE TABLE files (
    save_point BIGINT NOT NULL,
    path TEXT NOT NULL,
    size BIGINT NOT NULL,
    modified TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (save_point, path)
);
-- `taken` has a fixed width, so that it sorts as text.
CREATE TABLE snapshots (
    taken TEXT NOT NULL PRIMARY KEY,
    size BIGINT NOT NULL,
    sha256 TEXT NOT NULL
);
CREATE TABLE retention (
    id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    days BIGINT NOT NULL
);

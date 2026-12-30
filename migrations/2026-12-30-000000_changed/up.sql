-- When each file was put in place, or its content last changed, by the main server's clock: NULL when it did not tell.
ALTER TABLE files ADD COLUMN changed TEXT;
-- The same of what is in `deleted`, by the date that names it there, of fixed width.
CREATE TABLE deleted (
    moved TEXT NOT NULL PRIMARY KEY,
    changed TEXT NOT NULL
);

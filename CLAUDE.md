# manax-backup

The backup server: keeps a plain mirror of the main server's data and save points
([ADR 0001](../docs/adr/0001-backup-server-is-a-separate-program.md)). The protocol is the library's `backup` module;
change it there.

## Run

`MANAX_BACKUP_DIR` (default `data`) holds everything; `MANAX_BACKUP_LISTEN` defaults to `0.0.0.0:8443`. Docker:
`docker compose up`. The first start prints the key and the certificate fingerprint to the console, never to the log
files; the key stays in the `key` file of the storage folder.

## Layout

- [src/server.rs](src/server.rs): TLS listener (no plain HTTP), own accept loop with timeouts and a connection limit.
- [src/routes.rs](src/routes.rs): the protocol; key then version checked before any route. `routes/upload.rs` receives,
  `routes/download.rs` sends back with `Range`.
- [src/store.rs](src/store.rs): the storage folder (`files/data`, `files/{save point id}`, `deleted`, `snapshots`,
  `partial`), its SQLite index `backup.db` (diesel, `migrations/`) and the purge, run hourly by `main.rs`.
- [src/identity.rs](src/identity.rs): key and self-signed certificate.

## Rules

- A file is replaced only by verified content: received into `partial/{sha256}`, hashed, then renamed.
- Every name from the network passes `store::is_allowed` before it becomes a path.
- A deleted or replaced file moves to `deleted/{when}/{data or save point id}/{path}`, out of the index; `{when}` names
  one file. Its modified date is the main server's.
- The purge keeps deleted files for the retention (30 days until the main server gives one), every snapshot for 24 hours,
  then the last of each UTC day until the retention. The newest snapshot is always kept. The main server is to take one
  hourly (manax-server#39).
- Not yet: no restore or export (#3). Abandoned partial sends are never purged.

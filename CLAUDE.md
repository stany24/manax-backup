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
- [src/store.rs](src/store.rs): the storage folder (`files/data`, `files/{save point id}`, `snapshots`, `partial`) and
  its SQLite index `backup.db` (diesel, `migrations/`).
- [src/identity.rs](src/identity.rs): key and self-signed certificate.

## Rules

- A file is replaced only by verified content: received into `partial/{sha256}`, hashed, then renamed.
- Every name from the network passes `store::is_allowed` before it becomes a path.
- Not yet: deleted and replaced files are lost (#2), no restore or export (#3). Abandoned partial sends are never
  purged.

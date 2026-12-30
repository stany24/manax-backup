# manax-backup

The backup server: keeps a plain mirror of the main server's data and save points, and restores them
([ADR 0001](../docs/adr/0001-backup-server-is-a-separate-program.md)). The protocol is the library's `backup` module;
change it there.

## Run

`MANAX_BACKUP_DIR` (default `data`) holds everything; `MANAX_BACKUP_LISTEN` defaults to `0.0.0.0:8443`. Docker:
`docker compose up`. The first start prints the key and the certificate fingerprint to the console, never to the log
files; the key stays in the `key` file of the storage folder.

Third-party licenses: [THIRD-PARTY-LICENSES](THIRD-PARTY-LICENSES), in the image at `/usr/share/doc/manax-backup/`,
written by [licenses.sh](licenses.sh) (`cargo-about`, [about.toml](about.toml), [about.hbs](about.hbs)). Run it after a
dependency change: [tests/licenses.rs](tests/licenses.rs) fails on a crate listed that `Cargo.lock` no longer holds.

## Restore

`manax-backup restore --address HOST:PORT --fingerprint HEX --data FOLDER [--map OLD=NEW]... [--at DATE]` on the new
main server machine (key from `MANAX_BACKUP_KEY`, else the input); `manax-backup export --data FOLDER [--map ..] [--at
..]` on the backup machine, from `MANAX_BACKUP_DIR`. The image builds take `library` and `server` build contexts.

## Layout

- [src/server.rs](src/server.rs): TLS listener (no plain HTTP), own accept loop with timeouts and a connection limit.
- [src/routes.rs](src/routes.rs): the protocol; key then version checked before any route. `routes/upload.rs` receives,
  `routes/download.rs` sends back with `Range`.
- [src/store.rs](src/store.rs): the storage folder (`files/data`, `files/{save point id}`, `deleted`, `snapshots`,
  `partial`), its SQLite index `backup.db` (diesel, `migrations/`) and the purge, run hourly by `main.rs`.
- [src/identity.rs](src/identity.rs): key and self-signed certificate.
- [src/cli.rs](src/cli.rs): the commands. [src/restore.rs](src/restore.rs): restore and export, one code path over two
  sources, [src/client.rs](src/client.rs) (the restore's calls over the library's `backup::client` connection) or the store.
- Tests: [tests/restore.rs](tests/restore.rs) runs `manax-server` (a dev-dependency) before and after;
  [tests/cli.rs](tests/cli.rs) runs the program itself; [tests/end_to_end.rs](tests/end_to_end.rs) (Linux only) copies and
  restores libraries generated from fixed seeds.

## Rules

- A file is replaced only by verified content: received into `partial/{sha256}`, hashed, then renamed.
- Every name from the network passes `store::is_allowed` before it becomes a path.
- A deleted or replaced file moves to `deleted/{when}/{data or save point id}/{path}`, out of the index; `{when}` names
  one file. Its modified date is the main server's.
- The purge keeps deleted files for the retention (30 days until the main server gives one), every snapshot for 24 hours,
  then the last of each UTC day until the retention. The newest snapshot is always kept. The main server takes one hourly.
- A snapshot is restored with each file as it was then: among the version held and those deleted since (an hour of clock
  skew allowed), the last put there by then, by the main server's `changed` date (`ctime`; kept in the index, also of
  what is deleted). Without it (Windows, an older main server or copy, a date not after that of the version before): the
  oldest, or a later one whose modified date is after that of the one before and not after the snapshot. Of a file and a
  folder of one name, one is restored. A file that came after the snapshot is restored too.
- A restore never overwrites: it refuses a data folder with a database, and any file in place that differs (size or
  date) from the backup's. Identical ones are left, half received ones completed (`.{sha256}.manax-restore`), and
  `manax.db` is named last, so it is run again after a stop. Free space is checked before the files (Unix only).
- Of the main server's layout the restore knows `manax.db` and `save_points (id, path)`, whose paths it rewrites.
- Abandoned partial sends are never purged.

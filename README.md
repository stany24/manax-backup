# Manax backup server

Manax is a self-hosted server for your comics and manga collection. This is its backup server: a separate program,
best run on another machine, that keeps a copy of a [Manax server](https://git.stan-gouvernon.ch/Stany24/manax-server)'s
data and save points (the folders holding the series files), and restores them.

> [!NOTE]
> Manax is in beta. It is used day to day, but formats may still change between releases. Test a restore now and then.

**New to Manax?** Set up the [server](https://git.stan-gouvernon.ch/Stany24/manax-server) first: its README is the
starting point.

| Repository | What it is |
| --- | --- |
| [manax-server](https://git.stan-gouvernon.ch/Stany24/manax-server) | The server: an HTTP API on SQLite. Start here. |
| [manax-client](https://git.stan-gouvernon.ch/Stany24/manax-client) | The desktop client for Linux, Windows and macOS. |
| [manax-backup](https://git.stan-gouvernon.ch/Stany24/manax-backup) | The backup server (this repository). |
| [manax-library](https://git.stan-gouvernon.ch/Stany24/manax-library) | The code they share: the API's data types and its client, for developers. |

## How it works

The main server pushes to the backup server; the backup server never connects to it, so it must be reachable from the
main server. One backup server serves one main server.

- Every hour, a snapshot of the database. As they change, the settings and the series files of every save point.
- The copy is plain files: readable without Manax, but **not encrypted**. Protect the machine and its disk.
- A file deleted or replaced on the main server is kept for the retention period: 30 days, or the days to keep
  deleted files set in the client.
- Every snapshot is kept for 24 hours, then the last one of each day until the retention period; the newest is always
  kept.
- A save point that disappears, such as an unplugged disk, is reported and skipped, never mirrored as empty.
- The connection uses TLS with a self-signed certificate, trusted by its fingerprint, and the main server
  authenticates with a key.
- When the backup server cannot be reached, the main server tries again every few minutes and catches up once it is
  back. The owner sees a notice in the client when it has been unreachable for 24 hours, or when a save point is
  skipped.

Plan for the size of the main server's data folder and save points, plus the deleted files and daily database
snapshots kept for the retention period.

## Running with Docker

The image is published for x86_64 and ARM64 as `git.stan-gouvernon.ch/stany24/manax-backup`, tagged with each
release's version (see the [releases](https://git.stan-gouvernon.ch/Stany24/manax-backup/releases) for the latest one
and its notes) and `latest`. Use the same release as your server. Put this in a `compose.yaml`:

```yaml
services:
  manax-backup:
    image: git.stan-gouvernon.ch/stany24/manax-backup:0.2.0
    ports:
      - "8443:8443"
    stop_grace_period: 40s
    volumes:
      - manax-backup:/backup

volumes:
  manax-backup:
```

Then start it beside that file, and read its log:

```sh
docker compose up -d
docker compose logs manax-backup
```

The backup server listens on port 8443 and keeps everything in the `manax-backup` volume. Its first start prints its
**key** and its **certificate fingerprint** to the console. Then, in the Manax client, signed in as the owner, open
Server settings › Backup and enter the backup server's address (`host:8443`), the key and the fingerprint. The tab then
shows how the copy is going.

- The key is in the `key` file of the storage folder. Anyone who has it can send files to the backup server and read
  them back.
- The fingerprint is written to the log at every start (`docker compose logs manax-backup`).
- For a new key, delete the `key` file; for a new certificate, delete `cert.pem` and `key.pem`. Restart, then enter
  the new values in the client.

### Building the image

To build the image yourself instead: it builds against the shared library and needs the server's repository too (Cargo
reads its manifest, as the tests run the server; nothing of it is built), so clone the three side by side, at the same
release tag. The `compose.yaml` of this repository builds it:

```sh
VERSION=v0.2.0
git clone --branch $VERSION https://git.stan-gouvernon.ch/Stany24/manax-library.git
git clone --branch $VERSION https://git.stan-gouvernon.ch/Stany24/manax-server.git
git clone --branch $VERSION https://git.stan-gouvernon.ch/Stany24/manax-backup.git
cd manax-backup
docker compose up -d --build
```

## Running without Docker

Each [release](https://git.stan-gouvernon.ch/Stany24/manax-backup/releases) has the `manax-backup` program for
Linux, x86_64 and ARM64. It needs glibc 2.38 or newer (Debian 13, Ubuntu 24.04 or later)
and SQLite (`libsqlite3-0` on Debian and Ubuntu). On older systems, use Docker. Its settings are under
[Configuration](#configuration).

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `MANAX_BACKUP_DIR` | `data` (`/backup` in the image) | The copy, its index, the key, the certificate and the logs. |
| `MANAX_BACKUP_LISTEN` | `0.0.0.0:8443` | Address and port to listen on. |

## Restoring

A restore makes a new data folder for the main server, with its database, settings, users and passwords, reads and
everything else, and puts the series files back in the save points. Restore before starting the new main server.

From a running backup server, on any machine that can reach it:

```sh
manax-backup restore --address backup-host:8443 --fingerprint <fingerprint> --data /path/to/new/data
```

On the backup machine itself, from its storage folder (`MANAX_BACKUP_DIR`), with no network:

```sh
manax-backup export --data /path/to/new/data
```

- `--data` is the data folder of the main server to create (its `MANAX_DATA_DIR`); it must not hold a database.
- `--map OLD=NEW` puts the save point that was at `OLD` in `NEW` instead; repeat it for each one that moves. Without
  it, save points go back to their old paths.
- `--at 2026-12-16T10:00:00Z` restores the last snapshot taken by then instead of the newest, with the files as they
  were at that time.

`restore` reads the key from `MANAX_BACKUP_KEY`, else asks for it. A restore never overwrites a file that differs from
the copy; stopped halfway, it can be run again and goes on where it was.

### With Docker

The image holds the `manax-backup` program, so run it through `docker compose run` beside your `compose.yaml`, with
the folders to fill bind mounted and writable by uid 1654:

```sh
docker compose run --rm -v /path/to/new/data:/restore manax-backup export --data /restore
```

The main server's save point paths are paths inside its container: map them to where you mount them (`--map
/media/save-point=/restore-save-point` with that folder mounted too). Then give the restored folder to the new main
server, by bind mounting it at `/data` in its `compose.yaml` in place of the `manax-data` volume.

### After a restore

The backup settings are not part of the copy: enter the address, key and fingerprint again in the client. The backup
server then mirrors the restored server, keeping the files it replaces for the retention period.

## Building from source

You need a recent stable Rust toolchain and SQLite's development files (`libsqlite3-dev` on Debian and Ubuntu), with
`manax-library` and `manax-server` cloned beside this repository:

```sh
cargo build --release
./target/release/manax-backup help
```

## Contributing

Bug reports, ideas and pull requests are welcome on the GitHub mirror of the repository they concern:
[server](https://github.com/stany24/manax-server/issues), [client](https://github.com/stany24/manax-client/issues),
[backup](https://github.com/stany24/manax-backup/issues) or
[library](https://github.com/stany24/manax-library/issues). Pull requests are merged by hand into the main repository,
which the mirror follows.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
The licenses of the third-party software built into the backup server are in
[THIRD-PARTY-LICENSES](THIRD-PARTY-LICENSES).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you,
as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

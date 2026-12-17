//! The command line: serving, without a command, or `restore` and `export`.

use std::path::PathBuf;

use manax_library::chrono::{DateTime, Utc};
use manax_library::dto::date;

use crate::restore::Options;

pub const USAGE: &str = "usage:
  manax-backup
      serve: keep the copy the main server sends
  manax-backup restore --address HOST:PORT --fingerprint HEX --data FOLDER [--map OLD=NEW]... [--at DATE]
      restore from a running backup server; the key is read from MANAX_BACKUP_KEY, else from the input
  manax-backup export --data FOLDER [--map OLD=NEW]... [--at DATE]
      restore from the storage folder of this machine (MANAX_BACKUP_DIR)

--data   the data folder of the main server to make; it must hold no database
--map    put the save point that was at OLD in NEW instead
--at     restore the last database taken by then (2026-12-16T10:00:00Z); the newest without it";

#[derive(Debug)]
pub enum Command {
    Serve,
    Help,
    Restore {
        address: String,
        fingerprint: String,
        options: Options,
    },
    Export {
        options: Options,
    },
}

pub fn parse(arguments: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let mut arguments = arguments.into_iter();
    let restoring = match arguments.next().as_deref() {
        None => return Ok(Command::Serve),
        Some("help" | "--help" | "-h") => return Ok(Command::Help),
        Some("restore") => true,
        Some("export") => false,
        Some(other) => return Err(format!("unknown command: {other}")),
    };
    let (mut address, mut fingerprint, mut data) = (None, None, None);
    let (mut maps, mut at) = (Vec::new(), None::<DateTime<Utc>>);
    while let Some(option) = arguments.next() {
        let value = arguments.next().ok_or_else(|| format!("{option} needs a value"))?;
        match option.as_str() {
            "--address" if restoring => address = Some(value),
            "--fingerprint" if restoring => fingerprint = Some(value),
            "--data" => data = Some(PathBuf::from(value)),
            "--map" => {
                let (old, new) = value.split_once('=').ok_or("--map is OLD=NEW")?;
                maps.push((PathBuf::from(old), PathBuf::from(new)));
            }
            "--at" => at = Some(date::parse(&value).map_err(|error| format!("--at {value}: {error}"))?),
            other => return Err(format!("unknown option: {other}")),
        }
    }
    let options = Options {
        data: data.ok_or("--data is needed")?,
        maps,
        at,
    };
    if !restoring {
        return Ok(Command::Export { options });
    }
    Ok(Command::Restore {
        address: address.ok_or("--address is needed")?,
        fingerprint: fingerprint.ok_or("--fingerprint is needed")?,
        options,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(line: &str) -> Result<Command, String> {
        parse(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn commands_and_their_options() {
        assert!(matches!(parsed(""), Ok(Command::Serve)));
        let line = "restore --address nas:8443 --fingerprint ab --data /d --map /a=/b --map /c=/e \
                    --at 2026-12-16T10:00:00Z";
        let Ok(Command::Restore {
            address,
            fingerprint,
            options,
        }) = parsed(line)
        else {
            panic!("not a restore");
        };
        assert_eq!((address.as_str(), fingerprint.as_str()), ("nas:8443", "ab"));
        assert_eq!(options.data, PathBuf::from("/d"));
        assert_eq!(options.maps.len(), 2);
        assert!(options.at.is_some());
        assert!(matches!(parsed("export --data d"), Ok(Command::Export { .. })));
        for refused in [
            "restore --data d",
            "export",
            "export --data d --map /a",
            "export --data d --address a:1",
            "export --data d --at yesterday",
            "export --data",
            "delete",
        ] {
            assert!(parsed(refused).is_err(), "{refused}");
        }
    }
}

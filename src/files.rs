//! Small files that must survive a crash halfway through writing.

use std::fs::{self, File, TryLockError};
use std::path::Path;

use anyhow::{Context, Result};
use serde::{Serialize, de::DeserializeOwned};

/// Reads a JSON file, or nothing when it does not exist.
pub fn read<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("could not read {}", path.display())),
    };
    let value =
        serde_json::from_str(&text).with_context(|| format!("{} is damaged; fix or delete it", path.display()))?;
    Ok(Some(value))
}

/// Keeps other runs of the program away from the folder until it is dropped, or this one ends.
pub struct Lock(#[allow(dead_code)] File);

/// Waits for another run to finish, and says so with `waiting`.
pub fn lock(folder: &Path, waiting: impl FnOnce()) -> Result<Lock> {
    let path = folder.join("lock");
    let take = || -> Result<File> {
        fs::create_dir_all(folder)?;
        let file = File::options().read(true).write(true).create(true).truncate(false).open(&path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                waiting();
                file.lock()?;
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        Ok(file)
    };
    take().map(Lock).with_context(|| format!("could not use the folder {}", folder.display()))
}

/// Replaces a file in one step, so there is always a whole one.
pub fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let save = || -> Result<()> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let part = path.with_extension("tmp");
        fs::write(&part, serde_json::to_string_pretty(value)?)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&part, fs::Permissions::from_mode(0o600))?;
        }
        fs::rename(&part, path)?;
        Ok(())
    };
    save().with_context(|| format!("could not save {}", path.display()))
}

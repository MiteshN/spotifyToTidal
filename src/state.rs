//! What is remembered between runs: which song is which, and what was put where.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::files;
use crate::matching::{Matcher, Song};

/// A song Tidal lacks is looked for again after this many seconds.
const AGAIN_AFTER: u64 = 7 * 24 * 3600;

#[derive(Default, Serialize, Deserialize)]
pub struct State {
    /// By Spotify playlist id.
    #[serde(default)]
    pub playlists: BTreeMap<String, Playlist>,
    /// By Spotify song id.
    #[serde(default)]
    pub songs: BTreeMap<String, Found>,
    #[serde(default)]
    pub matcher: Matcher,
    /// When every playlist was last gone through, changed or not. Seconds since 1970.
    #[serde(default)]
    pub full_at: u64,
    /// When Tidal was last asked whether it still has the songs. Seconds since 1970.
    #[serde(default)]
    pub alive_at: u64,
    /// Tidal ids of songs it has deleted.
    #[serde(default)]
    pub dead: BTreeSet<String>,
    #[serde(skip)]
    file: PathBuf,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Playlist {
    pub name: String,
    pub tidal_id: Option<String>,
    /// The Spotify songs in it at the last sync, in order.
    #[serde(default)]
    pub songs: Vec<String>,
    /// What each Spotify song is in the Tidal playlist. Only these are ever removed there. One that is gone
    /// from Tidal was taken out by hand, and is not added again.
    #[serde(default)]
    pub placed: BTreeMap<String, Placed>,
    /// Songs that were in it before under another Tidal id, as another release of the same recording.
    #[serde(default)]
    pub same: BTreeMap<String, String>,
    /// Spotify's mark for the contents that were last synced, and the name.
    #[serde(default)]
    pub seen: Option<String>,
    /// How often in a row the result was not as it should be.
    #[serde(default)]
    pub tries: u32,
    /// The name the Tidal playlist had after the last sync.
    #[serde(default)]
    pub tidal_name: Option<String>,
    /// How many entries Spotify said nothing about.
    #[serde(default)]
    pub unreadable: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Placed {
    pub track: String,
    /// More than one when the playlist repeats the song.
    pub times: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Answer {
    Sure,
    /// Picked by the user.
    Chosen,
    /// Found, but the user should look first.
    Check,
    Missing,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Found {
    pub song: Brief,
    pub answer: Answer,
    pub tidal: Option<Brief>,
    #[serde(default)]
    pub reason: String,
    /// Seconds since 1970.
    pub checked: u64,
    /// Tidal ids the user said are not this song.
    #[serde(default)]
    pub rejected: BTreeSet<String>,
}

/// Enough of a song to show it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Brief {
    pub id: String,
    pub title: String,
    pub artists: Vec<String>,
    pub album: String,
    pub seconds: Option<u64>,
}

impl From<&Song> for Brief {
    fn from(s: &Song) -> Self {
        Brief {
            id: s.id.clone(),
            title: s.title.clone(),
            artists: s.artists.clone(),
            album: s.album.clone(),
            seconds: s.duration_ms.map(|d| (d + 500) / 1000),
        }
    }
}

impl std::fmt::Display for Brief {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{} - {}", self.artists.join(", "), self.title)
    }
}

impl Brief {
    /// With album and length, for telling two apart.
    pub fn in_full(&self) -> String {
        let mut text = self.to_string();
        if !self.album.is_empty() {
            text += &format!("  [{}]", self.album);
        }
        if let Some(s) = self.seconds {
            text += &format!("  {}:{:02}", s / 60, s % 60);
        }
        text
    }
}

pub fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs())
}

/// "2026-12-21 18:30 UTC"
pub fn clock(seconds: u64) -> String {
    // Days counted in years that start in March, so that the leap day comes last.
    let (days, rest) = (seconds / 86400 + 719_468, seconds % 86400);
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let date = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + u64::from(month <= 2);
    format!("{year}-{month:02}-{date:02} {:02}:{:02} UTC", rest / 3600, rest / 60 % 60)
}

impl State {
    pub fn load(file: &Path) -> Result<Self> {
        let mut state: State = files::read(file)?.unwrap_or_default();
        state.file = file.to_path_buf();
        Ok(state)
    }

    pub fn save(&self) -> Result<()> {
        files::write(&self.file, self)
    }

    /// The Tidal song to use for a Spotify one.
    pub fn tidal(&self, song: &str, doubtful_too: bool) -> Option<&str> {
        let found = self.songs.get(song)?;
        let usable = match found.answer {
            Answer::Sure | Answer::Chosen => true,
            Answer::Check => doubtful_too,
            Answer::Missing => false,
        };
        found.tidal.as_ref().filter(|_| usable).map(|t| t.id.as_str())
    }

    /// Has the playlists with this song synced at the next check, although Spotify did not change.
    pub fn revisit(&mut self, song: &str) {
        for playlist in self.playlists.values_mut().filter(|p| p.songs.iter().any(|s| s == song)) {
            playlist.seen = None;
        }
    }

    /// Notes what was removed where, to be able to look it up.
    pub fn note_removed(&self, playlist: &str, songs: &[String]) -> Result<()> {
        let file = self.file.with_file_name("removed.txt");
        let lines: String = songs.iter().map(|s| format!("{}  {playlist}: {s}\n", clock(now()))).collect();
        let add = || std::fs::OpenOptions::new().create(true).append(true).open(&file)?.write_all(lines.as_bytes());
        add().with_context(|| format!("could not write {}", file.display()))
    }

    pub fn needs_search(&self, song: &str, again: bool) -> bool {
        match self.songs.get(song) {
            None => true,
            Some(f) => {
                matches!(f.answer, Answer::Check | Answer::Missing)
                    && (again || now().saturating_sub(f.checked) > AGAIN_AFTER)
            }
        }
    }

    pub fn record(&mut self, song: &Song, answer: Answer, tidal: Option<&Song>, reason: &str) {
        let rejected = self.songs.remove(&song.id).map(|f| f.rejected).unwrap_or_default();
        self.songs.insert(
            song.id.clone(),
            Found {
                song: song.into(),
                answer,
                tidal: tidal.map(Brief::from),
                reason: reason.to_string(),
                checked: now(),
                rejected,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::clock;

    #[test]
    fn dates() {
        assert_eq!(clock(0), "1970-01-01 00:00 UTC");
        assert_eq!(clock(951_782_399), "2000-02-28 23:59 UTC");
        assert_eq!(clock(951_782_400), "2000-02-29 00:00 UTC");
        assert_eq!(clock(1_798_761_599), "2026-12-31 23:59 UTC");
        assert_eq!(clock(1_798_761_600), "2027-01-01 00:00 UTC");
    }
}

//! Reads playlists from Spotify's Web API.

use anyhow::{Context, Result};
use serde_json::Value;

use crate::api::Api;
use crate::matching::Song;

pub const API: &str = "https://api.spotify.com/v1";
pub const SCOPES: &str = "playlist-read-private playlist-read-collaborative";

pub struct Spotify {
    pub api: Api,
}

#[derive(Clone, Debug)]
pub struct Playlist {
    pub id: String,
    pub name: String,
    pub description: String,
    pub mine: bool,
    /// Changes whenever the playlist does.
    pub snapshot: String,
}

#[derive(Debug, Default)]
pub struct Contents {
    /// In playlist order.
    pub songs: Vec<Song>,
    /// Files from someone's computer that do not say what they are.
    pub local: usize,
    /// Songs Spotify lists without saying what they are, because they were taken down.
    pub nameless: Vec<String>,
    /// Entries Spotify says nothing about at all.
    pub unreadable: usize,
}

/// A song that is missing from such a list would be taken for one that was removed.
#[derive(Debug)]
pub struct Incomplete;

impl std::fmt::Display for Incomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Spotify sent only a part of the songs, or they changed just now. The next sync tries again")
    }
}
impl std::error::Error for Incomplete {}

impl Spotify {
    /// All entries of a list, and how many there should be.
    fn pages(&mut self, path: &str, query: &[(&str, &str)]) -> Result<(Vec<Value>, Option<u64>)> {
        let mut out = Vec::new();
        let mut page = self.api.get(path, query)?;
        loop {
            if let Value::Array(items) = page["items"].take() {
                out.extend(items);
            }
            match page["next"].as_str() {
                Some(next) => page = self.api.get(next, &[])?,
                None => return Ok((out, page["total"].as_u64())),
            }
        }
    }

    pub fn playlists(&mut self) -> Result<Vec<Playlist>> {
        let me = self.api.get("/me", &[])?["id"].take();
        let (all, _) = self.pages("/me/playlists", &[("limit", "50")])?;
        Ok(all
            .iter()
            .filter_map(|p| {
                Some(Playlist {
                    id: p["id"].as_str()?.to_string(),
                    name: p["name"].as_str().unwrap_or_default().to_string(),
                    description: p["description"].as_str().unwrap_or_default().to_string(),
                    mine: p["owner"]["id"] == me,
                    snapshot: p["snapshot_id"].as_str().unwrap_or_default().to_string(),
                })
            })
            .collect())
    }

    pub fn contents(&mut self, playlist: &str) -> Result<Contents> {
        let (entries, total) = self.pages(&format!("/playlists/{playlist}/items"), &[("limit", "50")])?;
        if total.is_some_and(|n| n != entries.len() as u64) {
            return Err(Incomplete.into());
        }
        let mut contents = Contents::default();
        for entry in &entries {
            // The field was called "track" until 2026.
            let track = if entry["item"].is_object() { &entry["item"] } else { &entry["track"] };
            if entry["is_local"] == true || track["is_local"] == true {
                // With an artist and a title it may be on Tidal like any other. Its address does for an id.
                let mut file = track.clone();
                file["id"] = track["uri"].clone();
                match song(&file).filter(|s| !s.artists.is_empty()) {
                    Some(song) => contents.songs.push(song),
                    None => contents.local += 1,
                }
            } else if let Some(song) = song(track) {
                contents.songs.push(song);
            } else if track.is_null() {
                contents.unreadable += 1;
            } else if let Some(id) = track["id"].as_str() {
                contents.nameless.push(id.to_string());
            }
        }
        Ok(contents)
    }
}

impl Spotify {
    pub fn song(&mut self, id: &str) -> Result<Song> {
        let track = self.api.get(&format!("/tracks/{id}"), &[])?;
        song(&track).context("Spotify has no song with that link")
    }
}

/// A track, or nothing for podcasts and entries that were taken down.
fn song(track: &Value) -> Option<Song> {
    let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
    if track["type"].as_str().is_some_and(|t| t != "track") {
        return None;
    }
    Some(Song {
        id: track["id"].as_str()?.to_string(),
        title: Some(text(&track["name"])).filter(|t| !t.is_empty())?,
        artists: track["artists"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| text(&a["name"]))
            .filter(|a| !a.is_empty())
            .collect(),
        album: text(&track["album"]["name"]),
        duration_ms: track["duration_ms"].as_u64().filter(|&d| d > 0),
        isrc: track["external_ids"]["isrc"].as_str().map(str::to_string),
        explicit: track["explicit"].as_bool(),
        unavailable: false,
    })
}

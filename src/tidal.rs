//! Finds songs and fills playlists through Tidal's official API (JSON:API format).

use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::api::Api;
use crate::matching::Song;

pub const API: &str = "https://openapi.tidal.com/v2";
pub const MEDIA: &str = "application/vnd.api+json";
pub const SCOPES: &str = "user.read playlists.read playlists.write search.read";

/// The most codes or ids one lookup takes.
pub const LOOKUP: usize = 20;
/// The most songs one request adds.
pub const ADD: usize = 50;
/// The most songs one request removes.
pub const REMOVE: usize = 50;
/// The most songs one request moves.
pub const MOVE: usize = 20;

pub struct Tidal {
    pub api: Api,
    country: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Playlist {
    pub id: String,
    pub name: String,
}

/// A song's place in a playlist.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub place: String,
    pub track: String,
}

impl Tidal {
    pub fn new(api: Api) -> Self {
        Tidal { api, country: None }
    }

    fn country(&mut self) -> Result<String> {
        if self.country.is_none() {
            let me = self.api.get("/users/me", &[])?;
            let country = me["data"]["attributes"]["country"].as_str();
            self.country = Some(country.context("Tidal did not say which country your account is in")?.to_string());
        }
        Ok(self.country.clone().unwrap_or_default())
    }

    fn pages(&mut self, path: &str, query: &[(&str, &str)]) -> Result<Vec<Value>> {
        let mut out = vec![self.api.get(path, query)?];
        while let Some(next) = out.last().and_then(|p| p["links"]["next"].as_str()) {
            let next = next.to_string();
            out.push(self.api.get(&next, &[])?);
        }
        Ok(out)
    }

    pub fn playlists(&mut self) -> Result<Vec<Playlist>> {
        let pages = self.pages("/playlists", &[("filter[owners.id]", "me")])?;
        let each = pages.iter().flat_map(|p| p["data"].as_array().into_iter().flatten());
        Ok(each
            .filter_map(|p| {
                Some(Playlist {
                    id: p["id"].as_str()?.to_string(),
                    name: p["attributes"]["name"].as_str()?.to_string(),
                })
            })
            .collect())
    }

    /// Everything in a playlist, in order.
    pub fn entries(&mut self, playlist: &str) -> Result<Vec<Entry>> {
        let country = self.country()?;
        let pages = self.pages(&format!("/playlists/{playlist}/relationships/items"), &[("countryCode", &country)])?;
        let each = pages.iter().flat_map(|p| p["data"].as_array().into_iter().flatten());
        Ok(each
            // Videos are none of our business.
            .filter(|e| e["type"] != "videos")
            .filter_map(|e| {
                Some(Entry {
                    place: e["meta"]["itemId"].as_str().unwrap_or_default().to_string(),
                    track: e["id"].as_str()?.to_string(),
                })
            })
            .collect())
    }

    pub fn create(&mut self, name: &str, description: &str) -> Result<String> {
        let cut = |s: &str, most| s.chars().take(most).collect::<String>();
        let body = json!({"data": {"type": "playlists", "attributes": {
            "name": cut(name, 250),
            "description": cut(description, 500),
            "accessType": "UNLISTED",
        }}});
        let made = self.api.post("/playlists", &body)?;
        let id = made["data"]["id"].as_str();
        Ok(id.context("Tidal did not say which playlist it made")?.to_string())
    }

    pub fn rename(&mut self, playlist: &str, name: &str) -> Result<()> {
        let name: String = name.chars().take(250).collect();
        let body = json!({"data": {"id": playlist, "type": "playlists", "attributes": {"name": name}}});
        self.api.patch(&format!("/playlists/{playlist}"), &body)?;
        Ok(())
    }

    /// Takes up to [`REMOVE`] entries out.
    pub fn remove(&mut self, playlist: &str, entries: &[Entry]) -> Result<()> {
        let data = places(entries, REMOVE)?;
        self.api.delete(&format!("/playlists/{playlist}/relationships/items"), &json!({"data": data}))?;
        Ok(())
    }

    /// Moves up to [`MOVE`] entries, in order, before a place or to the end.
    pub fn shift(&mut self, playlist: &str, entries: &[Entry], before: Option<&str>) -> Result<()> {
        let mut body = json!({"data": places(entries, MOVE)?});
        if let Some(place) = before {
            body["meta"] = json!({"positionBefore": place});
        }
        self.api.patch(&format!("/playlists/{playlist}/relationships/items"), &body)?;
        Ok(())
    }

    /// Adds up to [`ADD`] songs, in order, before a place or at the end. Songs that are in the playlist
    /// already are left out, unless it is about repeating them.
    pub fn add(&mut self, playlist: &str, tracks: &[String], before: Option<&str>, repeat: bool) -> Result<()> {
        if tracks.is_empty() || tracks.len() > ADD {
            bail!("tried to add {} songs at once", tracks.len());
        }
        let data: Vec<Value> = tracks.iter().map(|id| json!({"id": id, "type": "tracks"})).collect();
        let mut meta = json!({"onDuplicates": if repeat { "ADD" } else { "SKIP" }});
        if let Some(place) = before {
            meta["positionBefore"] = place.into();
        }
        self.api.post(&format!("/playlists/{playlist}/relationships/items"), &json!({"data": data, "meta": meta}))?;
        Ok(())
    }

    /// Songs with these recording codes. Asked for one code, Tidal lists every release of it; asked for
    /// several, only one song each.
    pub fn by_codes(&mut self, codes: &[String]) -> Result<Vec<Song>> {
        self.tracks("filter[isrc]", codes)
    }

    pub fn by_ids(&mut self, ids: &[String]) -> Result<Vec<Song>> {
        self.tracks("filter[id]", ids)
    }

    fn tracks(&mut self, filter: &str, values: &[String]) -> Result<Vec<Song>> {
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let (country, values) = (self.country()?, values.join(","));
        let pages = self.pages(
            "/tracks",
            &[(filter, &values), ("include", "artists"), ("include", "albums"), ("countryCode", &country)],
        )?;
        Ok(pages.iter().flat_map(|p| songs(&p["data"], p)).collect())
    }

    pub fn search(&mut self, query: &str) -> Result<Vec<Song>> {
        let country = self.country()?;
        let found = self.api.get(
            "/searchResults",
            &[
                ("filter[query]", query),
                ("include", "tracks"),
                ("include", "tracks.artists"),
                ("include", "tracks.albums"),
                ("countryCode", &country),
            ],
        )?;
        let result = if found["data"].is_array() { &found["data"][0] } else { &found["data"] };
        let listed = &result["relationships"]["tracks"]["data"];
        let mut songs = songs(listed, &found);
        // Included songs may come without their artists; ask for those by id.
        let ids: Vec<String> = songs.iter().filter(|s| s.artists.is_empty()).map(|s| s.id.clone()).collect();
        for some in ids.chunks(LOOKUP) {
            for full in self.by_ids(some)? {
                if let Some(song) = songs.iter_mut().find(|s| s.id == full.id) {
                    *song = full;
                }
            }
        }
        Ok(songs)
    }
}

/// Entries by their place, so of two copies the right one is meant.
fn places(entries: &[Entry], most: usize) -> Result<Vec<Value>> {
    if entries.is_empty() || entries.len() > most || entries.iter().any(|e| e.place.is_empty()) {
        bail!("tried to change {} places at once", entries.len());
    }
    Ok(entries.iter().map(|e| json!({"id": e.track, "type": "tracks", "meta": {"itemId": e.place}})).collect())
}

/// The listed tracks, filled in from what the reply includes.
fn songs(listed: &Value, reply: &Value) -> Vec<Song> {
    let mut known: HashMap<(&str, &str), &Value> = HashMap::new();
    let parts = [&reply["included"], &reply["data"]];
    for part in parts.iter().flat_map(|p| p.as_array().into_iter().flatten()) {
        if let (Some(kind), Some(id)) = (part["type"].as_str(), part["id"].as_str())
            && part["attributes"].is_object()
        {
            known.insert((kind, id), part);
        }
    }
    let related = |track: &Value, relation: &str, field: &str| -> Vec<String> {
        let ids = track["relationships"][relation]["data"].as_array();
        ids.into_iter()
            .flatten()
            .filter_map(|r| {
                let whole = known.get(&(r["type"].as_str()?, r["id"].as_str()?))?;
                Some(whole["attributes"][field].as_str()?.to_string())
            })
            .collect()
    };
    let each = listed.as_array().into_iter().flatten();
    each.filter_map(|r| {
        if r["type"] != "tracks" {
            return None;
        }
        let track = known.get(&("tracks", r["id"].as_str()?))?;
        let a = &track["attributes"];
        let title = a["title"].as_str()?;
        // "Song" with version "Live at Wembley"; some titles already say it.
        let title = match a["version"].as_str().map(str::trim) {
            Some(v) if !v.is_empty() && !title.to_lowercase().contains(&v.to_lowercase()) => {
                format!("{title} ({v})")
            }
            _ => title.to_string(),
        };
        let playable = match a["availability"].as_array() {
            Some(ways) => ways.iter().any(|w| w == "STREAM"),
            None => true,
        };
        Some(Song {
            id: track["id"].as_str()?.to_string(),
            title,
            artists: related(track, "artists", "name"),
            album: related(track, "albums", "title").into_iter().next().unwrap_or_default(),
            duration_ms: a["duration"].as_str().and_then(milliseconds),
            isrc: a["isrc"].as_str().map(str::to_string),
            explicit: a["explicit"].as_bool(),
            unavailable: !playable,
        })
    })
    .collect()
}

/// "PT1H2M58S" in milliseconds.
fn milliseconds(text: &str) -> Option<u64> {
    let (mut total, mut number) = (0.0, String::new());
    for c in text.strip_prefix("PT")?.chars() {
        let unit = match c {
            '0'..='9' | '.' => {
                number.push(c);
                continue;
            }
            'H' => 3600.0,
            'M' => 60.0,
            'S' => 1.0,
            _ => return None,
        };
        total += unit * std::mem::take(&mut number).parse::<f64>().ok()?;
    }
    (total > 0.0).then_some((total * 1000.0).round() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths() {
        assert_eq!(milliseconds("PT2M58S"), Some(178_000));
        assert_eq!(milliseconds("PT1H0M3.5S"), Some(3_603_500));
        assert_eq!(milliseconds("PT0S"), None);
        assert_eq!(milliseconds("178"), None);
    }

    #[test]
    fn reads_a_track_with_its_version_and_artists() {
        let reply = json!({
            "data": [{"id": "1", "type": "tracks",
                "attributes": {"title": "Hurt", "version": "Live at Wembley", "duration": "PT3M", "isrc": "X", "explicit": false, "availability": ["DJ"]},
                "relationships": {"artists": {"data": [{"id": "7", "type": "artists"}]}, "albums": {"data": [{"id": "9", "type": "albums"}]}}}],
            "included": [{"id": "7", "type": "artists", "attributes": {"name": "Johnny Cash"}}, {"id": "9", "type": "albums", "attributes": {"title": "Live"}}],
        });
        let song = &songs(&reply["data"], &reply)[0];
        assert_eq!(song.title, "Hurt (Live at Wembley)");
        assert_eq!((song.artists.join(","), song.album.as_str()), ("Johnny Cash".into(), "Live"));
        assert!(song.unavailable);
    }
}

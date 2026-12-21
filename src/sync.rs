//! Makes Tidal playlists the same as Spotify's: the same songs, in the same order.
//!
//! A song is only removed from Tidal when it is known to stand for a Spotify song that is no longer in the
//! playlist. Whatever else is in there was not put there by a sync, and stays.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{IsTerminal, Write};

use anyhow::{Result, anyhow};

use crate::api::refusal;
use crate::matching::queries::queries;
use crate::matching::{Confidence, Song, clean_isrc};
use crate::spotify::{self, Incomplete, Spotify};
use crate::state::{Answer, Brief, Placed, State, clock, now};
use crate::tidal::{self, Entry, Tidal};

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Also playlists by other people.
    pub followed: bool,
    /// Only playlists with these names, in any case.
    pub only: Vec<String>,
    pub dry_run: bool,
    pub verbose: bool,
    /// Look again for songs not found lately.
    pub again: bool,
    /// Add doubtful matches without asking.
    pub doubtful: bool,
    /// Put back songs that were added before and are gone from Tidal.
    pub restore: bool,
    /// Also remove what no sync put there.
    pub exact: bool,
    /// Remove songs even when it is a large part of the playlist.
    pub many: bool,
    /// Only playlists that changed on Spotify since they were last synced.
    pub changed: bool,
    /// Say nothing about playlists that stay as they are.
    pub brief: bool,
}

/// How often a playlist that did not turn out right is tried again at the next check, instead of the next day.
const TRIES: u32 = 3;

/// Tidal is asked this often whether it still has the songs.
const ALIVE_EVERY: u64 = 7 * 24 * 3600;

/// Losing more songs than this at once, and more than a quarter of the playlist, looks like a mistake.
const MANY: usize = 10;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Outcome {
    pub name: String,
    pub songs: usize,
    pub already: usize,
    pub added: usize,
    pub removed: usize,
    pub moved: usize,
    /// Not removed, because it looked like a mistake.
    pub held: usize,
    pub check: usize,
    pub missing: usize,
    pub local: usize,
    /// Added before and gone from Tidal since.
    pub gone: usize,
    /// Refused by Tidal, or accepted but not there afterwards.
    pub refused: usize,
    /// In the Tidal playlist but not in Spotify's.
    pub extra: usize,
    /// In the Tidal playlist, but deleted from Tidal, so nobody can play them.
    pub dead: usize,
    /// Different Spotify entries that are one song on Tidal.
    pub twice: usize,
    pub renamed: bool,
}

impl Outcome {
    pub fn changed(&self) -> bool {
        self.added + self.removed + self.moved + self.held + self.refused > 0 || self.renamed
    }
}

/// Lines that stay, and one that is written over.
#[derive(Default)]
pub struct Screen {
    quiet: bool,
    shown: usize,
    /// A title that is shown once there is something to say under it.
    title: Option<String>,
}

impl Screen {
    pub fn silent() -> Self {
        Screen { quiet: true, ..Screen::default() }
    }

    pub fn line(&mut self, text: &str) {
        self.status("");
        if !self.quiet {
            if let Some(title) = self.title.take() {
                println!("\n{title}");
            }
            println!("{text}");
        }
    }

    pub fn status(&mut self, text: &str) {
        if self.quiet || !std::io::stderr().is_terminal() {
            return;
        }
        let text: String = text.chars().take(78).collect();
        let wide = text.chars().count();
        eprint!("\r{text}{}\r", " ".repeat(self.shown.saturating_sub(wide)));
        let _ = std::io::stderr().flush();
        self.shown = wide;
    }
}

pub struct Sync<'a> {
    pub spotify: &'a mut Spotify,
    pub tidal: &'a mut Tidal,
    pub state: &'a mut State,
    pub options: Options,
    pub screen: Screen,
}

impl Sync<'_> {
    /// Syncs every chosen playlist. One that is refused does not stop the others.
    pub fn run(&mut self) -> Result<(Vec<Outcome>, usize)> {
        self.screen.status("Reading your playlists...");
        let all = self.spotify.playlists()?;
        let wanted: Vec<String> = self.options.only.iter().map(|n| n.to_lowercase()).collect();
        let chosen: Vec<_> = all
            .into_iter()
            .filter(|p| {
                if wanted.is_empty() {
                    p.mine || self.options.followed
                } else {
                    wanted.contains(&p.name.to_lowercase()) && (p.mine || self.options.followed)
                }
            })
            .collect();
        for name in &wanted {
            if !chosen.iter().any(|p| p.name.to_lowercase() == *name) {
                self.screen
                    .line(&format!("No playlist called \"{name}\" (playlists by others need --include-followed)"));
            }
        }
        let chosen: Vec<_> = chosen.into_iter().filter(|p| !self.options.changed || self.changed(p)).collect();
        if chosen.is_empty() {
            return Ok((Vec::new(), 0));
        }
        if !self.options.changed {
            self.find_deleted()?;
        }
        let mut theirs = self.tidal.playlists()?;
        let (mut outcomes, mut failed, mut outages) = (Vec::new(), 0, 0);
        for playlist in &chosen {
            match self.playlist(playlist, &mut theirs) {
                Ok(outcome) => {
                    outcomes.push(outcome);
                    outages = 0;
                }
                Err(e) => {
                    self.state.save()?;
                    // A refusal concerns this playlist only; a lost connection concerns them all.
                    let status = match refusal(&e) {
                        Some(status) => status,
                        None if e.is::<Incomplete>() => 0,
                        None => return Err(e),
                    };
                    // One playlist can upset a service. Two in a row, and the service is down.
                    let outage = status == 429 || status >= 500;
                    outages = if outage { outages + 1 } else { 0 };
                    if outages == 2 {
                        return Err(e);
                    }
                    failed += 1;
                    self.screen.line(&format!("  Skipped: {e}"));
                    if status == 403 && !playlist.mine {
                        self.screen.line("  Spotify only shares the songs of playlists you own or work on.");
                    }
                }
            }
        }
        Ok((outcomes, failed))
    }

    /// Whether Spotify's playlist is another than the one last synced.
    fn changed(&self, playlist: &spotify::Playlist) -> bool {
        let kept = self.state.playlists.get(&playlist.id);
        kept.and_then(|k| k.seen.as_ref()) != Some(&mark(playlist))
    }

    fn playlist(&mut self, playlist: &spotify::Playlist, theirs: &mut Vec<tidal::Playlist>) -> Result<Outcome> {
        if self.options.brief {
            self.screen.title = Some(format!("{}  {}", clock(now()), playlist.name));
        } else {
            self.screen.line(&format!("\n{}", playlist.name));
        }
        self.screen.status("  Reading songs...");
        let contents = self.spotify.contents(&playlist.id)?;
        self.find(&contents.songs)?;

        let mut outcome = Outcome {
            name: playlist.name.clone(),
            songs: contents.songs.len(),
            local: contents.local,
            ..Outcome::default()
        };
        {
            let kept = self.state.playlists.entry(playlist.id.clone()).or_default();
            kept.name = playlist.name.clone();
            kept.songs = contents.songs.iter().map(|s| s.id.clone()).collect();
        }
        let (target, mut entries) = self.target(playlist, theirs)?;
        self.screen.status("  Comparing with Tidal...");
        let (extra, dead) = self.recognise(&playlist.id, &contents.songs, &entries)?;
        let mut wanted = self.wanted(&playlist.id, &contents.songs, &entries, target.is_none(), &mut outcome);
        outcome.already = here(&wanted, &entries);
        let steps = plan(&wanted, &entries);
        if self.options.verbose {
            for (song, reason) in steps.iter().flat_map(|s| &s.songs).filter_map(|s| {
                let found = self.state.songs.get(s)?;
                Some((found.clone(), found.reason.clone()))
            }) {
                let as_what = song.tidal.as_ref().map(|t| t.in_full()).unwrap_or_default();
                self.screen.line(&format!("  + {}\n      as {as_what} ({reason})", song.song));
            }
        }

        let real = !self.options.dry_run;
        let target = match target {
            // An empty playlist is not worth making.
            None if real && !steps.is_empty() => {
                let id = self.tidal.create(&playlist.name, &playlist.description)?;
                theirs.push(tidal::Playlist { id: id.clone(), name: playlist.name.clone() });
                self.state.playlists.entry(playlist.id.clone()).or_default().tidal_id = Some(id.clone());
                self.state.save()?;
                Some(id)
            }
            other => other,
        };
        let real = target.filter(|_| real);
        if let Some(id) = &real {
            outcome.renamed = self.rename(playlist, id, theirs)?;
        }

        if let (Some(id), false) = (&real, steps.is_empty()) {
            let before: HashSet<String> = entries.iter().map(|e| e.track.clone()).collect();
            let total: usize = steps.iter().map(|s| s.tracks.len()).sum();
            let (mut asked, mut accepted) = (0, HashSet::new());
            for step in &steps {
                self.screen.status(&format!("  Adding songs {asked}/{total}"));
                accepted.extend(self.add(id, step)?);
                asked += step.tracks.len();
            }
            // Tidal may quietly put another copy in, or none.
            self.screen.status("  Checking the result...");
            let hoped = outcome.already + accepted.len();
            entries = self.read_back(id, |e| here(&wanted, e) >= hoped)?;
            self.swapped(&playlist.id, &mut wanted, &before, &entries, &accepted);
            outcome.added = here(&wanted, &entries) - outcome.already;
            outcome.refused = total.saturating_sub(outcome.added);
        } else if !steps.is_empty() {
            entries = imagine(&entries, &steps);
            outcome.added = here(&wanted, &entries) - outcome.already;
        }

        let current: HashSet<&str> =
            contents.songs.iter().map(|s| s.id.as_str()).chain(contents.nameless.iter().map(String::as_str)).collect();
        let mut stale = self.stale(&playlist.id, &current, &wanted, &extra, &entries);
        let known_unreadable = self.state.playlists[&playlist.id].unreadable;
        if !self.options.many && !self.options.exact && !stale.is_empty() {
            if contents.unreadable > known_unreadable {
                outcome.held = stale.len();
                self.screen.line("  Spotify does not say what some of the songs are, so nothing is removed.");
            } else if stale.len() > MANY && stale.len() * 4 > entries.len() {
                outcome.held = stale.len();
                self.screen.line(&format!(
                    "  {} songs are gone from Spotify at once. In case that is a mistake they stay on Tidal.\n  To remove them: spotify-to-tidal sync --remove-many --playlist \"{}\"",
                    stale.len(),
                    playlist.name
                ));
            }
        }
        if outcome.held > 0 {
            stale.clear();
        }
        outcome.removed = stale.len();
        let names = self.names(&stale)?;
        for name in &names {
            self.screen.line(&format!("  - {name}"));
        }
        let mut untidy = false;
        if let Some(id) = &real {
            if !stale.is_empty() {
                self.screen.status("  Removing songs...");
                self.state.note_removed(&playlist.name, &names)?;
                for some in stale.chunks(tidal::REMOVE) {
                    self.tidal.remove(id, some)?;
                }
                let left = |e: &[Entry]| stale.iter().filter(|s| e.contains(s)).count();
                entries = self.read_back(id, |e| left(e) == 0)?;
                outcome.removed -= left(&entries);
            }
            self.remember(&playlist.id, &current, &wanted, &entries, outcome.held > 0);
            self.state.save()?;
            outcome.moved = self.arrange(id, &wanted, &mut entries)?;
            untidy = outcome.refused > 0 || outcome.removed < stale.len() || out_of_order(&wanted, &entries) > 0;
            let kept = self.state.playlists.entry(playlist.id.clone()).or_default();
            if outcome.held == 0 {
                kept.unreadable = contents.unreadable;
            }
        } else {
            entries.retain(|e| !stale.contains(e));
            outcome.moved = out_of_order(&wanted, &entries);
        }
        if !self.options.dry_run {
            let kept = self.state.playlists.entry(playlist.id.clone()).or_default();
            let again = untidy && kept.tries < TRIES;
            kept.tries = if again { kept.tries + 1 } else { 0 };
            kept.seen = (!again).then(|| mark(playlist));
        }

        let strays: Vec<String> = entries.iter().map(|e| &e.track).filter(|t| extra.contains(*t)).cloned().collect();
        outcome.dead = strays.iter().filter(|t| dead.contains(*t)).count();
        outcome.extra = strays.len() - outcome.dead;
        if self.options.verbose && !self.options.brief {
            for some in strays.chunks(tidal::LOOKUP) {
                for song in self.tidal.by_ids(some)? {
                    self.screen.line(&format!("  only on Tidal: {}", Brief::from(&song).in_full()));
                }
            }
        }
        self.state.save()?;
        self.tell(&outcome);
        Ok(outcome)
    }

    /// What the Tidal playlist should hold, in order.
    fn wanted(
        &self,
        playlist: &str,
        songs: &[Song],
        entries: &[Entry],
        fresh: bool,
        outcome: &mut Outcome,
    ) -> Vec<Want> {
        let present: HashSet<&str> = entries.iter().map(|e| e.track.as_str()).collect();
        let kept = &self.state.playlists[playlist];
        let (mut owner, mut seen) = (HashMap::new(), HashSet::new());
        let mut wanted = Vec::new();
        for song in songs {
            let first = seen.insert(song.id.as_str());
            let same = kept.same.get(&song.id).map(String::as_str);
            let Some(track) = same.or(self.state.tidal(&song.id, self.options.doubtful)) else {
                if first {
                    match self.state.songs.get(&song.id).map(|f| f.answer) {
                        Some(Answer::Check) => outcome.check += 1,
                        _ => outcome.missing += 1,
                    }
                }
                continue;
            };
            // The single and the album version may be one song on Tidal. A song that is repeated stays so.
            if *owner.entry(track).or_insert(song.id.as_str()) != song.id {
                outcome.twice += 1;
                continue;
            }
            let chosen = self.state.songs.get(&song.id).is_some_and(|f| f.answer == Answer::Chosen);
            let taken_out =
                kept.placed.get(&song.id).filter(|p| !self.state.dead.contains(&p.track)).is_some_and(|p| {
                    !present.contains(p.track.as_str()) && !present.contains(track) && (p.track == track || !chosen)
                });
            if taken_out && !fresh && !self.options.restore {
                outcome.gone += usize::from(first);
                continue;
            }
            wanted.push(Want { song: song.id.clone(), track: track.to_string() });
        }
        wanted
    }

    /// Entries that have to go, the last copies first.
    fn stale(
        &self,
        playlist: &str,
        current: &HashSet<&str>,
        wanted: &[Want],
        extra: &HashSet<String>,
        entries: &[Entry],
    ) -> Vec<Entry> {
        let mut times: HashMap<&str, usize> = HashMap::new();
        for w in wanted {
            *times.entry(&w.track).or_default() += 1;
        }
        let now: HashMap<&str, &str> = wanted.iter().map(|w| (w.song.as_str(), w.track.as_str())).collect();
        let present: HashSet<&str> = entries.iter().map(|e| e.track.as_str()).collect();
        // How many copies of each may go.
        let mut surplus: HashMap<&str, usize> = HashMap::new();
        for (song, placed) in &self.state.playlists[playlist].placed {
            let gone = !current.contains(song.as_str());
            let is_now = now.get(song.as_str());
            let fewer = is_now == Some(&placed.track.as_str());
            let replaced = is_now.is_some_and(|t| *t != placed.track && present.contains(t));
            if gone || fewer || replaced {
                let still = times.get(placed.track.as_str()).copied().unwrap_or(0);
                *surplus.entry(&placed.track).or_default() += placed.times.saturating_sub(still);
            }
        }
        // With nothing to compare with, everything would be too much.
        let exact = self.options.exact && !wanted.is_empty();
        // Songs that are still on Spotify but have no answer now.
        let unsettled: HashSet<&str> = self.state.playlists[playlist]
            .placed
            .iter()
            .filter(|(song, _)| current.contains(song.as_str()) && !now.contains_key(song.as_str()))
            .map(|(_, p)| p.track.as_str())
            .collect();
        let paired = pair(wanted, entries);
        let mut stale = Vec::new();
        for (entry, _) in entries.iter().zip(paired).rev().filter(|(_, p)| p.is_none()) {
            let left = surplus.entry(&entry.track).or_default();
            let copy = times.contains_key(entry.track.as_str());
            if *left > 0 || exact && (copy || extra.contains(&entry.track) && !unsettled.contains(entry.track.as_str()))
            {
                *left = left.saturating_sub(1);
                stale.push(entry.clone());
            }
        }
        stale
    }

    /// How to call entries in the Tidal playlist.
    fn names(&mut self, entries: &[Entry]) -> Result<Vec<String>> {
        let tracks: HashSet<&String> = entries.iter().map(|e| &e.track).collect();
        let mut known: HashMap<String, String> = HashMap::new();
        for tidal in self.state.songs.values().filter_map(|f| f.tidal.as_ref()).filter(|t| tracks.contains(&t.id)) {
            known.insert(tidal.id.clone(), tidal.in_full());
        }
        let unknown: Vec<String> = tracks.into_iter().filter(|t| !known.contains_key(*t)).cloned().collect();
        for some in unknown.chunks(tidal::LOOKUP) {
            for song in self.tidal.by_ids(some)? {
                known.insert(song.id.clone(), Brief::from(&song).in_full());
            }
        }
        let name = |e: &Entry| {
            let link = format!("https://tidal.com/track/{}", e.track);
            known.get(&e.track).map_or(link.clone(), |n| format!("{n}  {link}"))
        };
        Ok(entries.iter().map(name).collect())
    }

    /// Notes which songs Tidal put another copy in for.
    fn swapped(
        &mut self,
        playlist: &str,
        wanted: &mut [Want],
        before: &HashSet<String>,
        entries: &[Entry],
        accepted: &HashSet<String>,
    ) {
        let asked: HashSet<&str> = wanted.iter().map(|w| w.track.as_str()).collect();
        let new = |e: &&Entry| !before.contains(&e.track) && !asked.contains(e.track.as_str());
        let strangers: Vec<String> = entries.iter().filter(new).map(|e| e.track.clone()).collect();
        let present: HashSet<&str> = entries.iter().map(|e| e.track.as_str()).collect();
        let lost: Vec<usize> = (0..wanted.len())
            .filter(|&i| accepted.contains(&wanted[i].track) && !present.contains(wanted[i].track.as_str()))
            .collect();
        let kept = self.state.playlists.entry(playlist.to_string()).or_default();
        for (n, &i) in lost.iter().enumerate() {
            let want = &mut wanted[i];
            if strangers.len() == lost.len() {
                want.track = strangers[n].clone();
                kept.same.insert(want.song.clone(), want.track.clone());
            } else {
                // Cannot tell which is which. Trying again every time would only pile up copies.
                kept.placed.insert(want.song.clone(), Placed { track: want.track.clone(), times: 1 });
            }
        }
    }

    /// Notes what is where, for the next sync to compare with.
    fn remember(&mut self, playlist: &str, current: &HashSet<&str>, wanted: &[Want], entries: &[Entry], held: bool) {
        let count = |tracks: &mut dyn Iterator<Item = String>| {
            let mut times: HashMap<String, usize> = HashMap::new();
            tracks.for_each(|t| *times.entry(t).or_default() += 1);
            times
        };
        let there = count(&mut entries.iter().map(|e| e.track.clone()));
        let asked = count(&mut wanted.iter().map(|w| w.track.clone()));
        let kept = self.state.playlists.entry(playlist.to_string()).or_default();
        // Of a song that left Spotify nothing is kept, once it has left Tidal too.
        kept.placed.retain(|song, p| {
            current.contains(song.as_str()) || there.contains_key(&p.track) && !asked.contains_key(&p.track)
        });
        for w in wanted {
            let times = asked[&w.track].min(there.get(&w.track).copied().unwrap_or(0));
            let pending = held && kept.placed.contains_key(&w.song);
            if times > 0 && !pending {
                kept.placed.insert(w.song.clone(), Placed { track: w.track.clone(), times });
            }
        }
    }

    /// Reads the playlist after a change. Tidal may take a moment to show it.
    fn read_back(&mut self, id: &str, done: impl Fn(&[Entry]) -> bool) -> Result<Vec<Entry>> {
        for times in 0..3 {
            let entries = self.tidal.entries(id)?;
            if done(&entries) {
                return Ok(entries);
            }
            self.tidal.api.pause(times);
        }
        self.tidal.entries(id)
    }

    /// Puts the songs in Spotify's order. Returns how many were moved.
    fn arrange(&mut self, id: &str, wanted: &[Want], entries: &mut Vec<Entry>) -> Result<usize> {
        let first = out_of_order(wanted, entries);
        // Should Tidal not keep the order within one request, one by one does it.
        for most in [tidal::MOVE, 1] {
            let moves = moves(wanted, entries, most);
            if moves.is_empty() {
                break;
            }
            for (n, m) in moves.iter().enumerate() {
                self.screen.status(&format!("  Putting songs in order {n}/{}", moves.len()));
                match self.tidal.shift(id, &m.entries, m.before.as_deref()) {
                    Ok(()) => {}
                    // The songs are there, which matters more than their order.
                    Err(e) if refusal(&e).is_some_and(|s| s < 500 && s != 429) => {
                        self.screen.line(&format!("  Tidal did not let the songs be put in order: {e}"));
                        return Ok(0);
                    }
                    Err(e) => return Err(e),
                }
            }
            *entries = self.read_back(id, |e| out_of_order(wanted, e) == 0)?;
        }
        let left = out_of_order(wanted, entries);
        if left > 0 {
            self.screen.line(&format!("  {left} songs are not in Spotify's order yet."));
        }
        Ok(first.saturating_sub(left))
    }

    /// Follows a new name on Spotify, unless the Tidal playlist was given a name of its own.
    fn rename(&mut self, playlist: &spotify::Playlist, id: &str, theirs: &mut [tidal::Playlist]) -> Result<bool> {
        let kept = self.state.playlists.entry(playlist.id.clone()).or_default();
        let Some(there) = theirs.iter_mut().find(|t| t.id == id) else { return Ok(false) };
        let follows = kept.tidal_name.as_ref().is_none_or(|n| n.trim() == there.name.trim());
        if there.name.trim() == playlist.name.trim() {
            kept.tidal_name = Some(playlist.name.clone());
        } else if kept.tidal_name.is_some() && follows && !playlist.name.trim().is_empty() {
            self.tidal.rename(id, &playlist.name)?;
            self.screen.line(&format!("  Renamed from \"{}\".", there.name));
            there.name = playlist.name.clone();
            kept.tidal_name = Some(playlist.name.clone());
            return Ok(true);
        }
        Ok(false)
    }

    /// Finds songs that are in the Tidal playlist already as another release, so they are not added twice.
    /// Returns the ids of the entries that belong to no Spotify song, and those that Tidal no longer has.
    fn recognise(
        &mut self,
        playlist: &str,
        songs: &[Song],
        entries: &[Entry],
    ) -> Result<(HashSet<String>, HashSet<String>)> {
        let present: HashSet<&str> = entries.iter().map(|e| e.track.as_str()).collect();
        let kept = self.state.playlists.entry(playlist.to_string()).or_default();
        let songs_known = &self.state.songs;
        let chosen = |song: &String| songs_known.get(song).is_some_and(|f| f.answer == Answer::Chosen);
        kept.same.retain(|song, track| present.contains(track.as_str()) && !chosen(song));
        let kept = &self.state.playlists[playlist];
        let mut claimed: HashSet<String> = kept.same.values().cloned().collect();
        let (mut open, mut seen) = (Vec::new(), HashSet::new());
        for song in songs.iter().filter(|s| seen.insert(&s.id)) {
            // A doubtful match that is there already is no stray either.
            let known = self.state.tidal(&song.id, true);
            if let Some(id) = known.filter(|id| present.contains(id)) {
                claimed.insert(id.to_string());
            } else if !kept.same.contains_key(&song.id)
                && self.state.songs.get(&song.id).is_none_or(|f| f.answer != Answer::Chosen)
                && (known.is_none() || kept.placed.get(&song.id).map(|p| p.track.as_str()) != known)
            {
                open.push(song);
            }
        }
        let mut listed = HashSet::new();
        let extra: Vec<String> =
            entries.iter().map(|e| &e.track).filter(|t| !claimed.contains(*t) && listed.insert(*t)).cloned().collect();

        let mut there = Vec::new();
        for some in extra.chunks(tidal::LOOKUP) {
            there.extend(self.tidal.by_ids(some)?);
        }
        for song in open {
            let free = there.iter().filter(|t| !claimed.contains(&t.id)).cloned().collect();
            let free = self.allowed(song, free);
            let Some((i, verdict)) = self.state.matcher.best(song, &free) else { continue };
            if verdict.confidence != Confidence::Sure {
                // Nor is one like it, as long as there is nothing better.
                if self.state.tidal(&song.id, false).is_none() {
                    claimed.insert(free[i].id.clone());
                }
                continue;
            }
            claimed.insert(free[i].id.clone());
            if self.state.songs.get(&song.id).is_none_or(|f| f.answer != Answer::Sure) {
                self.state.record(song, Answer::Sure, Some(&free[i]), verdict.reason);
            }
            let kept = self.state.playlists.entry(playlist.to_string()).or_default();
            kept.same.insert(song.id.clone(), free[i].id.clone());
        }
        self.state.save()?;
        let dead = extra.iter().filter(|t| !there.iter().any(|s| s.id == **t)).cloned().collect();
        Ok((extra.into_iter().filter(|t| !claimed.contains(t)).collect(), dead))
    }

    /// Has songs looked for anew that Tidal has deleted. Labels replace releases now and then.
    fn find_deleted(&mut self) -> Result<()> {
        if self.state.alive_at == 0 {
            // The very first sync finds everything as it is now.
            self.state.alive_at = now();
        }
        if now().saturating_sub(self.state.alive_at) < ALIVE_EVERY {
            return Ok(());
        }
        let settled = |a: Answer| matches!(a, Answer::Sure | Answer::Chosen);
        let found = self.state.songs.values().filter(|f| settled(f.answer)).filter_map(|f| Some(&f.tidal.as_ref()?.id));
        let same = self.state.playlists.values().flat_map(|p| p.same.values());
        let used: Vec<String> = found.chain(same).collect::<HashSet<_>>().into_iter().cloned().collect();
        let mut dead: HashSet<String> = used.iter().cloned().collect();
        for (n, some) in used.chunks(tidal::LOOKUP).enumerate() {
            self.screen.status(&format!(
                "Checking that Tidal still has the songs {}/{}",
                n * tidal::LOOKUP,
                used.len()
            ));
            for song in self.tidal.by_ids(some)? {
                dead.remove(&song.id);
            }
        }
        self.state.alive_at = now();
        // So many at once is Tidal having a bad day. Next week is soon enough.
        if dead.len() > MANY && dead.len() * 4 > used.len() {
            return self.state.save();
        }
        let mut again = Vec::new();
        for (id, f) in &mut self.state.songs {
            if settled(f.answer) && f.tidal.as_ref().is_some_and(|t| dead.contains(&t.id)) {
                (f.answer, f.tidal, f.checked) = (Answer::Missing, None, 0);
                again.push(id.clone());
            }
        }
        again.iter().for_each(|song| self.state.revisit(song));
        for playlist in self.state.playlists.values_mut() {
            playlist.same.retain(|_, track| !dead.contains(track));
        }
        self.state.dead.extend(dead);
        self.state.save()
    }

    /// The Tidal playlist to fill, if it exists, and what is in it.
    fn target(
        &mut self,
        playlist: &spotify::Playlist,
        theirs: &[tidal::Playlist],
    ) -> Result<(Option<String>, Vec<Entry>)> {
        if let Some(id) = self.state.playlists[&playlist.id].tidal_id.clone() {
            match self.tidal.entries(&id) {
                Ok(entries) => return Ok((Some(id), entries)),
                Err(e) if refusal(&e) == Some(404) => {
                    // Deleted on Tidal: start over with a new one.
                    if !self.options.dry_run
                        && let Some(kept) = self.state.playlists.get_mut(&playlist.id)
                    {
                        kept.tidal_id = None;
                        kept.placed.clear();
                    }
                }
                Err(e) => return Err(e),
            }
        }
        let taken: HashSet<&String> = self.state.playlists.values().filter_map(|p| p.tidal_id.as_ref()).collect();
        let Some(same) = theirs.iter().find(|t| t.name.trim() == playlist.name.trim() && !taken.contains(&t.id)) else {
            return Ok((None, Vec::new()));
        };
        let entries = self.tidal.entries(&same.id)?;
        if !self.options.dry_run
            && let Some(kept) = self.state.playlists.get_mut(&playlist.id)
        {
            kept.tidal_id = Some(same.id.clone());
        }
        Ok((Some(same.id.clone()), entries))
    }

    /// Adds one step's songs. When Tidal refuses the lot, finds out which of them it is about.
    fn add(&mut self, playlist: &str, step: &Step) -> Result<Vec<String>> {
        let before = step.before.as_deref();
        let about_a_song = |e: &anyhow::Error| matches!(refusal(e), Some(400 | 404 | 409 | 422));
        match self.tidal.add(playlist, &step.tracks, before, step.repeat) {
            Ok(()) => return Ok(step.tracks.clone()),
            Err(e) if !about_a_song(&e) => return Err(e),
            Err(_) => {}
        }
        let mut went_in = Vec::new();
        for track in &step.tracks {
            match self.tidal.add(playlist, std::slice::from_ref(track), before, step.repeat) {
                Ok(()) => went_in.push(track.clone()),
                Err(e) if about_a_song(&e) => self.screen.line(&format!("  Tidal refused song {track}: {e}")),
                Err(e) => return Err(e),
            }
        }
        Ok(went_in)
    }

    /// Looks up every song that has no answer yet, and remembers the answers.
    pub fn find(&mut self, songs: &[Song]) -> Result<()> {
        let mut seen = HashSet::new();
        let todo: Vec<&Song> =
            songs.iter().filter(|s| self.state.needs_search(&s.id, self.options.again) && seen.insert(&s.id)).collect();
        if todo.is_empty() {
            return Ok(());
        }
        let left = self.by_code(&todo)?;
        self.state.save()?;
        let total = left.len();
        for (n, (song, known)) in left.into_iter().enumerate() {
            self.screen.status(&format!("  Searching {}/{total}: {}", n + 1, song.title));
            self.by_search(song, known)?;
            if n % 10 == 9 {
                self.state.save()?;
            }
        }
        self.state.save()
    }

    fn allowed(&self, song: &Song, found: Vec<Song>) -> Vec<Song> {
        let rejected = self.state.songs.get(&song.id).map(|f| &f.rejected);
        found.into_iter().filter(|c| !rejected.is_some_and(|r| r.contains(&c.id))).collect()
    }

    /// Settles songs by recording code. Returns the others with what their code did bring.
    fn by_code<'s>(&mut self, todo: &[&'s Song]) -> Result<Vec<(&'s Song, Vec<Song>)>> {
        let mut codes: Vec<String> = todo.iter().filter_map(|s| clean_isrc(s)).collect();
        codes.sort();
        codes.dedup();
        let mut found: BTreeMap<String, Vec<Song>> = BTreeMap::new();
        for (n, some) in codes.chunks(tidal::LOOKUP).enumerate() {
            self.screen.status(&format!("  Looking up songs {}/{}", n * tidal::LOOKUP, codes.len()));
            for song in self.tidal.by_codes(some)? {
                if let Some(code) = clean_isrc(&song) {
                    found.entry(code).or_default().push(song);
                }
            }
        }
        let mut left = Vec::new();
        for &song in todo {
            let code = clean_isrc(song);
            let first = code.as_ref().and_then(|c| found.get(c)).cloned().unwrap_or_default();
            let mut known = self.allowed(song, first.clone());
            if self.settle(song, &known) {
                continue;
            }
            // Of several codes Tidal gives one release each. Another release may be the playable one.
            if let Some(code) = code.filter(|_| !first.is_empty()) {
                let all = self.tidal.by_codes(&[code])?;
                known = self.allowed(song, all);
                if self.settle(song, &known) {
                    continue;
                }
            }
            left.push((song, known));
        }
        Ok(left)
    }

    /// Records the match when it is sure.
    fn settle(&mut self, song: &Song, candidates: &[Song]) -> bool {
        match self.state.matcher.best(song, candidates) {
            Some((i, v)) if v.confidence == Confidence::Sure => {
                self.state.matcher.learn(song, &candidates[i]);
                self.state.record(song, Answer::Sure, Some(&candidates[i]), v.reason);
                true
            }
            _ => false,
        }
    }

    fn by_search(&mut self, song: &Song, mut known: Vec<Song>) -> Result<()> {
        let (mut answered, mut refused) = (false, None);
        for query in queries(song) {
            match self.tidal.search(&query) {
                Ok(found) => {
                    answered = true;
                    for candidate in self.allowed(song, found) {
                        if !known.iter().any(|k| k.id == candidate.id) {
                            known.push(candidate);
                        }
                    }
                    if self.settle(song, &known) {
                        return Ok(());
                    }
                }
                // Something in the words themselves; the next ones differ.
                Err(e) if matches!(refusal(&e), Some(400 | 404 | 422)) => refused = Some(e),
                Err(e) => return Err(e),
            }
        }
        if let (false, Some(e)) = (answered, refused) {
            // Never searched is not the same as not there.
            return Err(anyhow!("Tidal's search does not work: {e}"));
        }
        match self.state.matcher.best(song, &known) {
            Some((i, v)) => self.state.record(song, Answer::Check, Some(&known[i]), v.reason),
            None => self.state.record(song, Answer::Missing, None, ""),
        }
        Ok(())
    }

    fn tell(&mut self, o: &Outcome) {
        if self.options.brief && !o.changed() {
            return;
        }
        let mut parts = vec![format!("{} songs", o.songs)];
        let mut part = |n: usize, what: &str| {
            if n > 0 {
                parts.push(format!("{n} {what}"));
            }
        };
        part(o.added, if self.options.dry_run { "would be added" } else { "added" });
        part(o.removed, if self.options.dry_run { "would be removed" } else { "removed" });
        part(o.moved, if self.options.dry_run { "would be moved" } else { "moved" });
        part(o.already, "already there");
        part(o.twice, "the same song as another");
        part(o.check, "to check");
        part(o.missing, "not on Tidal");
        part(o.gone, "removed on Tidal before");
        part(o.refused, "not kept by Tidal");
        part(o.local, "local files");
        part(o.extra, "only on Tidal");
        part(o.dead, "deleted by Tidal");
        self.screen.line(&format!("  {}", parts.join(", ")));
    }
}

/// Tells one state of a playlist from the next.
fn mark(playlist: &spotify::Playlist) -> String {
    format!("{} {}", playlist.snapshot, playlist.name)
}

/// A Spotify song and what it is on Tidal.
#[derive(Clone, Debug, PartialEq)]
pub struct Want {
    pub song: String,
    pub track: String,
}

/// Which wanted song each entry is, if any. Copies of one song are paired in order.
fn pair(wanted: &[Want], entries: &[Entry]) -> Vec<Option<usize>> {
    let mut spots: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for (i, w) in wanted.iter().enumerate() {
        spots.entry(&w.track).or_default().push_back(i);
    }
    entries.iter().map(|e| spots.get_mut(e.track.as_str())?.pop_front()).collect()
}

/// How many of the wanted songs are there.
fn here(wanted: &[Want], entries: &[Entry]) -> usize {
    pair(wanted, entries).iter().flatten().count()
}

#[derive(Debug, PartialEq)]
pub struct Step {
    pub tracks: Vec<String>,
    /// The Spotify songs they are.
    pub songs: Vec<String>,
    /// The place they go in front of, or the end.
    pub before: Option<String>,
    /// These are in the playlist already, and wanted once more.
    pub repeat: bool,
}

/// How to get the wanted songs in, each in front of the next one that is already there.
pub fn plan(wanted: &[Want], entries: &[Entry]) -> Vec<Step> {
    let mut places: HashMap<usize, &str> = HashMap::new();
    for (e, i) in entries.iter().zip(pair(wanted, entries)) {
        places.extend(i.map(|i| (i, e.place.as_str())));
    }
    let mut known: HashSet<&str> = entries.iter().map(|e| e.track.as_str()).collect();
    let mut steps: Vec<Step> = Vec::new();
    let mut waiting: Vec<(&Want, bool)> = Vec::new();
    let mut flush = |waiting: &mut Vec<(&Want, bool)>, before: Option<&str>| {
        for alike in waiting.chunk_by(|a, b| a.1 == b.1) {
            for some in alike.chunks(tidal::ADD) {
                steps.push(Step {
                    tracks: some.iter().map(|(w, _)| w.track.clone()).collect(),
                    songs: some.iter().map(|(w, _)| w.song.clone()).collect(),
                    before: before.filter(|p| !p.is_empty()).map(str::to_string),
                    repeat: some[0].1,
                });
            }
        }
        waiting.clear();
    };
    for (i, want) in wanted.iter().enumerate() {
        match places.get(&i) {
            Some(place) => flush(&mut waiting, Some(place)),
            None => waiting.push((want, !known.insert(&want.track))),
        }
    }
    flush(&mut waiting, None);
    steps
}

/// The playlist as it would be after these steps.
fn imagine(entries: &[Entry], steps: &[Step]) -> Vec<Entry> {
    let mut after = entries.to_vec();
    for (n, step) in steps.iter().enumerate() {
        let at = step.before.as_ref().and_then(|b| after.iter().position(|e| e.place == *b)).unwrap_or(after.len());
        let new = step.tracks.iter().enumerate();
        let new = new.map(|(m, t)| Entry { place: format!("new {n} {m}"), track: t.clone() });
        after.splice(at..at, new.collect::<Vec<_>>());
    }
    after
}

/// The most entries that are in the wanted order as they stand, by the wanted song they are.
fn in_order(wanted: &[Want], entries: &[Entry]) -> HashSet<usize> {
    // The longest rising run: for each length, the lowest song it can end on.
    let songs: Vec<usize> = pair(wanted, entries).into_iter().flatten().collect();
    let (mut ends, mut previous): (Vec<usize>, HashMap<usize, usize>) = (Vec::new(), HashMap::new());
    for song in songs {
        let length = ends.partition_point(|&e| e < song);
        if length > 0 {
            previous.insert(song, ends[length - 1]);
        }
        if length == ends.len() {
            ends.push(song);
        } else {
            ends[length] = song;
        }
    }
    std::iter::successors(ends.last().copied(), |s| previous.get(s).copied()).collect()
}

fn out_of_order(wanted: &[Want], entries: &[Entry]) -> usize {
    here(wanted, entries) - in_order(wanted, entries).len()
}

#[derive(Debug, PartialEq)]
pub struct Move {
    pub entries: Vec<Entry>,
    /// The place they go in front of, or the end.
    pub before: Option<String>,
}

/// How to get the entries in the wanted order with few requests, of so many entries at most.
pub fn moves(wanted: &[Want], entries: &[Entry], most: usize) -> Vec<Move> {
    let stay = in_order(wanted, entries);
    let paired = pair(wanted, entries);
    let ordered: BTreeMap<usize, &Entry> = entries.iter().zip(&paired).filter_map(|(e, i)| Some(((*i)?, e))).collect();
    if stay.len() == ordered.len() {
        return Vec::new();
    }
    let mut moves: Vec<Move> = Vec::new();
    let mut waiting: Vec<Entry> = Vec::new();
    let mut flush = |waiting: &mut Vec<Entry>, before: Option<&str>| {
        for some in waiting.chunks(most) {
            moves.push(Move { entries: some.to_vec(), before: before.map(str::to_string) });
        }
        waiting.clear();
    };
    for (i, &entry) in &ordered {
        if stay.contains(i) {
            flush(&mut waiting, Some(&entry.place));
        } else {
            waiting.push(entry.clone());
        }
    }
    flush(&mut waiting, None);
    // When most of it is out of order, moving everything to the end in turn is quicker.
    if moves.len() > entries.len().div_ceil(most) {
        let others = entries.iter().zip(&paired).filter(|(_, i)| i.is_none()).map(|(e, _)| e);
        let all: Vec<Entry> = ordered.values().copied().chain(others).cloned().collect();
        return all.chunks(most).map(|some| Move { entries: some.to_vec(), before: None }).collect();
    }
    moves
}

#[cfg(test)]
mod tests {
    use super::*;

    fn want(s: &str) -> Vec<Want> {
        s.chars().map(|c| Want { song: format!("s{c}"), track: c.to_string() }).collect()
    }

    /// Every entry gets a place of its own, also copies.
    fn there(s: &str) -> Vec<Entry> {
        s.chars().enumerate().map(|(n, c)| Entry { place: format!("{c}{n}"), track: c.to_string() }).collect()
    }

    fn text(entries: &[Entry]) -> String {
        entries.iter().map(|e| e.track.as_str()).collect()
    }

    fn carry_out(mut entries: Vec<Entry>, moves: &[Move]) -> Vec<Entry> {
        for m in moves {
            entries.retain(|e| !m.entries.contains(e));
            let at = m.before.as_ref().map(|b| entries.iter().position(|e| e.place == *b).unwrap());
            let at = at.unwrap_or(entries.len());
            entries.splice(at..at, m.entries.iter().cloned());
        }
        entries
    }

    #[test]
    fn new_songs_go_in_front_of_their_next_neighbour() {
        let step = |t: &str, b: Option<&str>, repeat| Step {
            tracks: t.chars().map(String::from).collect(),
            songs: t.chars().map(|c| format!("s{c}")).collect(),
            before: b.map(str::to_string),
            repeat,
        };
        assert_eq!(
            plan(&want("abcdef"), &there("bdx")),
            [step("a", Some("b0"), false), step("c", Some("d1"), false), step("ef", None, false)]
        );
        assert_eq!(plan(&want("bd"), &there("bdx")), []);
        // Songs that are wanted more than once.
        assert_eq!(plan(&want("aaab"), &there("ab")), [step("aa", Some("b1"), true)]);
        assert_eq!(plan(&want("aba"), &[]), [step("ab", None, false), step("a", None, true)]);
        let many: Vec<Want> = (0..120).map(|n| Want { song: n.to_string(), track: n.to_string() }).collect();
        let sizes: Vec<usize> = plan(&many, &[]).iter().map(|s| s.tracks.len()).collect();
        assert_eq!(sizes, [50, 50, 20]);
        assert_eq!(text(&imagine(&there("bdx"), &plan(&want("abcdef"), &there("bdx")))), "abcdxef");
    }

    #[test]
    fn only_what_is_out_of_order_moves() {
        let once = moves(&want("abcdef"), &there("abdefc"), 20);
        assert_eq!(once.len(), 1);
        assert_eq!((text(&once[0].entries).as_str(), once[0].before.as_deref()), ("c", Some("d2")));
        assert_eq!(moves(&want("abc"), &there("xaybzc"), 20), []);
        // Songs that are not there yet, or in there twice, do not confuse it.
        assert_eq!(moves(&want("abcd"), &there("adad"), 20), []);
    }

    #[test]
    fn any_order_can_be_reached() {
        // Every order of six entries, of which one is a copy and one a stranger.
        fn orders(left: &str) -> Vec<String> {
            if left.is_empty() {
                return vec![String::new()];
            }
            let each = left.char_indices();
            each.flat_map(|(i, c)| {
                let rest = format!("{}{}", &left[..i], &left[i + c.len_utf8()..]);
                orders(&rest).into_iter().map(move |o| format!("{c}{o}"))
            })
            .collect()
        }
        let wanted = want("abcab");
        for order in orders("abcabx") {
            for most in [1, 2, 20] {
                let entries = there(&order);
                let after = carry_out(entries.clone(), &moves(&wanted, &entries, most));
                assert_eq!(text(&after).replace('x', ""), "abcab", "{order} by {most}");
                assert_eq!(out_of_order(&wanted, &after), 0);
            }
        }
    }
}

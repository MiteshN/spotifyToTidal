//! Decides whether two services' entries are the same recording.
//!
//! Every pair gets one of three answers: sure, worth a check, or no. Evidence is read in order of how
//! hard it is to fake: the recording code (ISRC), which version it is, who performs it, its name, and
//! its length. A wrong version or performer is never outweighed by a similar title.

pub mod queries;
pub mod text;
pub mod title;

use std::cmp::Ordering;
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use text::{fold, has_other_script, similarity, similarity_across_scripts};
use title::{Title, Version, split_names};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Song {
    pub id: String,
    pub title: String,
    pub artists: Vec<String>,
    pub album: String,
    pub duration_ms: Option<u64>,
    pub isrc: Option<String>,
    pub explicit: Option<bool>,
    /// Listed by the service but not playable, so of no use in a playlist.
    pub unavailable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Confidence {
    /// Probably right, listed for the user to check.
    Check,
    Sure,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Verdict {
    pub confidence: Confidence,
    /// Ranks candidates of equal confidence. Not a probability.
    pub score: f64,
    /// Why it needs a check, or what made it sure.
    pub reason: &'static str,
}

/// Lengths this close are the same: services round, and trim silence differently.
const TIGHT_MS: u64 = 3_000;
/// A remaster or a clean edit moves the end a little further.
const EDITION_MS: u64 = 5_000;
const NEAR_MS: u64 = 10_000;
const FAR_MS: u64 = 25_000;

/// Two names this alike are one, allowing for a typo in a longer name.
const SAME_NAME: f64 = 0.88;
const SAME_TITLE: f64 = 0.9;
const CLOSE_TITLE: f64 = 0.75;

/// Compares songs, and remembers which artist names turned out to be one artist.
///
/// Services write some artists differently ("宇多田ヒカル" and "Hikaru Utada", "Kanye West" and "Ye").
/// Songs matched by recording code show which names belong together, and songs without a usable code
/// then profit from it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Matcher {
    aliases: BTreeSet<(String, String)>,
}

impl Matcher {
    /// Learns from a pair known to be one recording by its code.
    ///
    /// Only names in different scripts: two Latin names that differ are more likely two artists, listed in
    /// another order.
    pub fn learn(&mut self, source: &Song, candidate: &Song) {
        let same_isrc = matches!((clean_isrc(source), clean_isrc(candidate)), (Some(x), Some(y)) if x == y);
        let close =
            matches!((source.duration_ms, candidate.duration_ms), (Some(x), Some(y)) if x.abs_diff(y) <= TIGHT_MS);
        if !same_isrc || !close || source.artists.len() != candidate.artists.len() {
            return;
        }
        let (name, _) = same_name(source, candidate, &title::parse(&source.title), &title::parse(&candidate.title));
        // Once everyone known is paired off, one left on each side must be each other.
        let left = |mine: &Song, theirs: &Song| -> Vec<String> {
            let unknown = |a: &&String| !theirs.artists.iter().any(|b| self.one_name(a, b).is_some());
            mine.artists.iter().filter(unknown).cloned().collect()
        };
        let (a, b) = (left(source, candidate), left(candidate, source));
        let ([a], [b]) = (&a[..], &b[..]) else { return };
        let (fa, fb) = (fold(a), fold(b));
        if name >= SAME_TITLE
            && has_other_script(a) != has_other_script(b)
            && !is_placeholder(&fa)
            && !is_placeholder(&fb)
        {
            self.aliases.insert((fa, fb));
        }
    }

    /// The best candidate that is the source's recording, if any is.
    pub fn best(&self, source: &Song, candidates: &[Song]) -> Option<(usize, Verdict)> {
        candidates
            .iter()
            .enumerate()
            .filter_map(|(i, c)| self.compare(source, c).map(|v| (i, v)))
            // On a tie the service's own order decides, so the earlier one wins.
            .max_by(|(i, a), (j, b)| rank(a, b).then(j.cmp(i)))
    }

    pub fn compare(&self, source: &Song, candidate: &Song) -> Option<Verdict> {
        use Confidence::{Check, Sure};
        if candidate.unavailable {
            return None;
        }
        let credited = || source.artists.iter().chain(&candidate.artists);
        let a = parse_with_artists(&source.title, credited());
        let b = parse_with_artists(&candidate.title, credited());
        let gap = match (source.duration_ms, candidate.duration_ms) {
            (Some(x), Some(y)) if x > 0 && y > 0 => Some(x.abs_diff(y)),
            _ => None,
        };
        let longest = source.duration_ms.max(candidate.duration_ms).unwrap_or(0);
        let edition =
            a.remaster != b.remaster || matches!((source.explicit, candidate.explicit), (Some(x), Some(y)) if x != y);
        let tight = gap.is_some_and(|g| g <= if edition { EDITION_MS } else { TIGHT_MS });
        let exact = gap.is_some_and(|g| g <= 2_000);

        let version = same_version(source, candidate, &a, &b, gap);
        let people = self.same_people(source, candidate, &a, &b);
        let (name, romanized) = same_name(source, candidate, &a, &b);
        let same_album = album_likeness(&source.album, &candidate.album) >= SAME_TITLE;
        let same_isrc = matches!((clean_isrc(source), clean_isrc(candidate)), (Some(x), Some(y)) if x == y);

        let score = {
            let people = match people {
                People::Same => 1.0,
                People::SameRomanized => 0.95,
                People::OtherGuests | People::OtherLead => 0.8,
                People::Unknown => 0.5,
                People::Different => 0.0,
            };
            let length = gap.map_or(0.5, |g| 1.0 - (g as f64 / FAR_MS as f64).min(1.0));
            let bonus = |yes: bool, worth: f64| if yes { worth } else { 0.0 };
            0.45 * name
                + 0.25 * people
                + 0.3 * length
                + bonus(same_isrc, 0.5)
                + bonus(same_album, 0.06)
                + bonus(source.explicit.is_some() && source.explicit == candidate.explicit, 0.04)
                + bonus(a.edit == b.edit && a.extended == b.extended, 0.02)
                + bonus(a.remaster == b.remaster, 0.01)
                + bonus(a.versions == b.versions, 0.05)
        };
        let verdict = |confidence, reason| Some(Verdict { confidence, score, reason });

        if same_isrc {
            let near = gap.is_none_or(|g| g <= NEAR_MS);
            let unrelated = name < 0.5
                && people == People::Different
                && !romanized
                && !has_other_script(&source.title)
                && !has_other_script(&candidate.title);
            return match version {
                // One side leaves the label out: "I Remember" and "I Remember (Strobelite Edit)".
                Fit::Different if exact && same_album && (a.versions.is_empty() || b.versions.is_empty()) => {
                    verdict(Sure, "same recording code")
                }
                // Labels do reuse codes by mistake, so a clear contradiction still counts.
                Fit::Different if tight => verdict(Check, "same recording code, but labelled as another version"),
                Fit::Different => None,
                _ if near && !unrelated => verdict(Sure, "same recording code"),
                _ if near => verdict(Check, "same recording code, but another name and artist"),
                _ if name >= SAME_TITLE && people != People::Different => {
                    verdict(Check, "same recording code, but another length")
                }
                _ => None,
            };
        }

        if imitates(source) != imitates(candidate) {
            return None;
        }
        if version == Fit::Different
            || name < 0.4 && !romanized && has_other_script(&source.title) == has_other_script(&candidate.title)
        {
            return None;
        }
        // A long piece from the same album may fade out much later on one master.
        let far = gap.is_some_and(|g| g > FAR_MS.max(longest / if same_album && name >= 1.0 { 10 } else { 25 }));
        if far {
            return None;
        }

        match people {
            People::Different => {
                // A renamed act: everything else agrees, the album included. An album named after the song
                // proves nothing, since covers carry it too.
                let told_by_album = same_album
                    && fold(&source.album) != fold(&source.title)
                    && !fold(&source.album).starts_with(&a.core);
                if name >= 0.97 && told_by_album && exact && version == Fit::Same {
                    return verdict(Check, "another artist name, but the same album and length");
                }
                None
            }
            People::Unknown => {
                // A longer name is rarely shared by chance; a single word needs the album to agree.
                let telling = a.core.contains(' ') || a.core.chars().count() >= 8;
                if exact && version == Fit::Same && (name >= SAME_TITLE && same_album || name >= 0.97 && telling) {
                    return verdict(Check, "artist written in another script");
                }
                None
            }
            People::Same | People::SameRomanized | People::OtherGuests | People::OtherLead => {
                if name >= SAME_TITLE {
                    if romanized || people == People::SameRomanized {
                        let clear = name >= 0.97
                            && tight
                            && version == Fit::Same
                            && reads_reliably(source)
                            && reads_reliably(candidate);
                        return if clear {
                            verdict(Sure, "same name in another script")
                        } else {
                            verdict(Check, "written in another script")
                        };
                    }
                    return match (version, gap) {
                        _ if people == People::OtherGuests => verdict(Check, "other guest artists"),
                        // "Shane Mesa, Anri": a cover that credits whom it covers.
                        _ if people == People::OtherLead && !(same_album && tight) => {
                            verdict(Check, "led by another artist")
                        }
                        (Fit::Unsure, _) => verdict(Check, "may be another version"),
                        (_, None) => verdict(Sure, "same name and artist"),
                        (_, Some(g)) if tight || g <= EDITION_MS => verdict(Sure, "same name, artist and length"),
                        (_, Some(g)) if g <= NEAR_MS && same_album => verdict(Sure, "same name, artist and album"),
                        _ => verdict(Check, "another length"),
                    };
                }
                if name >= CLOSE_TITLE && tight {
                    return verdict(Check, "the name differs a little");
                }
                // The name in another language: only the same artist and length can tell.
                let foreign = |s: &Song| has_other_script(&title::plain_name(&s.title));
                let translated = foreign(source) != foreign(candidate);
                let to_the_second = gap.is_some_and(|g| g <= 1_500);
                if translated && version == Fit::Same && (exact && same_album || to_the_second) {
                    return verdict(Check, "name in another language");
                }
                None
            }
        }
    }

    /// Whether two names are one person's, and whether that took romanizing.
    fn one_name(&self, a: &str, b: &str) -> Option<bool> {
        let strip = |s: &str| {
            let f = fold(s);
            f.strip_prefix("the ").map(str::to_string).unwrap_or(f)
        };
        let (fa, fb) = (strip(a), strip(b));
        // Short names must be equal: "Kiss" is not "Kaiss".
        let need = if fa.chars().count().min(fb.chars().count()) <= 5 { 1.0 } else { SAME_NAME };
        if similarity(&fa, &fb) >= need {
            return Some(false);
        }
        if self.aliases.contains(&(fold(a), fold(b))) || self.aliases.contains(&(fold(b), fold(a))) {
            return Some(false);
        }
        let (across, guessed) = similarity_across_scripts(a, b);
        (across >= SAME_TITLE).then_some(guessed)
    }

    fn same_people(&self, source: &Song, candidate: &Song, a: &Title, b: &Title) -> People {
        let (na, nb) = (names(source, a), names(candidate, b));
        if na.lead.is_empty() || nb.lead.is_empty() {
            return People::Unknown;
        }
        let found = |leads: &[String], all: &[String]| -> Option<bool> {
            leads.iter().flat_map(|l| all.iter().filter_map(move |n| self.one_name(l, n))).min()
        };
        let lead = match (found(&na.lead, &nb.all), found(&nb.lead, &na.all)) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (x, y) => x.or(y),
        };
        let Some(romanized) = lead else {
            // Chinese, Japanese, Korean and vowelless scripts do not say how a name is spelled in Latin.
            let opaque = |n: &Names| {
                n.lead.iter().any(|l| {
                    l.chars().any(|c| c.is_alphabetic() && c as u32 >= 0x530 && !matches!(c as u32, 0x1E00..=0x1FFF))
                })
            };
            return if opaque(&na) != opaque(&nb) { People::Unknown } else { People::Different };
        };
        // Someone credited here and someone else credited there.
        let extra = |mine: &Names, theirs: &Names| {
            mine.all.iter().any(|n| {
                let folded = format!(" {} ", fold(n));
                !mine.lead.contains(n)
                    && !theirs.all.iter().any(|t| {
                        self.one_name(n, t).is_some()
                            || format!(" {} ", fold(t)).contains(&folded)
                            || folded.contains(&format!(" {} ", fold(t)))
                    })
            })
        };
        if extra(&na, &nb) && extra(&nb, &na) {
            return People::OtherGuests;
        }
        if found(&nb.lead, &na.all).is_none() {
            return People::OtherLead;
        }
        if romanized { People::SameRomanized } else { People::Same }
    }
}

/// Reads a title with its artists at hand: "Song x Someone" credits Someone when they are among the
/// artists, and "Einaudi: Song" only names the composer.
fn parse_with_artists<'a>(raw: &str, mut artists: impl Iterator<Item = &'a String> + Clone) -> Title {
    let raw = match raw.split_once(':') {
        Some((name, rest)) if !rest.trim().is_empty() && !name.trim().is_empty() => {
            let name = format!(" {} ", fold(name));
            let credited = artists.clone().any(|a| format!(" {} ", fold(a)).contains(&name));
            if credited { rest.trim() } else { raw }
        }
        _ => raw,
    };
    let cut = [" x ", " X ", " × "]
        .iter()
        .filter_map(|sign| raw.rsplit_once(sign))
        .find(|(name, partner)| !name.trim().is_empty() && artists.any(|a| fold(a) == fold(partner)));
    let Some((name, partner)) = cut else {
        return title::parse(raw);
    };
    let mut title = title::parse(name);
    title::add_names(&mut title.guests, partner);
    title
}

fn rank(a: &Verdict, b: &Verdict) -> Ordering {
    a.confidence.cmp(&b.confidence).then(a.score.total_cmp(&b.score))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fit {
    Different,
    Unsure,
    Same,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum People {
    Same,
    /// The same only once read in Latin letters.
    SameRomanized,
    /// The same lead with other guests: often another version.
    OtherGuests,
    /// The source's artist is credited, behind someone the source does not name.
    OtherLead,
    /// Written in scripts that cannot be compared, or not given.
    Unknown,
    Different,
}

/// The recording code without the dashes some services write.
pub fn clean_isrc(song: &Song) -> Option<String> {
    let isrc: String = song.isrc.as_deref()?.chars().filter(char::is_ascii_alphanumeric).collect();
    (isrc.len() == 12).then(|| isrc.to_ascii_uppercase())
}

/// Cyrillic and Greek read into Latin letters one way; other scripts are a guess.
fn reads_reliably(song: &Song) -> bool {
    let plain = |s: &str| {
        s.chars().filter(|c| c.is_alphabetic()).all(|c| (c as u32) < 0x530 || matches!(c as u32, 0x1E00..=0x1FFF))
    };
    plain(&song.title) && song.artists.iter().all(|a| plain(a))
}

/// How alike the names are, and whether that rests on romanization.
fn same_name(source: &Song, candidate: &Song, a: &Title, b: &Title) -> (f64, bool) {
    let (full_a, full_b) = (a.full(), b.full());
    let numbers = |t: &Title| -> Vec<String> {
        let digits = |s: &str| {
            s.split(' ')
                .filter(|w| !w.is_empty() && w.chars().all(|c| c.is_ascii_digit()))
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        let mut all = digits(&t.core);
        all.extend(digits(&t.subtitle).into_iter().filter(|n| n.len() != 4));
        all
    };
    let (mut na, mut nb) = (numbers(a), numbers(b));
    // "Oxygene V" counts as numbered only beside a numbered name; "Song X" alone is just a name.
    let numbered = (!na.is_empty(), !nb.is_empty());
    for (mine, title, theirs) in [(&mut na, a, numbered.1), (&mut nb, b, numbered.0)] {
        if mine.is_empty() && theirs {
            mine.extend(
                title.core.rsplit(' ').next().filter(|_| title.core.contains(' ')).and_then(title::single_numeral),
            );
        }
    }
    let within = |x: &[String], y: &[String]| x.iter().all(|n| y.contains(n));
    // "Part 4" and "Part 5", "No. 1" and "No. 2": near-identical names, different pieces.
    if !na.is_empty() && !nb.is_empty() && !within(&na, &nb) && !within(&nb, &na) {
        return (0.0, false);
    }

    let whole = similarity(&full_a, &full_b);
    let core = similarity(&a.core, &b.core);
    let subtitles = match (a.subtitle.is_empty(), b.subtitle.is_empty()) {
        (true, true) => 1.0,
        // A subtitle one side leaves out.
        (true, false) | (false, true) => 0.95,
        _ => 0.7 + 0.3 * similarity(&a.subtitle, &b.subtitle),
    };
    let mut best = whole.max(core * subtitles);
    let mut romanized = false;
    if best < 1.0 && (has_other_script(&source.title) || has_other_script(&candidate.title)) {
        let (across, guessed) =
            similarity_across_scripts(&title::plain_name(&source.title), &title::plain_name(&candidate.title));
        if across * subtitles > best {
            best = across * subtitles;
            romanized = guessed;
        }
    }
    // One name inside the other: a composer or a work's name written in front.
    if best < CLOSE_TITLE + 0.05 && holds(&full_a, &full_b) {
        best = CLOSE_TITLE + 0.05;
    }
    // A number only one side has: "Song 2" is not "Song", but "(Pts. 1-5)" may just be left out.
    if na.is_empty() != nb.is_empty() {
        let in_name = |t: &Title| t.core.split(' ').any(|w| w.chars().all(|c| c.is_ascii_digit()));
        best = best.min(if in_name(a) != in_name(b) { 0.7 } else { 0.85 });
    }
    (best, romanized)
}

/// Whether the shorter name, of three words or more, stands whole inside the longer.
fn holds(a: &str, b: &str) -> bool {
    let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    short.split(' ').count() >= 3 && format!(" {long} ").contains(&format!(" {short} "))
}

fn album_likeness(a: &str, b: &str) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    // "Burial - Single" and "Burial EP" are both "Burial".
    let bare = |s: &str| -> String {
        let s = s.trim();
        let end = [" - single", " - ep", " ep"]
            .iter()
            .find_map(|t| {
                let at = s.len().checked_sub(t.len())?;
                s.get(at..)?.eq_ignore_ascii_case(t).then_some(at)
            })
            .filter(|&at| at > 0);
        s[..end.unwrap_or(s.len())].to_string()
    };
    let (a, b) = (&bare(a), &bare(b));
    let (ta, tb) = (title::parse(a), title::parse(b));
    let (across, _) = similarity_across_scripts(&title::plain_name(a), &title::plain_name(b));
    // "Les Chants Magnétiques / Magnetic Fields" is "Magnetic Fields".
    let (short, long) = if ta.core.len() <= tb.core.len() { (&ta.core, &tb.core) } else { (&tb.core, &ta.core) };
    let inside = short.contains(' ') && format!(" {long} ").contains(&format!(" {short} "));
    similarity(&ta.core, &tb.core).max(across).max(if inside { SAME_TITLE } else { 0.0 })
}

/// "Live at Wembley", "MTV Unplugged", "Song (Live)": an album recorded in concert. Never "Live Through This".
fn is_live_album(album: &str) -> bool {
    let folded = format!(" {} ", fold(album));
    [
        " live at ",
        " live from ",
        " live in ",
        " live on ",
        " unplugged ",
        " in concert ",
        " en vivo ",
        " ao vivo ",
        " en concert ",
        " en directo ",
        " dal vivo ",
        " live lounge ",
        " itunes festival ",
        " mtv ",
        " concert tour ",
        " world tour ",
        " dome live ",
        " broadcast ",
        " broadcasts ",
        " live 19",
        " live 20",
        " tour 19",
        " tour 20",
        "ライブ",
        "演唱会",
        "演唱會",
        "концерт ",
    ]
    .iter()
    .any(|p| folded.contains(p))
        || title::parse(album).versions.contains(&Version::Live)
}

fn same_version(source: &Song, candidate: &Song, a: &Title, b: &Title, gap: Option<u64>) -> Fit {
    let tight = gap.is_some_and(|g| g <= TIGHT_MS);
    let (mut va, mut vb) = (a.versions.clone(), b.versions.clone());
    let (album_a, album_b) = (is_live_album(&source.album), is_live_album(&candidate.album));
    let concert = |v: &BTreeSet<Version>| v.contains(&Version::Live) || v.contains(&Version::Unplugged);

    let mut fit = Fit::Same;
    // One side names the concert in the title, the other only in the album.
    if concert(&va) != concert(&vb) {
        let told_by_album = if concert(&va) { album_b } else { album_a };
        if told_by_album {
            for v in [&mut va, &mut vb] {
                v.remove(&Version::Live);
                v.remove(&Version::Unplugged);
            }
        } else if gap.is_some_and(|g| g <= 2_000) && album_likeness(&source.album, &candidate.album) >= SAME_TITLE {
            // "Alive 2007" is a concert its name does not give away. The album could also hold both takes.
            for v in [&mut va, &mut vb] {
                v.remove(&Version::Live);
            }
            fit = Fit::Unsure;
        }
    } else if !concert(&va) && album_a != album_b && !source.album.is_empty() && !candidate.album.is_empty() {
        fit = if tight { Fit::Unsure } else { Fit::Different };
    }
    // "Unplugged" is both live and acoustic, and services pick either word.
    if va.contains(&Version::Unplugged) != vb.contains(&Version::Unplugged) {
        for v in [&mut va, &mut vb] {
            v.remove(&Version::Unplugged);
            v.remove(&Version::Live);
            v.remove(&Version::Acoustic);
        }
    }
    // "Live Acoustic" against "Acoustic": the same take when the length says so.
    if va != vb {
        let differ: Vec<_> = va.symmetric_difference(&vb).copied().collect();
        let shared = va.intersection(&vb).next().is_some();
        if shared
            && tight
            && differ.iter().all(|v| {
                matches!(v, Version::Live | Version::Acoustic | Version::Piano | Version::Reverb | Version::Orchestral)
            })
        {
            fit = fit.min(Fit::Unsure);
        } else {
            return Fit::Different;
        }
    }
    if !va.is_empty() {
        let named = |t: &Title| !t.details.is_empty();
        let shared = a.details.iter().any(|x| b.details.iter().any(|y| similarity(x, y) >= SAME_NAME));
        match (named(a), named(b)) {
            // Two remixers, two venues, two languages.
            (true, true) if !shared => return Fit::Different,
            (true, false) | (false, true) if !tight => fit = fit.min(Fit::Unsure),
            (true, false) | (false, true) if va.contains(&Version::Remix) || va.contains(&Version::Translated) => {
                fit = fit.min(Fit::Unsure)
            }
            _ => {}
        }
    }
    let cut_differs = a.edit != b.edit || a.extended != b.extended || a.unnamed_version != b.unnamed_version;
    if cut_differs {
        fit = match gap {
            Some(g) if g <= EDITION_MS => fit,
            Some(g) if g > FAR_MS => Fit::Different,
            _ => fit.min(Fit::Unsure),
        };
    }
    fit
}

/// Karaoke, tribute and music-box copies, which borrow the song's name and often its exact length.
fn imitates(song: &Song) -> bool {
    let holds = |text: &str, words: &[&str]| {
        let folded = format!(" {} ", fold(text));
        words.iter().any(|w| if w.is_ascii() { folded.contains(&format!(" {w} ")) } else { folded.contains(w) })
    };
    const ANYWHERE: &[&str] = &[
        "karaoke",
        "カラオケ",
        "オルゴール",
        "原曲歌手",
        "노래방",
        "music box",
        "in the style of",
        "made famous by",
        "originally performed by",
        "tribute to",
        "lullaby renditions",
        "lullaby versions",
    ];
    const PERFORMER: &[&str] = &[
        "tribute",
        "cover band",
        "covers band",
        "vitamin string quartet",
        "rockabye baby",
        "sing king",
        "ameritz",
        "party tyme",
        "the hit crew",
    ];
    holds(&song.title, ANYWHERE)
        || holds(&song.album, ANYWHERE)
        || song.artists.iter().any(|a| holds(a, ANYWHERE) || holds(a, PERFORMER))
}

/// Names that say nothing about who performs.
fn is_placeholder(name: &str) -> bool {
    matches!(
        name,
        "" | "various artists" | "various" | "unknown artist" | "unknown" | "soundtrack" | "original soundtrack"
    )
}

struct Names {
    /// The lead as written, and its parts when it reads as several names.
    lead: Vec<String>,
    /// Everyone credited, as written and in parts.
    all: Vec<String>,
}

fn names(song: &Song, title: &Title) -> Names {
    let spell = |field: &String| -> Vec<String> {
        let mut out = vec![field.clone()];
        let parts = split_names(field);
        if parts.len() > 1 {
            out.extend(parts);
        }
        out
    };
    let credited: Vec<&String> = song.artists.iter().filter(|a| !is_placeholder(&fold(a))).collect();
    let mut all: Vec<String> = credited.iter().flat_map(|a| spell(a)).collect();
    all.extend(title.guests.iter().cloned());
    Names { lead: credited.first().map(|a| spell(a)).unwrap_or_default(), all }
}

#[cfg(test)]
mod tests;

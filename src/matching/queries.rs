//! What to ask a search for, most telling first.

use super::Song;
use super::text::{fold, has_other_script, romanize};
use super::title::{Title, plain_name};

/// Tidal refuses longer searches.
const LONGEST: usize = 256;

/// The searches worth trying for a song. Stop at the first that brings a sure match.
pub fn queries(song: &Song) -> Vec<String> {
    let name = plain_name(&song.title);
    let version = Title::version_words(&song.title);
    let lead = song.artists.first().map(String::as_str).unwrap_or_default();
    let mut out: Vec<String> = Vec::new();
    let mut add = |parts: &[&str]| {
        let query = parts.iter().flat_map(|p| p.split_whitespace()).collect::<Vec<_>>().join(" ");
        let query: String = query.chars().take(LONGEST).collect();
        if !query.is_empty() && !out.iter().any(|q| q.eq_ignore_ascii_case(&query)) {
            out.push(query);
        }
    };
    add(&[&name, &version, lead]);
    // The same without accents and signs, for a search that takes them literally.
    let (plain_words, plain_lead) = (fold(&name), fold(lead));
    if plain_words != name.to_lowercase() || plain_lead != lead.to_lowercase() {
        add(&[&plain_words, &fold(&version), &plain_lead]);
    }
    if has_other_script(&name) || has_other_script(lead) {
        add(&[&romanize(&name), &romanize(lead)]);
    }
    // The other service may credit another of the artists, or keep the subtitle in the name.
    if let Some(second) = song.artists.get(1) {
        add(&[&name, &version, second]);
    }
    if !song.album.is_empty() {
        add(&[&name, &plain_name(&song.album)]);
    }
    if fold(&song.title) != plain_words {
        add(&[&song.title, lead]);
    }
    add(&[&name, &version]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asks_for_the_version_and_drops_the_decorations() {
        let song = |title: &str, artists: &[&str], album: &str| Song {
            title: title.into(),
            artists: artists.iter().map(|a| a.to_string()).collect(),
            album: album.into(),
            ..Song::default()
        };
        assert_eq!(
            queries(&song("Creep", &["Radiohead"], "Pablo Honey")),
            ["Creep Radiohead", "Creep Pablo Honey", "Creep"]
        );
        assert_eq!(
            queries(&song("Don't Stop Me Now - Remastered 2011", &["Queen"], ""))[..2],
            ["Don't Stop Me Now Queen", "dont stop me now queen"]
        );
        assert_eq!(queries(&song("Ritual (Tiësto Remix)", &["Someone"], ""))[0], "Ritual Tiësto Remix Someone");
        assert_eq!(queries(&song("Группа крови", &["Кино"], ""))[1], "gruppa krovi kino");
        assert!(queries(&song(&"long ".repeat(100), &["X"], "")).iter().all(|q| q.chars().count() <= 256));
    }
}

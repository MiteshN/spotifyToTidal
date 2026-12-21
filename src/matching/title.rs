//! Takes a title apart: the song's name, who else sings, and which recording of it this is.

use std::collections::BTreeSet;

use super::text::fold;

/// Labels that mean another recording. Two titles must agree on these to be the same song.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Version {
    Live,
    Acoustic,
    Unplugged,
    Remix,
    Instrumental,
    Karaoke,
    Cover,
    Demo,
    SpedUp,
    Slowed,
    Reverb,
    EightD,
    Acapella,
    Orchestral,
    Piano,
    Rerecorded,
    LoFi,
    Reprise,
    Translated,
    Alternate,
}

#[derive(Clone, Debug, Default)]
pub struct Title {
    /// The name with everything recognized taken off.
    pub core: String,
    /// Text in brackets or after a dash that is none of the below: "(A Deal With God)".
    pub subtitle: String,
    pub versions: BTreeSet<Version>,
    /// What narrows a version down: the remixer, the venue, the language.
    pub details: BTreeSet<String>,
    pub guests: Vec<String>,
    /// "Radio Edit": the same recording cut shorter, told apart by length.
    pub edit: bool,
    /// "Extended Mix": the same recording made longer, told apart by length.
    pub extended: bool,
    /// Another "… Version" we have no name for.
    pub unnamed_version: bool,
    pub remaster: bool,
}

use Version::*;

/// Phrases, folded, that name a version. Checked inside brackets and dash tails only.
const VERSIONS: &[(Version, &[&str])] = &[
    (
        Live,
        &[
            "live",
            "en vivo",
            "ao vivo",
            "dal vivo",
            "en directo",
            "en direct",
            "en concierto",
            "en concert",
            "in concert",
            "in concerto",
            "konzert",
            "concert",
            "canli",
            "na zywo",
            "zivo",
            "uzivo",
            "session",
            "sessions",
            "live lounge",
            "on tour",
            "on stage",
            "festival",
            "ライブ",
            "라이브",
            "现场",
            "現場",
            "演唱会",
            "演唱會",
            "концерт",
            "живой",
        ],
    ),
    (Unplugged, &["unplugged"]),
    (
        Acoustic,
        &[
            "acoustic",
            "acustico",
            "acustica",
            "acustic",
            "akustik",
            "akustisch",
            "akustische",
            "akustikversion",
            "acoustique",
            "akoestisch",
            "akustyczna",
            "stripped",
            "アコースティック",
            "어쿠스틱",
            "акустика",
        ],
    ),
    (
        Karaoke,
        &[
            "karaoke",
            "カラオケ",
            "노래방",
            "in the style of",
            "made famous by",
            "originally performed by",
            "backing track",
        ],
    ),
    (
        Instrumental,
        &[
            "instrumental",
            "instrumentale",
            "instrumentaal",
            "instrumentals",
            "インスト",
            "インストゥルメンタル",
            "伴奏",
            "off vocal",
        ],
    ),
    (Cover, &["cover", "tribute"]),
    (Demo, &["demo", "demos", "rough mix"]),
    (SpedUp, &["sped up", "speed up", "nightcore", "spedup"]),
    (Slowed, &["slowed", "chopped and screwed"]),
    (Reverb, &["reverb"]),
    (EightD, &["8d", "8d audio", "binaural"]),
    (Acapella, &["acapella", "a cappella", "acappella", "a capella"]),
    (Orchestral, &["orchestral", "orchestra", "symphonic"]),
    (Piano, &["piano"]),
    (LoFi, &["lofi", "lo fi"]),
    (Rerecorded, &["re recorded", "rerecorded", "re recording", "rerecording"]),
    (Reprise, &["reprise"]),
    (Alternate, &["alternate", "alternative", "alt", "outtake", "early take", "early version", "unreleased take"]),
    (
        Remix,
        &[
            "remix",
            "remixed",
            "rmx",
            "remezcla",
            "rework",
            "bootleg",
            "mashup",
            "flip",
            "vip",
            "vip mix",
            "dub",
            "リミックス",
            "리믹스",
            "ремикс",
        ],
    ),
];

const LANGUAGES: &[&str] = &[
    "english",
    "spanish",
    "french",
    "german",
    "italian",
    "portuguese",
    "japanese",
    "korean",
    "chinese",
    "mandarin",
    "cantonese",
    "spanglish",
    "espanol",
    "ingles",
    "arabic",
    "hindi",
    "turkish",
    "russian",
    "hebrew",
    "dutch",
    "swedish",
    "simlish",
];

/// Words that say nothing about who remixed a song or where it was played.
const FILLER: &[&str] = &[
    "remix",
    "remixed",
    "rmx",
    "remezcla",
    "rework",
    "bootleg",
    "mashup",
    "flip",
    "vip",
    "dub",
    "mix",
    "edit",
    "version",
    "ver",
    "versione",
    "versao",
    "radio",
    "extended",
    "original",
    "club",
    "official",
    "full",
    "short",
    "long",
    "main",
    "album",
    "single",
    "clean",
    "explicit",
    "dirty",
    "edition",
    "by",
    "and",
    "x",
    "vs",
    "the",
    "a",
    "an",
    "of",
    "at",
    "in",
    "from",
    "on",
    "de",
    "del",
    "la",
    "el",
    "en",
    "live",
    "recorded",
    "remaster",
    "remastered",
    "video",
    "audio",
    "track",
    "bonus",
    "deluxe",
    "new",
    "mixed",
    "vivo",
    "ao",
    "dal",
    "canli",
    "concert",
    "session",
    "sessions",
    "acoustic",
    "unplugged",
    "instrumental",
    "demo",
    "stereo",
    "mono",
    "digital",
];

/// Labels that leave the recording the same: masters, releases and shop decorations.
const SAME_RECORDING: &[&str] = &[
    "remaster",
    "remastered",
    "remasterizado",
    "remasterizada",
    "remasterise",
    "remasterisee",
    "remasterisiert",
    "rimasterizzato",
    "rimasterizzata",
    "リマスター",
    "mono",
    "stereo",
    "deluxe",
    "bonus",
    "explicit",
    "clean",
    "official",
    "original",
    "album",
    "single",
    "ep",
    "lp",
    "video",
    "audio",
    "lyric",
    "lyrics",
    "visualizer",
    "hd",
    "hq",
    "4k",
    "soundtrack",
    "ost",
    "score",
    "digital",
    "main",
    "full",
    "studio",
    "standard",
    "theatrical",
    "motion picture",
    "anniversary",
    "edition",
    "japan",
    "japanese bonus",
    "hidden track",
    "interlude version",
    "dirty",
];

pub fn parse(raw: &str) -> Title {
    let mut title = Title::default();
    let (base, segments) = split_segments(raw);
    let (base, tail_guests) = cut_credit(&base);
    add_names(&mut title.guests, &tail_guests);
    title.core = numbered(&base);
    let mut subtitle = Vec::new();
    for segment in segments {
        if let Some(rest) = classify(&mut title, &segment) {
            subtitle.push(rest);
        }
    }
    title.subtitle = subtitle.join(" ");
    if title.core.is_empty() {
        title.core = std::mem::take(&mut title.subtitle);
    }
    if title.core.is_empty() {
        title.core = fold(raw);
    }
    title
}

impl Title {
    /// The name with its subtitle.
    pub fn full(&self) -> String {
        if self.subtitle.is_empty() { self.core.clone() } else { format!("{} {}", self.core, self.subtitle) }
    }

    /// The words to add to a search so it finds this version and not the ordinary one.
    pub fn version_words(raw: &str) -> String {
        let mut words = Vec::new();
        for segment in split_segments(raw).1 {
            let (label, _) = cut_credit(&segment);
            let mut probe = Title::default();
            classify(&mut probe, &label);
            if !probe.versions.is_empty() {
                words.push(label.trim().to_string());
            }
        }
        words.join(" ")
    }
}

/// The song's name as written, for searching: no brackets, dash tails or guests.
pub fn plain_name(raw: &str) -> String {
    let (base, _) = split_segments(raw);
    let base = cut_credit(&base).0;
    let base = base.trim();
    if base.is_empty() { raw.trim().to_string() } else { base.to_string() }
}

/// Reads one bracket or dash tail. Returns its folded text when it is part of the name.
fn classify(title: &mut Title, segment: &str) -> Option<String> {
    let (label, guests) = cut_credit(segment);
    add_names(&mut title.guests, &guests);
    let text = fold(&label);
    if text.is_empty() {
        return None;
    }
    let first = text.split(' ').next().unwrap_or_default();
    if matches!(first, "prod" | "produced") {
        return None;
    }
    let has = |phrase: &str| contains_phrase(&text, phrase);
    let words: Vec<&str> = text.split(' ').collect();

    let mut found = false;
    for (version, phrases) in VERSIONS {
        if phrases.iter().any(|p| has(p)) {
            title.versions.insert(*version);
            found = true;
        }
    }
    // "Taylor's Version": the same artist recorded it again.
    if !found && has("version") && label.to_lowercase().replace('’', "'").contains("'s version") {
        title.versions.insert(Rerecorded);
        found = true;
    }
    if has("remaster")
        || words.iter().any(|w| w.starts_with("remaster") || w.starts_with("rimasteriz"))
        || has("リマスター")
    {
        title.remaster = true;
        if !found {
            return None;
        }
    }
    let named: Vec<&str> =
        words.iter().copied().filter(|w| !FILLER.contains(w) && !SAME_RECORDING.contains(w) && !is_year(w)).collect();
    if found {
        title.details.extend(named.iter().map(|w| w.to_string()));
        return None;
    }
    if let Some(language) = words.iter().find(|w| LANGUAGES.contains(w))
        && (has("version") || has("ver") || has("versione") || words.len() == 1)
    {
        title.versions.insert(Translated);
        title.details.insert(language.to_string());
        return None;
    }
    if first == "from" || has("motion picture") || has("soundtrack") || has("bonus track") || has("theme from") {
        return None;
    }
    let is_mix = has("mix") || has("edit") || has("version") || has("ver") || has("versione") || has("cut");
    if is_mix {
        let long = ["extended", "club", "12", "long", "maxi", "uncut"].iter().any(|w| has(w));
        let short = ["radio", "short", "edit", "video", "tv size", "tv"].iter().any(|w| has(w));
        let unnamed =
            named.iter().all(|w| ["12", "7", "inch", "maxi", "uncut", "tv", "size", "cut", "dance"].contains(w));
        if (has("mix") || has("edit")) && !unnamed {
            title.versions.insert(Remix);
            title.details.extend(named.iter().map(|w| w.to_string()));
        } else if long {
            title.extended = true;
        } else if short {
            title.edit = true;
        } else if !unnamed {
            title.unnamed_version = true;
        }
        return None;
    }
    if has("extended") {
        title.extended = true;
        return None;
    }
    if words.iter().all(|w| SAME_RECORDING.contains(w) || FILLER.contains(w) || is_year(w))
        && !words.iter().all(|w| is_year(w))
    {
        return None;
    }
    Some(numbered(&label))
}

fn is_year(word: &str) -> bool {
    word.len() == 4 && word.chars().all(|c| c.is_ascii_digit()) && (word.starts_with("19") || word.starts_with("20"))
}

/// Whole-word search in folded text. Scripts written without spaces match anywhere.
fn contains_phrase(text: &str, phrase: &str) -> bool {
    if !phrase.is_ascii() {
        return text.contains(phrase);
    }
    text.match_indices(phrase).any(|(i, _)| {
        let end = i + phrase.len();
        (i == 0 || text.as_bytes()[i - 1] == b' ') && (end == text.len() || text.as_bytes()[end] == b' ')
    })
}

/// Splits "Name (one) [two] - three" into the name and its parts. A bracket that opens the title
/// belongs to the name: "(I Can't Get No) Satisfaction".
fn split_segments(raw: &str) -> (String, Vec<String>) {
    let raw = &bracket_dashes(raw);
    let mut base = String::new();
    let mut segments = Vec::new();
    let mut current: Option<String> = None;
    let mut depth = 0usize;
    let mut bracket = String::new();
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '(' | '[' | '{' | '（' | '【' | '「' if depth > 0 || closes(&chars, i) => {
                depth += 1;
                if depth > 1 {
                    bracket.push(' ');
                }
            }
            ')' | ']' | '}' | '）' | '】' | '」' if depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    let inner = std::mem::take(&mut bracket);
                    let opens_title = base.trim().is_empty() && current.is_none();
                    if opens_title
                        && chars[i + 1..].iter().any(|c| c.is_alphanumeric())
                        && cut_credit(&inner).1.is_empty()
                    {
                        base.push_str(&inner);
                        base.push(' ');
                    } else {
                        segments.push(inner);
                    }
                } else {
                    bracket.push(' ');
                }
            }
            _ if depth > 0 => bracket.push(c),
            '-' | '–' | '—' | '~' | '/'
                if i > 0
                    && chars[i - 1].is_whitespace()
                    && chars.get(i + 1).is_some_and(|c| c.is_whitespace())
                    && !base.trim().is_empty() =>
            {
                if c == '/' && current.is_none() {
                    base.push(c);
                } else if let Some(done) = current.replace(String::new()) {
                    segments.push(done);
                }
            }
            _ => match &mut current {
                Some(tail) => tail.push(c),
                None => base.push(c),
            },
        }
        i += 1;
    }
    segments.extend(current);
    segments.retain(|s| !s.trim().is_empty());
    (base, segments)
}

/// Japanese releases fence labels with dashes or waves: "Song -Demo Version-", "Song 〜Theme〜".
fn bracket_dashes(raw: &str) -> String {
    let text = raw.trim_end();
    for fence in ['-', '~', '〜', '～'] {
        let Some(body) = text.strip_suffix(fence) else {
            continue;
        };
        let open = body.char_indices().rfind(|&(i, c)| {
            c == fence
                && body[..i].ends_with(char::is_whitespace)
                && body[i + c.len_utf8()..].starts_with(|n: char| !n.is_whitespace())
        });
        if let Some((i, c)) = open {
            return format!("{}({})", &body[..i], &body[i + c.len_utf8()..]);
        }
    }
    raw.to_string()
}

fn closes(chars: &[char], open: usize) -> bool {
    let close = match chars[open] {
        '(' => ')',
        '[' => ']',
        '{' => '}',
        '（' => '）',
        '【' => '】',
        _ => '」',
    };
    chars[open..].contains(&close)
}

/// Cuts "… feat. Someone" off a text. Text that opens with "with" or its translations is all credit.
fn cut_credit(text: &str) -> (String, String) {
    let words: Vec<&str> = text.split_whitespace().collect();
    for (i, word) in words.iter().enumerate() {
        let w = word.to_lowercase();
        let w = w.trim_matches(|c: char| c == '.' || c == ':');
        let always = matches!(w, "feat" | "ft" | "featuring" | "w/");
        let opening = i == 0 && matches!(w, "with" | "con" | "avec" | "mit" | "com");
        if (always || opening) && i + 1 < words.len() {
            // "Remix feat. X - Live" keeps what follows the dash; tails are split off before this.
            return (words[..i].join(" "), words[i + 1..].join(" "));
        }
    }
    (text.to_string(), String::new())
}

pub fn add_names(names: &mut Vec<String>, field: &str) {
    for name in split_names(field) {
        if !names.contains(&name) {
            names.push(name);
        }
    }
}

/// "A, B & C" as its names.
pub fn split_names(field: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    let spaced = field.replace([',', ';', '、', '，'], " , ");
    for word in spaced.split_whitespace() {
        let lower = word.to_lowercase();
        if matches!(
            lower.as_str(),
            "," | "&"
                | "+"
                | "/"
                | "x"
                | "×"
                | "and"
                | "y"
                | "e"
                | "et"
                | "und"
                | "vs"
                | "vs."
                | "feat."
                | "ft."
                | "with"
        ) && !current.is_empty()
        {
            names.push(current.join(" "));
            current.clear();
        } else if lower != "," {
            current.push(word);
        }
    }
    if !current.is_empty() {
        names.push(current.join(" "));
    }
    names
}

/// Folds a name and writes its numbering one way: "Pt. IV", "Part 4" and "4" all end as "4".
fn numbered(text: &str) -> String {
    let mut spaced = String::new();
    for word in text.split_whitespace() {
        // "I. Allegro" and "IV: Finale" number a movement.
        let stem = word.trim_start_matches(['(', '[']).trim_end_matches(['.', ':', ')']);
        let marked = word.len() > stem.len() && !stem.is_empty();
        match roman(stem) {
            Some(n) if marked && stem.chars().all(|c| c.is_ascii_uppercase()) => spaced.push_str(&n.to_string()),
            _ => spaced.push_str(word),
        }
        spaced.push(' ');
    }
    let folded = fold(&spaced);
    let words: Vec<&str> = folded.split(' ').collect();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < words.len() {
        let next = words.get(i + 1).and_then(|w| number(w));
        match (words[i], next) {
            ("pt" | "pts" | "part" | "parts" | "parte" | "partie" | "teil", Some(n)) => {
                out.push(n);
                i += 1;
                // "Pts. I-V" and "Parts 1 & 2" name several.
                while let Some(n) = words.get(i + 1).and_then(|w| number(w)) {
                    out.push(n);
                    i += 1;
                }
            }
            // Digits only: "Ain't Got No / I Got Life" has no number.
            ("no" | "nr" | "num" | "number" | "n", Some(n))
                if words[i + 1].starts_with(|c: char| c.is_ascii_digit()) =>
            {
                out.push(format!("no {n}"));
                i += 1;
            }
            ("vol" | "volume", Some(n)) => {
                out.push(format!("vol {n}"));
                i += 1;
            }
            (w, _) => match roman(w) {
                Some(n) if w.len() >= 2 && n < 40 && !matches!(w, "mi" | "di" | "xi" | "xx" | "xxx") => {
                    out.push(n.to_string())
                }
                _ => out.push(w.to_string()),
            },
        }
        i += 1;
    }
    out.join(" ")
}

/// "V" as "5": a lone letter that may be a number.
pub fn single_numeral(word: &str) -> Option<String> {
    (word.len() == 1).then(|| roman(word)).flatten().map(|n| n.to_string())
}

fn number(word: &str) -> Option<String> {
    if word.chars().all(|c| c.is_ascii_digit()) && !word.is_empty() {
        return Some(word.trim_start_matches('0').to_string()).filter(|w| !w.is_empty());
    }
    roman(word).map(|n| n.to_string())
}

/// The value of a Roman numeral up to 89, or nothing when the letters are not one.
fn roman(word: &str) -> Option<u32> {
    let value = |c| match c {
        'i' => Some(1),
        'v' => Some(5),
        'x' => Some(10),
        'l' => Some(50),
        _ => None,
    };
    let digits: Vec<u32> = word.to_lowercase().chars().map(value).collect::<Option<_>>()?;
    let mut total = 0i32;
    for (i, &d) in digits.iter().enumerate() {
        total += if digits.get(i + 1).is_some_and(|&n| n > d) { -(d as i32) } else { d as i32 };
    }
    let mut rest = u32::try_from(total).ok().filter(|&n| n > 0 && n < 90)?;
    let mut spelled = String::new();
    for (n, s) in [(50, "l"), (40, "xl"), (10, "x"), (9, "ix"), (5, "v"), (4, "iv"), (1, "i")] {
        while rest >= n {
            spelled.push_str(s);
            rest -= n;
        }
    }
    (spelled == word.to_lowercase()).then_some(total as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core(t: &str) -> String {
        parse(t).core
    }

    #[test]
    fn decorations_leave_the_name() {
        for (raw, want) in [
            ("Bohemian Rhapsody - Remastered 2011", "bohemian rhapsody"),
            ("Get Lucky (feat. Pharrell Williams & Nile Rodgers)", "get lucky"),
            ("Despacito feat. Justin Bieber", "despacito"),
            ("Shallow (From \"A Star Is Born\")", "shallow"),
            ("(I Can't Get No) Satisfaction - Mono", "i cant get no satisfaction"),
            ("Oxygène, Pt. 4", "oxygene 4"),
            ("Oxygène (Part IV)", "oxygene"),
            ("Live Forever", "live forever"),
            ("Song (prod. Someone)", "song"),
            ("Ain't Got No / I Got Life", "aint got no i got life"),
            ("Prelude No. 4", "prelude no 4"),
        ] {
            assert_eq!(core(raw), want, "{raw}");
        }
        assert_eq!(parse("Oxygène (Part IV)").full(), "oxygene 4");
        assert_eq!(parse("Running Up That Hill (A Deal With God)").subtitle, "a deal with god");
    }

    #[test]
    fn versions_are_read_from_labels_only() {
        let versions = |t: &str| parse(t).versions.into_iter().collect::<Vec<_>>();
        assert_eq!(versions("Live Forever - Remastered"), vec![]);
        assert_eq!(versions("Hurt - Live at Wembley"), vec![Live]);
        assert_eq!(versions("Canción (Acústico)"), vec![Acoustic]);
        assert_eq!(versions("Şarkı (Canlı)"), vec![Live]);
        assert_eq!(versions("曲 (ライブ)"), vec![Live]);
        assert_eq!(versions("Love Story (Taylor’s Version)"), vec![Rerecorded]);
        assert_eq!(versions("Levels - Skrillex Remix"), vec![Remix]);
        assert_eq!(versions("Song (Kygo Edit)"), vec![Remix]);
        assert_eq!(versions("Song - Radio Edit"), vec![]);
        assert_eq!(versions("Song (Original Mix)"), vec![]);
        assert_eq!(versions("Song (2019 Mix)"), vec![]);
        assert_eq!(versions("Simple And Clean -PLANITb Remix-"), vec![Remix]);
        assert_eq!(versions("Not Today -Japanese ver.-"), vec![Translated]);
        assert_eq!(versions("Song (Slowed + Reverb)"), vec![Slowed, Reverb]);
        assert_eq!(versions("Song (Spanish Version)"), vec![Translated]);
        assert!(parse("Song - Radio Edit").edit);
        assert!(parse("Song (Extended Mix)").extended);
    }

    #[test]
    fn details_name_the_remixer_and_the_venue() {
        let details = |t: &str| parse(t).details.into_iter().collect::<Vec<_>>();
        assert_eq!(details("Ritual (Tiësto Remix)"), vec!["tiesto"]);
        assert_eq!(details("Song - Live at Wembley Stadium, 1986"), vec!["stadium", "wembley"]);
        assert_eq!(details("Song (Remix)"), Vec::<String>::new());
    }

    #[test]
    fn search_words() {
        assert_eq!(plain_name("Don't Stop Me Now - Remastered 2011"), "Don't Stop Me Now");
        assert_eq!(plain_name("I Don't Care (with Justin Bieber)"), "I Don't Care");
        assert_eq!(Title::version_words("Ritual (Tiësto Remix) [feat. X]"), "Tiësto Remix");
        assert_eq!(Title::version_words("Song - 2011 Remaster"), "");
    }
}

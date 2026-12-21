//! Pairs that are, may be, or are not the same recording.

use super::*;
use Confidence::{Check, Sure};

/// "Title | Artist; Artist | Album | seconds | ISRC", the end optional.
fn song(text: &str) -> Song {
    let mut part = text.split('|').map(str::trim);
    let mut next = || part.next().unwrap_or_default().to_string();
    Song {
        title: next(),
        artists: next().split("; ").filter(|a| !a.is_empty()).map(str::to_string).collect(),
        album: next(),
        duration_ms: next().parse::<u64>().ok().map(|s| s * 1000),
        isrc: Some(next()).filter(|i| !i.is_empty()),
        ..Song::default()
    }
}

#[track_caller]
fn expect(want: Option<Confidence>, pairs: &[(&str, &str)]) {
    let matcher = Matcher::default();
    for (a, b) in pairs {
        let (x, y) = (song(a), song(b));
        for (from, to) in [(&x, &y), (&y, &x)] {
            let got = matcher.compare(from, to);
            assert_eq!(got.map(|v| v.confidence), want, "\n  {a}\n  {b}\n  {got:?}");
        }
    }
}

#[test]
fn the_same_song_written_differently() {
    expect(
        Some(Sure),
        &[
            ("Creep | Radiohead | Pablo Honey | 238", "Creep | Radiohead | Pablo Honey | 239"),
            (
                "Don't Stop Me Now - Remastered 2011 | Queen | Jazz | 209",
                "Don’t Stop Me Now | Queen | Greatest Hits | 211",
            ),
            (
                "Get Lucky (feat. Pharrell Williams & Nile Rodgers) | Daft Punk; Pharrell Williams; Nile Rodgers | | 369",
                "Get Lucky | Daft Punk | | 369",
            ),
            (
                "Despacito - Remix | Luis Fonsi; Daddy Yankee; Justin Bieber | | 228",
                "Despacito (Remix) [feat. Justin Bieber] | Luis Fonsi; Daddy Yankee | | 228",
            ),
            (
                "Shallow (From \"A Star Is Born\") | Lady Gaga; Bradley Cooper | | 215",
                "Shallow | Lady Gaga & Bradley Cooper | | 216",
            ),
            ("Running Up That Hill (A Deal With God) | Kate Bush | | 300", "Running Up That Hill | Kate Bush | | 298"),
            ("Jóga | Björk | | 305", "Joga | Bjork | | 305"),
            ("M.I.L.F. $ | Fergie | | 163", "MILF $ | Fergie | | 163"),
            ("Oxygène, Pt. 4 | Jean-Michel Jarre | | 254", "Oxygene (Part IV) | Jean-Michel Jarre | | 254"),
            ("Группа крови | Кино | | 285", "Gruppa krovi | Kino | | 285"),
            ("Black Hole Sun | The Soundgarden | | 318", "Black Hole Sun | Soundgarden | | 318"),
            ("des fleurs | Tove Lo; Stromae | ESTRUS | 173", "des fleurs x stromae | Tove Lo | ESTRUS | 172"),
            ("Not Today -Japanese ver.- | BTS | | 234", "Not Today (Japanese ver.) | BTS | | 232"),
        ],
    );
}

#[test]
fn composers_and_translated_names() {
    expect(
        Some(Sure),
        &[(
            "Lady Labyrinth | Ludovico Einaudi | Nightbook | 330",
            "Einaudi: Lady Labyrinth | Ludovico Einaudi | Nightbook (Exclusive) | 330",
        )],
    );
    expect(
        Some(Check),
        &[("ヴィラン | Ado | Adoの歌ってみたアルバム | 200", "Villain | Ado | Ado's Utattemita Album | 199")],
    );
    expect(
        None,
        &[
            ("ヴィラン | Ado | Adoの歌ってみたアルバム | 200", "Dried Flowers | Ado | Ado's Utattemita Album | 288"),
            (
                "Lady Labyrinth | Ludovico Einaudi | Nightbook | 330",
                "Einaudi: The Crane Dance | Ludovico Einaudi | Nightbook | 330",
            ),
        ],
    );
}

#[test]
fn another_recording_of_the_song() {
    expect(
        None,
        &[
            ("Hurt | Johnny Cash | | 218", "Hurt (Live) | Johnny Cash | | 218"),
            ("Layla | Eric Clapton | | 280", "Layla (Acoustic) | Eric Clapton | | 281"),
            ("Levels | Avicii | | 200", "Levels - Skrillex Remix | Avicii | | 200"),
            ("Levels - Skrillex Remix | Avicii | | 280", "Levels - Cazzette Remix | Avicii | | 280"),
            ("Love Story | Taylor Swift | | 235", "Love Story (Taylor's Version) | Taylor Swift | | 236"),
            ("Hello | Adele | | 295", "Hello (Instrumental) | Adele | | 295"),
            ("Hello | Adele | | 295", "Hello (Sped Up) | Adele | | 240"),
            ("Song | Artist | | 200", "Song (Karaoke Version) | Artist | | 200"),
            ("Fix You - Live at Glastonbury | Coldplay | | 300", "Fix You - Live in Buenos Aires | Coldplay | | 300"),
            ("Yellow | Coldplay | Parachutes | 266", "Yellow | Coldplay | Live in Buenos Aires | 290"),
            ("Encore (English Version) | YOASOBI | | 271", "Encore | YOASOBI | | 271"),
        ],
    );
}

#[test]
fn another_song_or_performer() {
    expect(
        None,
        &[
            ("Creep | Radiohead | | 238", "Creep | TLC | | 238"),
            (
                "Oxygène, Pt. 4 | Jean-Michel Jarre | Oxygène | 254",
                "Oxygène, Pt. 5 | Jean-Michel Jarre | Oxygène | 254",
            ),
            ("Prelude No. 1 | Glenn Gould | Bach | 120", "Prelude No. 2 | Glenn Gould | Bach | 120"),
            ("Song | Blur | | 122", "Song 2 | Blur | | 122"),
            ("One | Metallica | | 447", "One | U2 | | 276"),
            ("恋風 | 幾田りら | 恋風 | 182", "恋風 (ガイド無しカラオケ) [原曲歌手:幾田りら] | 歌っちゃ王 | 恋風 | 182"),
            ("In Limbo | Radiohead | Kid A | 211", "In Limbo | Vitamin String Quartet | Kid A | 212"),
            ("Time | Pink Floyd | | 413", "Time | Pink Floyd | | 220"),
        ],
    );
}

#[test]
fn doubtful_pairs_ask() {
    expect(
        Some(Check),
        &[
            // Another cut, or a live take nobody labelled.
            ("Something About Us | Daft Punk | | 221", "Something About Us | Daft Punk | Discovery | 232"),
            ("One Last Kiss | 宇多田ヒカル | BADモード | 250", "One Last Kiss | Hikaru Utada | One Last Kiss | 249"),
            ("내 방을 여행하는 법 | BTS | BE | 222", "Fly To My Room | BTS | BE | 222"),
            (
                "Around the World (Live) | Daft Punk | Alive 2007 | 343",
                "Around the World | Daft Punk | Alive 2007 | 342",
            ),
            ("Song (Remix) | Artist | | 200", "Song (Someone Remix) | Artist | | 200"),
            ("Jackpot (feat. One) | Artist | | 200", "Jackpot (feat. Two) | Artist | | 200"),
        ],
    );
}

#[test]
fn a_shared_recording_code_settles_spelling_but_not_versions() {
    let code = "GBAYE9200070";
    let with = |text: &str| song(&format!("{text} | {code}"));
    let m = Matcher::default();
    let verdict = |a: &str, b: &str| m.compare(&with(a), &with(b)).map(|v| v.confidence);
    assert_eq!(verdict("初恋 | 宇多田ヒカル | 初恋 | 281", "Hatsukoi | Hikaru Utada | Hatsukoi | 282"), Some(Sure));
    assert_eq!(verdict("Stronger | Kanye West | | 312", "Stronger | Ye | | 312"), Some(Sure));
    assert_eq!(verdict("Hurt | Johnny Cash | | 218", "Hurt (Live) | Johnny Cash | | 260"), None);
    let edit = "I Remember (Strobelight Edit) | deadmau5; Kaskade | Strobelite Seduction | 283";
    assert_eq!(verdict("I Remember | Kaskade; deadmau5 | Strobelite Seduction | 283", edit), Some(Sure));
    assert_eq!(verdict("Hurt | Johnny Cash | | 218", "Good Morning | Somebody Else | | 218"), Some(Check));
}

#[test]
fn a_known_pair_teaches_the_artists_other_name() {
    let mut m = Matcher::default();
    let (a, b) =
        (song("DISTANCE | 宇多田ヒカル | FINAL DISTANCE | 340"), song("DISTANCE | Hikaru Utada | Single | 340"));
    assert_eq!(m.compare(&a, &b).map(|v| v.confidence), Some(Check));
    // Without a shared code nothing is learned.
    m.learn(&a, &b);
    assert_eq!(m.compare(&a, &b).map(|v| v.confidence), Some(Check));
    m.learn(
        &song("Automatic | 宇多田ヒカル | | 315 | JPTO09800110"),
        &song("Automatic | Hikaru Utada | | 315 | JPTO09800110"),
    );
    assert_eq!(m.compare(&a, &b).map(|v| v.confidence), Some(Sure));
}

#[test]
fn artists_in_another_order_teach_nothing() {
    let mut m = Matcher::default();
    m.learn(
        &song("Again | Kaskade; deadmau5 | | 283 | USXXX0000001"),
        &song("Again | deadmau5; Kaskade | | 283 | USXXX0000001"),
    );
    m.learn(&song("Glow | Artist One | | 200 | USXXX0000002"), &song("Glow | Someone Else | | 200 | USXXX0000002"));
    let solo = |artist: &str| song(&format!("Strobe Light | {artist} | | 300"));
    assert_eq!(m.compare(&solo("Kaskade"), &solo("deadmau5")), None);
    assert_eq!(m.compare(&solo("Artist One"), &solo("Someone Else")), None);
}

#[test]
fn covers_that_credit_the_original_artist_ask() {
    let m = Matcher::default();
    let verdict = |a: &str, b: &str| m.compare(&song(a), &song(b)).map(|v| v.confidence);
    let anri = "Remember Summer Days | Anri | Timely!! | 296";
    assert_eq!(verdict(anri, "Remember Summer Days | Shane Mesa; Anri | Remember Summer Days | 293"), Some(Check));
    assert_eq!(verdict(anri, "Remember Summer Days | Someone; Anri | Timely!! | 296"), Some(Sure));
    // The other way round, a service only names the singer.
    assert_eq!(verdict("Verde | J Balvin; Sky | Colores | 143", "Verde | Sky | Hits | 142"), Some(Sure));
}

#[test]
fn a_foreign_guest_does_not_make_the_title_foreign() {
    let hong_kong = "Hong Kong (feat. 王菲季候風) | The Weeknd | Hong Kong | 223";
    expect(None, &[(hong_kong, "Cry For Me | The Weeknd | Hurry Up Tomorrow | 224")]);
}

#[test]
fn the_right_release_wins_among_many() {
    let m = Matcher::default();
    let pick = |source: &str, from: &[&str]| {
        let songs: Vec<Song> = from.iter().map(|c| song(c)).collect();
        m.best(&song(source), &songs).map(|(i, _)| i)
    };
    // The asked-for version beats a better placed ordinary one.
    assert_eq!(
        pick(
            "Fix You (Live) | Coldplay | LeftRightLeftRightLeft | 330",
            &["Fix You | Coldplay | X&Y | 295", "Fix You - Live | Coldplay | LeftRightLeftRightLeft | 331"]
        ),
        Some(1)
    );
    // Between equal names, the closest length and the same album.
    assert_eq!(
        pick(
            "Yellow | Coldplay | Parachutes | 266",
            &[
                "Yellow | Coldplay | Hits | 270",
                "Yellow | Coldplay | Parachutes | 266",
                "Yellow | Coldplay | Hits | 266"
            ]
        ),
        Some(1)
    );
    // Equal in everything: the service's first.
    assert_eq!(pick("A Song | B | | 100", &["A Song | B | | 100", "A Song | B | | 100"]), Some(0));
    assert_eq!(pick("A Song | B | | 100", &[]), None);
}

#[test]
fn explicit_and_playable_copies_are_preferred() {
    let m = Matcher::default();
    let source = Song { explicit: Some(true), ..song("HUMBLE. | Kendrick Lamar | DAMN. | 177") };
    let clean = Song { explicit: Some(false), ..source.clone() };
    let gone = Song { unavailable: true, ..source.clone() };
    assert_eq!(m.best(&source, &[clean.clone(), source.clone()]).unwrap().0, 1);
    assert_eq!(m.best(&source, &[gone.clone(), clean]).unwrap().0, 1);
    assert_eq!(m.best(&source, &[gone]), None);
}

#[test]
fn odd_input_does_not_break_it() {
    let m = Matcher::default();
    let odd = [
        "", "()", "((((", "- - -", "x", "feat.", "feat. X", "???", "🎵", "ー", "(Live)", "[", "~~", " x ", "Pt. ", "İ",
    ];
    for a in odd {
        for b in odd {
            let (a, b) = (song(&format!("{a} | {b}")), song(&format!("{b} | {a}")));
            m.compare(&a, &b);
            queries::queries(&a);
        }
    }
}

//! Whole syncs, from signing in to the finished playlist, against pretend services.

mod fake;

use std::io::Write;
use std::process::{Command, Stdio};

use fake::{Fake, SpotifyList, World, spotify_entry, track};
use serde_json::json;
use spotify_to_tidal::state::{Answer, State};
use spotify_to_tidal::sync::{Options, Screen};
use spotify_to_tidal::watch::Watch;

const SONGS: &[&str] = &[
    "a | Creep | Radiohead | Pablo Honey | 238 | GBAYE9200070",
    // The code is not on Tidal, the song is.
    "b | Don't Stop Me Now - Remastered 2011 | Queen | Jazz | 209 | GBUM71029604",
    // No code at all.
    "c | Группа крови | Кино | Группа крови | 285 | ",
    // Another length: doubtful.
    "d | Something About Us | Daft Punk | Discovery | 221 | XXXXX0000001",
    "e | Not There | Nobody | Nothing | 200 | XXXXX0000002",
    "f | Hurt | Johnny Cash | American IV | 218 | USDJM0200123",
];

const CATALOGUE: &[&str] = &[
    "1 | Creep | Radiohead | Pablo Honey | 239 | GBAYE9200070",
    "2 | Don't Stop Me Now :: 2011 Remaster | Queen | Greatest Hits | 210 | GBUM71000001",
    "20 | Don't Stop Me Now :: Live | Queen | Live Killers | 209 | GBUM71000002",
    "3 | Группа крови | Кино | Группа крови | 285 | RUA000000001",
    "4 | Something About Us | Daft Punk | Discovery | 232 | GBDUW0000001",
    "6 | Hurt | Johnny Cash | American IV | 218 | USDJM0200123",
];

fn all() -> Options {
    Options::default()
}

fn state(fake: &Fake) -> State {
    State::load(&fake.state_file()).unwrap()
}

/// 130 songs, enough for several pages everywhere.
fn many() -> World {
    let songs: Vec<String> =
        (0..130).map(|n| format!("s{n} | Song number {n} | Band {n} | Album | 200 | AAAAA{n:07}")).collect();
    let songs: Vec<&str> = songs.iter().map(String::as_str).collect();
    let mut world = World::new(&songs, &songs);
    for t in &mut world.catalogue {
        t.id = t.id.replace('s', "t");
    }
    // For someone to add on Tidal by hand.
    world.catalogue.push(track("own | Mine | Myself | Me | 100 | XXXXX0000009"));
    world
}

fn in_order(n: usize) -> Vec<String> {
    (0..n).map(|n| format!("t{n}")).collect()
}

#[test]
fn a_first_sync_then_one_with_nothing_to_do() {
    let mut world = World::new(SONGS, CATALOGUE);
    let entries = &mut world.spotify[0].entries;
    entries.push(json!({"is_local": true, "item": {"id": null, "name": "My file", "type": "track", "is_local": true}}));
    entries.push(json!({"is_local": false, "item": {"id": "ep", "name": "A podcast", "type": "episode"}}));
    entries.push(json!({"is_local": false, "item": null}));
    entries.push(spotify_entry(SONGS[0]));
    let fake = Fake::start(world);

    let o = fake.sync_one(all());
    // A song that is in the playlist twice is twice on Tidal too.
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6", "1"]);
    assert_eq!((o.songs, o.added, o.already, o.check, o.missing, o.local), (7, 5, 0, 1, 1, 1));

    fake.forget_log();
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.already, o.check, o.missing), (0, 5, 1, 1));
    // Known answers are not asked for again, and nothing is changed.
    assert_eq!((fake.changes(), fake.count("searchResults"), fake.count("/tracks")), (0, 0, 0));
}

#[test]
fn long_playlists_keep_their_order() {
    let fake = Fake::start(many());
    assert_eq!(fake.sync_one(all()).added, 130);
    assert_eq!(fake.tidal("Mix"), in_order(130));
    // 130 codes in batches of 20, and no searching.
    assert_eq!((fake.count("filter%5Bisrc%5D"), fake.count("searchResults")), (7, 0));
}

#[test]
fn trouble_on_the_way_changes_nothing() {
    for every in [2, 3, 5] {
        let mut world = many();
        world.trouble_every = every;
        world.lose_reply = true;
        let fake = Fake::start(world);
        fake.sync_one(all());
        assert_eq!(fake.tidal("Mix"), in_order(130), "trouble every {every}");
    }
}

#[test]
fn new_songs_land_between_their_neighbours() {
    let fake = Fake::start(many());
    let hidden: Vec<_> = {
        let mut w = fake.world.lock().unwrap();
        let e = &mut w.spotify[0].entries;
        let mut out = vec![e.remove(129)];
        out.extend([e.remove(60), e.remove(0)]);
        out
    };
    fake.sync_one(all());
    {
        let mut w = fake.world.lock().unwrap();
        let e = &mut w.spotify[0].entries;
        for (at, entry) in [0, 60, 129].into_iter().zip(hidden.into_iter().rev()) {
            e.insert(at, entry);
        }
        // Someone added their own song on Tidal.
        w.tidal.values_mut().next().unwrap().items.insert(5, ("mine".into(), "own".into()));
    }
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.already), (3, 127));
    let mut got = fake.tidal("Mix");
    assert_eq!(got.remove(6), "own");
    assert_eq!(got, in_order(130));
}

#[test]
fn an_existing_playlist_of_that_name_is_filled_up() {
    let mut world = World::new(SONGS, CATALOGUE);
    let items = vec![("p6".to_string(), "6".to_string())];
    world.tidal.insert("old".into(), fake::TidalList { name: "Mix".into(), items });
    let fake = Fake::start(world);
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.already), (3, 1));
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn songs_already_there_as_another_release_are_not_added_twice() {
    let mut world = World::new(SONGS, CATALOGUE);
    // Filled by another tool: other releases of a, b and c, a live take, and a song of one's own.
    world.catalogue.extend([
        track("11 | Creep | Radiohead | The Best Of | 238 | GBAYE0800001"),
        track("12 | Don't Stop Me Now | Queen | Platinum Collection | 210 | GBUM71000009"),
        track("13 | Gruppa krovi | Kino | Best | 285 | RUA000000009"),
        track("16 | Hurt :: Live | Johnny Cash | Concert | 218 | USDJM0200999"),
        track("own | Mine | Myself | Me | 100 | XXXXX0000009"),
    ]);
    let items = ["11", "13", "16", "own", "12"].map(|t| (format!("p{t}"), t.to_string())).to_vec();
    world.tidal.insert("old".into(), fake::TidalList { name: "Mix".into(), items });
    let fake = Fake::start(world);
    let o = fake.sync_one(all());
    // Only the studio take of "Hurt" was not there yet.
    assert_eq!((o.added, o.already, o.extra), (1, 3, 2));
    let ours = |fake: &Fake| {
        let all = fake.tidal("Mix").into_iter();
        all.filter(|t| t != "16" && t != "own").collect::<Vec<_>>()
    };
    assert_eq!((ours(&fake), o.moved), (["11", "12", "13", "6"].map(String::from).to_vec(), 1));
    assert_eq!(fake.tidal("Mix").len(), 6, "what is not ours stays");
    fake.forget_log();
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.already, o.extra), (0, 4, 2));
    assert_eq!(fake.changes(), 0);
    // Unless it is asked for.
    let o = fake.sync_one(Options { exact: true, dry_run: true, ..all() });
    assert_eq!((o.removed, o.extra, fake.changes()), (2, 0, 0));
    assert_eq!(fake.sync_one(Options { exact: true, ..all() }).removed, 2);
    assert_eq!(fake.tidal("Mix"), ["11", "12", "13", "6"]);
}

#[test]
fn two_playlists_with_one_name_stay_two() {
    let mut world = World::new(&SONGS[..1], CATALOGUE);
    let entries = vec![spotify_entry(SONGS[5])];
    world.spotify.push(SpotifyList { id: "sp2".into(), name: "Mix".into(), owner: "me".into(), entries });
    let fake = Fake::start(world);
    for _ in 0..2 {
        fake.sync(all()).unwrap();
        let w = fake.world.lock().unwrap();
        let mut lists: Vec<Vec<&str>> =
            w.tidal.values().map(|p| p.items.iter().map(|(_, t)| t.as_str()).collect()).collect();
        lists.sort();
        assert_eq!(lists, [["1"], ["6"]]);
    }
}

#[test]
fn songs_taken_out_on_tidal_stay_out_unless_asked() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    fake.world.lock().unwrap().tidal.values_mut().next().unwrap().items.retain(|(_, t)| t != "2");
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.gone), (0, 1));
    assert_eq!(fake.tidal("Mix"), ["1", "3", "6"]);
    fake.sync_one(Options { restore: true, ..all() });
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn a_copy_tidal_swaps_in_is_not_added_every_time() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.swap.insert("2".into(), "22".into());
    let fake = Fake::start(world);
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.refused), (4, 0));
    for _ in 0..2 {
        fake.sync_one(all());
        assert_eq!(fake.tidal("Mix"), ["1", "22", "3", "6"]);
    }
    // It still counts as that song.
    fake.spotify(|e| drop(e.remove(1)));
    assert_eq!(fake.sync_one(all()).removed, 1);
    assert_eq!(fake.tidal("Mix"), ["1", "3", "6"]);
}

#[test]
fn a_playlist_deleted_on_tidal_is_made_again() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    fake.world.lock().unwrap().tidal.clear();
    assert_eq!(fake.sync_one(all()).added, 4);
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn one_refused_song_does_not_hold_up_the_rest() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.refuse.insert("2".into());
    let fake = Fake::start(world);
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.refused), (3, 1));
    assert_eq!(fake.tidal("Mix"), ["1", "3", "6"]);
    // It is tried again, and lands in its place.
    fake.world.lock().unwrap().refuse.clear();
    fake.sync_one(all());
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn a_dry_run_changes_nothing_on_tidal() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    let o = fake.sync_one(Options { dry_run: true, ..all() });
    assert_eq!((o.added, o.check, o.missing), (4, 1, 1));
    assert_eq!(fake.changes(), 0);
    assert!(fake.world.lock().unwrap().tidal.is_empty());
    assert_eq!(fake.sync_one(all()).added, 4);
}

#[test]
fn an_outage_is_not_taken_for_a_missing_song() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.searches_left = Some(1);
    let fake = Fake::start(world);
    let (done, failed) = fake.sync(all()).unwrap();
    assert_eq!((done.len(), failed), (0, 1));
    let s = state(&fake);
    assert!(s.songs.values().all(|f| f.answer == Answer::Sure), "only settled songs are remembered");
    fake.world.lock().unwrap().searches_left = None;
    assert_eq!(fake.sync_one(all()).added, 4);
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn a_service_that_is_down_stops_the_run() {
    let mut world = World::new(SONGS, CATALOGUE);
    for n in 2..5 {
        let entries = vec![spotify_entry(SONGS[1])];
        world.spotify.push(SpotifyList { id: format!("sp{n}"), name: format!("L{n}"), owner: "me".into(), entries });
    }
    world.searches_left = Some(0);
    let fake = Fake::start(world);
    assert!(fake.sync(all()).is_err());
    assert_eq!(fake.count("/items?limit"), 2);
}

#[test]
fn other_peoples_playlists_only_when_asked_and_never_fatal() {
    let mut world = World::new(SONGS, CATALOGUE);
    world
        .spotify
        .insert(0, SpotifyList { id: "x".into(), name: "Theirs".into(), owner: "other".into(), ..Default::default() });
    let fake = Fake::start(world);
    assert_eq!(fake.sync(all()).unwrap().1, 0);
    let (outcomes, failed) = fake.sync(Options { followed: true, ..all() }).unwrap();
    assert_eq!((outcomes.len(), failed), (1, 1));
    assert_eq!(fake.sync(Options { only: vec!["mIX".into()], ..all() }).unwrap().0.len(), 1);
    assert_eq!(fake.sync(Options { only: vec!["Else".into()], ..all() }).unwrap().0.len(), 0);
}

#[test]
fn the_playable_release_is_used() {
    let mut world = World::new(&SONGS[..1], &[]);
    let mut gone = track(CATALOGUE[0]);
    gone.id = "0".into();
    gone.playable = false;
    world.catalogue = vec![gone, track(CATALOGUE[0]), track(CATALOGUE[5])];
    world.spotify[0].entries.push(spotify_entry(SONGS[5]));
    let fake = Fake::start(world);
    fake.sync_one(all());
    assert_eq!(fake.tidal("Mix"), ["1", "6"]);
}

#[test]
fn search_results_without_artists_are_completed() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.bare_search = true;
    let fake = Fake::start(world);
    fake.sync_one(all());
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn an_expired_sign_in_is_renewed_and_a_withdrawn_one_asked_for() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    // Hours later: the saved token has run out.
    for file in ["spotify_token.json", "tidal_token.json"] {
        let path = fake.settings.data.join(file);
        let mut t: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        t["expires_at"] = 1.into();
        std::fs::write(&path, t.to_string()).unwrap();
    }
    fake.world.lock().unwrap().forget_sign_ins = true;
    // The pretend browser signs in again.
    assert_eq!(fake.sync_one(all()).already, 4);
}

#[test]
fn a_refused_sign_in_says_why() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    let mut app = spotify_to_tidal::app::App::new(&fake.settings).unwrap();
    let refused = app.sign_in(false, None, |_, address| {
        let asked: std::collections::HashMap<_, _> =
            url::Url::parse(address).unwrap().query_pairs().into_owned().collect();
        let back = format!("{}?error=access_denied&state={}", asked["redirect_uri"], asked["state"]);
        std::thread::spawn(move || ureq::get(back).call());
    });
    assert_eq!(
        format!("{:#}", refused.unwrap_err()),
        "could not sign in to Spotify: Spotify did not sign you in: access_denied"
    );
}

#[test]
fn signing_in_with_a_browser_on_another_computer() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    let mut app = spotify_to_tidal::app::App::new(&fake.settings).unwrap();
    let (send, typed) = std::sync::mpsc::channel();
    app.sign_in(false, Some(&typed), |_, address| {
        let asked: std::collections::HashMap<_, _> =
            url::Url::parse(address).unwrap().query_pairs().into_owned().collect();
        let code = fake.agree(address);
        for line in ["", "what?", "http://127.0.0.1:1/callback?code=evil&state=guess"] {
            send.send(line.to_string()).unwrap();
        }
        // What the address bar shows on a page that did not load.
        send.send(format!(" {}?code={code}&state={}\r", asked["redirect_uri"], asked["state"])).unwrap();
    })
    .unwrap();
    app.signed_in().unwrap();
}

#[test]
fn songs_removed_on_spotify_go_from_tidal() {
    let fake = Fake::start(many());
    fake.sync_one(all());
    fake.by_hand(|items| items.insert(5, ("mine".into(), "own".into())));
    fake.spotify(|e| {
        e.remove(100);
        e.remove(3);
    });
    let o = fake.sync_one(Options { dry_run: true, ..all() });
    assert_eq!((o.removed, o.added, o.moved, o.extra), (2, 0, 0, 1));
    assert_eq!(fake.tidal("Mix").len(), 131);

    fake.forget_log();
    let o = fake.sync_one(all());
    assert_eq!((o.removed, o.added, o.moved, o.extra), (2, 0, 0, 1));
    assert_eq!(fake.changes(), 1);
    let mut want = in_order(130);
    want.remove(100);
    want.remove(3);
    want.insert(4, "own".into());
    assert_eq!(fake.tidal("Mix"), want);
    let noted = std::fs::read_to_string(fake.settings.data.join("removed.txt")).unwrap();
    assert!(noted.lines().count() == 2 && noted.contains("Mix: Band 3 - Song number 3"), "{noted}");

    // Put back on Spotify, it comes back.
    fake.spotify(|e| e.insert(0, spotify_entry("s3 | Song number 3 | Band 3 | Album | 200 | AAAAA0000003")));
    assert_eq!(fake.sync_one(all()).added, 1);
    assert_eq!(fake.tidal("Mix")[0], "t3");
}

#[test]
fn tidal_follows_the_order() {
    for turn_round in [false, true] {
        let mut world = many();
        world.turn_round = turn_round;
        let fake = Fake::start(world);
        fake.sync_one(all());
        // One song to the front, and a block further down.
        fake.spotify(|e| {
            let last = e.pop().unwrap();
            e.insert(0, last);
            let block: Vec<_> = e.drain(10..40).collect();
            e.splice(80..80, block);
        });
        let titles = |e: &Vec<serde_json::Value>| -> Vec<String> {
            e.iter().map(|x| x["item"]["id"].as_str().unwrap().replace('s', "t")).collect()
        };
        let mut want = Vec::new();
        fake.spotify(|e| want = titles(e));
        fake.forget_log();
        let o = fake.sync_one(all());
        assert_eq!((o.moved, o.added, o.removed), (31, 0, 0));
        assert_eq!(fake.tidal("Mix"), want);
        if !turn_round {
            assert_eq!(fake.changes(), 3, "one song, and thirty in two requests");
        }

        // Turned round altogether, with songs added and removed at the same time.
        fake.spotify(|e| {
            e.reverse();
            e.truncate(120);
            want = titles(e);
        });
        fake.forget_log();
        fake.sync_one(all());
        assert_eq!(fake.tidal("Mix"), want);
        if !turn_round {
            assert!(fake.changes() <= 8, "{} requests", fake.changes());
        }
        fake.forget_log();
        fake.sync_one(all());
        assert_eq!(fake.changes(), 0);
    }
}

#[test]
fn a_song_repeated_on_spotify_is_repeated_on_tidal() {
    let fake = Fake::start(World::new(&[SONGS[0], SONGS[5]], CATALOGUE));
    fake.sync_one(all());
    fake.spotify(|e| {
        for _ in 0..20 {
            e.insert(1, spotify_entry(SONGS[0]));
        }
    });
    assert_eq!(fake.sync_one(all()).added, 20);
    let mut want = vec!["1"; 21];
    want.push("6");
    assert_eq!(fake.tidal("Mix"), want);
    fake.spotify(|e| drop(e.drain(2..21)));
    let o = fake.sync_one(Options { many: true, ..all() });
    assert_eq!((o.removed, o.added), (19, 0));
    assert_eq!(fake.tidal("Mix"), ["1", "1", "6"]);
    // A copy someone made on Tidal is theirs.
    fake.by_hand(|items| items.push(("mine".into(), "6".into())));
    assert_eq!(fake.sync_one(all()).removed, 0);
    assert_eq!(fake.tidal("Mix"), ["1", "1", "6", "6"]);
}

#[test]
fn a_release_tidal_deletes_is_swapped_for_the_new_one() {
    // Tidal may leave the dead entry in the playlist, or take it out.
    for stays in [true, false] {
        let fake = Fake::start(World::new(SONGS, CATALOGUE));
        fake.sync_one(all());
        {
            let mut w = fake.world.lock().unwrap();
            w.catalogue.retain(|t| t.id != "1" && t.id != "6");
            w.catalogue.push(track("100 | Creep | Radiohead | Pablo Honey | 239 | GBAYE9200070"));
        }
        if !stays {
            fake.by_hand(|items| items.retain(|(_, t)| t != "1"));
        }
        assert_eq!(fake.sync_one(all()).added, 0, "it is not asked every time");
        let mut s = state(&fake);
        s.alive_at -= 8 * 24 * 3600;
        s.save().unwrap();
        let o = fake.sync_one(all());
        // The other one has no successor, and stays until it has.
        assert_eq!((o.added, o.removed, o.missing), (1, usize::from(stays), 2));
        assert_eq!(fake.tidal("Mix"), ["100", "2", "3", "6"]);
        fake.forget_log();
        fake.sync_one(all());
        assert_eq!(fake.changes(), 0);
    }
}

#[test]
fn dead_entries_nobody_placed_are_counted_and_removed_on_request() {
    let mut world = World::new(SONGS, CATALOGUE);
    let items = ["77", "6", "78"].map(|t| (format!("p{t}"), t.to_string())).to_vec();
    world.tidal.insert("old".into(), fake::TidalList { name: "Mix".into(), items });
    let fake = Fake::start(world);
    let o = fake.sync_one(all());
    assert_eq!((o.dead, o.extra, o.removed), (2, 0, 0));
    assert_eq!(fake.sync_one(Options { exact: true, ..all() }).removed, 2);
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn a_doubtful_match_that_is_there_already_is_no_stray() {
    let mut world = World::new(SONGS, CATALOGUE);
    // Another length than on Spotify, and than the one that is found.
    world.catalogue.push(track("40 | Something About Us | Daft Punk | Single | 234 | GBDUW0000009"));
    let items = vec![("p40".to_string(), "40".to_string())];
    world.tidal.insert("old".into(), fake::TidalList { name: "Mix".into(), items });
    let fake = Fake::start(world);
    let o = fake.sync_one(Options { exact: true, ..all() });
    assert_eq!((o.check, o.extra, o.removed), (1, 0, 0));
    assert!(fake.tidal("Mix").contains(&"40".to_string()));
}

#[test]
fn a_clean_start_after_a_trial() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.catalogue.push(track("11 | Creep | Radiohead | The Best Of | 238 | GBAYE0800001"));
    let items = ["11", "gone", "6"].map(|t| (format!("p{t}"), t.to_string())).to_vec();
    world.tidal.insert("old".into(), fake::TidalList { name: "Mix".into(), items });
    let fake = Fake::start(world);
    // Linked and recognized, then deleted by hand.
    let o = fake.sync_one(Options { dry_run: true, ..all() });
    assert_eq!((o.already, o.added, o.dead), (2, 2, 1));
    let mut s = state(&fake);
    s.playlists.get_mut("sp1").unwrap().tidal_id = Some("old".into());
    s.save().unwrap();
    fake.world.lock().unwrap().tidal.clear();
    let o = fake.sync_one(all());
    assert_eq!((o.already, o.added, o.gone, o.dead, o.moved), (0, 4, 0, 0, 0));
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn local_files_are_matched_when_they_say_what_they_are() {
    let file = |artist: &str, title: &str| {
        json!({"is_local": true, "item": {"id": null, "uri": format!("spotify:local:{artist}::{title}:238"), "type": "track",
            "name": title, "artists": [{"name": artist}], "album": {"name": ""}, "duration_ms": 238_000, "is_local": true}})
    };
    let mut world = World::new(&[], CATALOGUE);
    world.spotify[0].entries =
        vec![file("Radiohead", "Creep"), file("", "Johnny Cash - Hurt.mp3"), file("Radiohead", "Creep (My Remix)")];
    // Nothing on Spotify to compare with is no reason to empty a playlist.
    let items = vec![("p".to_string(), "4".to_string())];
    world.tidal.insert("old".into(), fake::TidalList { name: "Empty".into(), items });
    world.spotify.push(SpotifyList {
        id: "sp2".into(),
        name: "Empty".into(),
        owner: "me".into(),
        entries: vec![file("", "x")],
    });
    let fake = Fake::start(world);
    let (outcomes, _) = fake.sync(Options { exact: true, ..all() }).unwrap();
    let o = &outcomes[0];
    assert_eq!((o.songs, o.added, o.missing + o.check, o.local), (2, 1, 1, 1));
    assert_eq!((fake.tidal("Mix"), fake.tidal("Empty")), (vec!["1".to_string()], vec!["4".to_string()]));
    fake.spotify(|e| drop(e.remove(0)));
    assert_eq!(fake.sync(all()).unwrap().0[0].removed, 1);
}

#[test]
fn losing_many_songs_at_once_needs_a_yes() {
    let fake = Fake::start(many());
    fake.sync_one(all());
    let mut all_entries = Vec::new();
    fake.spotify(|e| all_entries = std::mem::take(e));
    for _ in 0..2 {
        let o = fake.sync_one(all());
        assert_eq!((o.removed, o.held), (0, 130));
        assert_eq!(fake.tidal("Mix"), in_order(130));
    }
    // It was a mistake after all: nothing is added twice.
    fake.spotify(|e| *e = all_entries);
    let o = fake.sync_one(all());
    assert_eq!((o.already, o.added, o.held), (130, 0, 0));
    fake.spotify(|e| e.truncate(50));
    assert_eq!(fake.sync_one(all()).held, 80);
    assert_eq!(fake.sync_one(Options { many: true, ..all() }).removed, 80);
    assert_eq!(fake.tidal("Mix"), in_order(50));
}

#[test]
fn a_list_cut_short_removes_nothing() {
    let mut world = many();
    world.spotify.push(SpotifyList {
        id: "sp2".into(),
        name: "Short".into(),
        owner: "me".into(),
        entries: vec![spotify_entry(SONGS[0])],
    });
    let fake = Fake::start(world);
    fake.sync(all()).unwrap();
    fake.world.lock().unwrap().cut_short = true;
    let (outcomes, failed) = fake.sync(all()).unwrap();
    // The others go on.
    assert_eq!((outcomes.len(), failed), (1, 1));
    assert_eq!(fake.tidal("Mix"), in_order(130));
}

#[test]
fn songs_spotify_takes_down_stay_on_tidal() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    // Without a name, and without anything.
    fake.spotify(|e| e[0]["item"]["name"] = "".into());
    assert_eq!(fake.sync_one(all()).removed, 0);
    fake.spotify(|e| e[1]["item"] = json!(null));
    assert_eq!(fake.sync_one(all()).held, 1);
    let o = fake.sync_one(Options { exact: true, dry_run: true, ..all() });
    assert_eq!(o.removed, 1, "exact keeps the one that is still known to be there");
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
    // Back again.
    fake.spotify(|e| {
        e[0] = spotify_entry(SONGS[0]);
        e[1] = spotify_entry(SONGS[1]);
    });
    let o = fake.sync_one(all());
    assert_eq!((o.already, o.added, o.held), (4, 0, 0));
}

#[test]
fn another_edition_on_spotify_changes_nothing_on_tidal() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    fake.spotify(|e| e[0] = spotify_entry("new | Creep | Radiohead | Best Of | 238 | GBAYE9200070"));
    fake.forget_log();
    let o = fake.sync_one(all());
    assert_eq!((o.already, o.added, o.removed, fake.changes()), (4, 0, 0, 0));
    // Both editions at once are one song on Tidal, and it stays while one of them does.
    fake.spotify(|e| e.push(spotify_entry(SONGS[0])));
    assert_eq!(fake.sync_one(all()).twice, 1);
    fake.spotify(|e| drop(e.remove(0)));
    assert_eq!(fake.sync_one(all()).removed, 0);
    assert_eq!(fake.tidal("Mix"), ["2", "3", "6", "1"]);
}

#[test]
fn a_new_name_is_followed_unless_tidals_was_changed_too() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    let rename = |name: &str| fake.world.lock().unwrap().spotify[0].name = name.into();
    rename("Better mix");
    fake.sync_one(Options { dry_run: true, ..all() });
    assert!(fake.sync_one(all()).renamed);
    assert_eq!(fake.tidal("Better mix").len(), 4);
    fake.world.lock().unwrap().tidal.values_mut().next().unwrap().name = "My own name".into();
    rename("Best mix");
    assert!(!fake.sync_one(all()).renamed);
    assert_eq!(fake.tidal("My own name").len(), 4);
}

#[test]
fn a_song_can_be_swapped_for_the_right_one() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.catalogue.push(track("60 | Hurt | Johnny Cash | The Legend | 218 | USDJM0200999"));
    let fake = Fake::start(world);
    fake.sync_one(all());
    let mut app = fake.app();
    let song = app.spotify.song("f").unwrap();
    let right = app.tidal.by_ids(&["60".to_string()]).unwrap();
    app.state.record(&song, Answer::Chosen, Some(&right[0]), "chosen by you");
    app.state.save().unwrap();
    let o = fake.sync_one(all());
    assert_eq!((o.added, o.removed), (1, 1));
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "60"]);
}

#[test]
fn watching_syncs_what_changed_and_nothing_else() {
    let mut world = World::new(SONGS, CATALOGUE);
    let entries = vec![spotify_entry(SONGS[0]), spotify_entry(SONGS[5])];
    world.spotify.push(SpotifyList { id: "sp2".into(), name: "Other".into(), owner: "me".into(), entries });
    let fake = Fake::start(world);
    let mut watch = Watch::new(fake.settings.clone(), all());
    let check = |watch: &Watch| watch.check(Screen::silent());

    // Nobody signed in yet: said once.
    let nobody = check(&watch);
    assert!(watch.news(&nobody).unwrap().contains("spotify-to-tidal login"));
    assert_eq!(watch.news(&check(&watch)), None);
    fake.app();
    let first = check(&watch);
    assert_eq!(watch.news(&first).as_deref(), Some("Working again."));
    assert_eq!(first.unwrap().len(), 2);

    // Nothing changed: Tidal is not even asked.
    fake.forget_log();
    assert_eq!(check(&watch).unwrap().len(), 0);
    assert_eq!((fake.count("/tidal/"), fake.count("/spotify/")), (0, 2));

    fake.spotify(|e| e.swap(0, 1));
    let o = check(&watch).unwrap();
    assert_eq!((o.len(), o[0].name.as_str(), o[0].moved), (1, "Mix", 1));
    assert_eq!(fake.tidal("Mix"), ["2", "1", "3", "6"]);
    fake.spotify(|e| drop(e.remove(0)));
    assert_eq!(check(&watch).unwrap()[0].removed, 1);

    // A match accepted meanwhile is put in at the next check.
    run(&fake, &["review"], "y\n");
    let o = check(&watch).unwrap();
    assert_eq!((o.len(), o[0].added), (1, 1));

    // Once a day everything is looked at.
    let mut s = state(&fake);
    s.full_at -= 25 * 3600;
    s.save().unwrap();
    assert_eq!(check(&watch).unwrap().len(), 2);
    assert_eq!(check(&watch).unwrap().len(), 0);
}

#[test]
fn a_playlist_that_failed_is_tried_again_at_the_next_check() {
    let mut world = many();
    world.spotify.push(SpotifyList {
        id: "sp2".into(),
        name: "Other".into(),
        owner: "me".into(),
        ..Default::default()
    });
    let fake = Fake::start(world);
    fake.app();
    let watch = Watch::new(fake.settings.clone(), all());
    fake.world.lock().unwrap().cut_short = true;
    assert_eq!(watch.check(Screen::silent()).unwrap().len(), 1);
    fake.world.lock().unwrap().cut_short = false;
    assert_eq!(watch.check(Screen::silent()).unwrap()[0].added, 130);
}

#[test]
fn two_runs_take_turns() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    let lock = spotify_to_tidal::files::lock(&fake.settings.data, || panic!("nobody has it")).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let watch = Watch::new(fake.settings.clone(), all());
            watch.check(Screen::silent()).unwrap();
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(!done.load(std::sync::atomic::Ordering::SeqCst));
        drop(lock);
    });
    assert!(done.into_inner());
}

fn run(fake: &Fake, args: &[&str], input: &str) -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_spotify-to-tidal"))
        .args(args)
        .arg("--data-dir")
        .arg(&fake.settings.data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn doubtful_matches_are_reviewed() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    let report = run(&fake, &["report"], "");
    assert!(report.contains("not on Tidal: Nobody - Not There") && report.contains("maybe:   Daft Punk"), "{report}");

    run(&fake, &["review"], "what\ny\n");
    fake.sync_one(all());
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "4", "6"]);
}

#[test]
fn a_rejected_match_is_not_offered_again() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    fake.sync_one(all());
    run(&fake, &["review"], "n\n");
    let o = fake.sync_one(all());
    assert_eq!((o.check, o.missing), (0, 2));
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "6"]);
}

#[test]
fn doubtful_matches_can_be_added_unseen() {
    let fake = Fake::start(World::new(SONGS, CATALOGUE));
    assert_eq!(fake.sync_one(Options { doubtful: true, ..all() }).added, 5);
    assert_eq!(fake.tidal("Mix"), ["1", "2", "3", "4", "6"]);
}

#[test]
fn a_change_tidal_does_not_show_at_once() {
    // A moment, and longer than a sync waits.
    for lag in [2, 50] {
        let mut world = many();
        world.lag = lag;
        let fake = Fake::start(world);
        fake.app();
        let watch = Watch::new(fake.settings.clone(), all());
        let check = || {
            fake.later();
            watch.check(Screen::silent()).unwrap()
        };
        check();
        fake.later();
        assert_eq!(fake.tidal("Mix"), in_order(130));
        fake.spotify(|e| {
            e.remove(20);
            let song = e.pop().unwrap();
            e.insert(3, song);
        });
        let mut want = in_order(129);
        want.remove(20);
        want.insert(3, "t129".into());
        if lag == 2 {
            let o = check();
            assert_eq!((o[0].removed, o[0].moved), (1, 1));
            assert_eq!(check().len(), 0);
        } else {
            // The next checks see to it, and then leave it alone.
            (0..5).for_each(|_| drop(check()));
            fake.forget_log();
            assert_eq!((check().len(), fake.changes()), (0, 0));
        }
        assert_eq!(fake.tidal("Mix"), want, "lag {lag}");
    }
}

#[test]
fn a_song_tidal_keeps_refusing_is_not_tried_at_every_check() {
    let mut world = World::new(SONGS, CATALOGUE);
    world.refuse.insert("2".into());
    let fake = Fake::start(world);
    fake.app();
    let watch = Watch::new(fake.settings.clone(), all());
    let tried = (0..8).filter(|_| !watch.check(Screen::silent()).unwrap().is_empty()).count();
    assert_eq!(tried, 4);
}

/// Hundreds of random edits, while the services keep failing. Tidal must be the same after every sync.
#[test]
fn tidal_follows_any_edit() {
    std::thread::scope(|s| (1..=12).for_each(|seed| drop(s.spawn(move || random_edits(seed)))));
}

fn random_edits(seed: u64) {
    let mut dice = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut roll = |sides: usize| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        (dice % sides as u64) as usize
    };
    let mut world = many();
    world.trouble_every = [0, 7, 4][seed as usize % 3];
    world.turn_round = seed.is_multiple_of(4);
    world.lag = seed as usize % 5 / 2;
    let library = std::mem::take(&mut world.spotify[0].entries);
    world.spotify[0].entries = library[..60].to_vec();
    let fake = Fake::start(world);
    fake.sync_one(all());
    fake.by_hand(|items| items.insert(roll(60), ("mine".into(), "own".into())));
    for round in 0..15 {
        let mut want = Vec::new();
        fake.spotify(|e| {
            for _ in 0..1 + roll(12) {
                let at = roll(e.len() + 1);
                match roll(5) {
                    // A song that is new, or in there already.
                    0 | 1 => e.insert(at, library[roll(library.len())].clone()),
                    2 if at < e.len() => drop(e.remove(at)),
                    3 if at < e.len() => {
                        let song = e.remove(at);
                        e.insert(roll(e.len() + 1), song);
                    }
                    4 if roll(6) == 0 => e.reverse(),
                    _ => {}
                }
            }
            want = e.iter().map(|x| x["item"]["id"].as_str().unwrap().replace('s', "t")).collect();
        });
        let o = fake.sync_one(Options { many: true, ..all() });
        let mut got = fake.tidal("Mix");
        let strays = got.iter().filter(|t| *t == "own").count();
        got.retain(|t| t != "own");
        assert_eq!(got, want, "seed {seed}, round {round}: {o:?}");
        assert_eq!((strays, o.extra), (1, 1), "what is not ours stays");
    }
    fake.forget_log();
    fake.sync_one(all());
    assert_eq!(fake.changes(), 0);
}

//! Spotify and Tidal on this computer, as their documentation describes them, with the usual trouble.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use spotify_to_tidal::api::Pace;
use spotify_to_tidal::app::{App, Settings};
use spotify_to_tidal::matching::text::fold;
use spotify_to_tidal::sync::{Options, Outcome, Screen, Sync};
use url::Url;

#[derive(Clone)]
pub struct Track {
    pub id: String,
    pub title: String,
    pub version: Option<String>,
    pub artists: Vec<String>,
    pub album: String,
    pub seconds: u64,
    pub isrc: String,
    pub playable: bool,
}

/// "id | Title | Artist; Artist | Album | seconds | ISRC"
pub fn track(text: &str) -> Track {
    let p: Vec<&str> = text.split('|').map(str::trim).collect();
    let (title, version) = match p[1].split_once(" :: ") {
        Some((t, v)) => (t, Some(v.to_string())),
        None => (p[1], None),
    };
    Track {
        id: p[0].into(),
        title: title.into(),
        version,
        artists: p[2].split("; ").map(str::to_string).collect(),
        album: p[3].into(),
        seconds: p[4].parse().unwrap(),
        isrc: p[5].into(),
        playable: true,
    }
}

#[derive(Default)]
pub struct SpotifyList {
    pub id: String,
    pub name: String,
    pub owner: String,
    pub entries: Vec<Value>,
}

#[derive(Clone, Default)]
pub struct TidalList {
    pub name: String,
    pub items: Vec<(String, String)>,
}

#[derive(Default)]
pub struct World {
    pub spotify: Vec<SpotifyList>,
    pub catalogue: Vec<Track>,
    pub tidal: BTreeMap<String, TidalList>,
    /// Every request that got through, as "GET /tidal/…".
    pub log: Vec<String>,
    /// Every n-th request fails: slow down, server error, or an expired sign-in, in turn.
    pub trouble_every: usize,
    /// Carry out the next addition but lose the reply.
    pub lose_reply: bool,
    /// Song ids Tidal does not take.
    pub refuse: HashSet<String>,
    /// Song ids Tidal accepts and then swaps for another copy.
    pub swap: HashMap<String, String>,
    /// All searches fail after this many.
    pub searches_left: Option<usize>,
    pub forget_sign_ins: bool,
    /// Spotify leaves out the last page but says how many there are.
    pub cut_short: bool,
    /// Tidal moves the songs of one request to the right place, but turns them round.
    pub turn_round: bool,
    /// After a change, Tidal shows the old playlists this many times.
    pub lag: usize,
    old: Option<(BTreeMap<String, TidalList>, usize)>,
    /// Leaves artists out of search results.
    pub bare_search: bool,
    count: usize,
    made: usize,
    tokens: HashSet<String>,
    challenges: HashMap<String, (String, String)>,
    done: HashMap<String, (u16, Value)>,
}

pub struct Fake {
    pub world: Arc<Mutex<World>>,
    pub settings: Settings,
    server: Arc<tiny_http::Server>,
    /// Keeps connections open between visits, as browsers do.
    browser: ureq::Agent,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.server.unblock();
        let _ = std::fs::remove_dir_all(&self.settings.data);
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

impl Fake {
    pub fn start(world: World) -> Self {
        static NUMBER: AtomicUsize = AtomicUsize::new(0);
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let base = format!("http://{}", server.server_addr().to_ip().unwrap());
        let world = Arc::new(Mutex::new(world));
        for _ in 0..2 {
            let (server, world, base) = (server.clone(), world.clone(), base.clone());
            std::thread::spawn(move || {
                while let Ok(mut request) = server.recv() {
                    let mut body = String::new();
                    request.as_reader().read_to_string(&mut body).unwrap();
                    let (status, value, wait) = world.lock().unwrap().answer(&base, &request, &body);
                    let mut reply = tiny_http::Response::from_string(value.to_string()).with_status_code(status);
                    if let Some(wait) = wait {
                        reply.add_header(tiny_http::Header::from_bytes("Retry-After", wait).unwrap());
                    }
                    let _ = request.respond(reply);
                }
            });
        }
        let folder = format!("s2t-test-{}-{}", std::process::id(), NUMBER.fetch_add(1, Ordering::Relaxed));
        let mut settings = Settings::read(&std::env::temp_dir().join(folder), |_| Some("client".into())).unwrap();
        let redirect = format!("http://127.0.0.1:{}/callback", free_port());
        for (service, name) in [(&mut settings.spotify, "spotify"), (&mut settings.tidal, "tidal")] {
            service.authorize_url = format!("{base}/{name}/authorize");
            service.token_url = format!("{base}/{name}/token");
            service.redirect_uri = redirect.clone();
            service.patience = Duration::from_secs(5);
        }
        settings.spotify_api = format!("{base}/spotify/v1");
        settings.tidal_api = format!("{base}/tidal/v2");
        settings.pace = Pace {
            gap: Duration::ZERO,
            backoff: Duration::from_millis(1),
            tries: 5,
            longest_wait: Duration::from_secs(3),
        };
        Fake { world, settings, server, browser: spotify_to_tidal::api::agent() }
    }

    /// A fresh start of the program, signed in through a pretend browser where needed.
    pub fn app(&self) -> App {
        let mut app = App::new(&self.settings).unwrap();
        app.sign_in(false, None, |_, address| self.browser(address)).unwrap();
        app
    }

    /// Someone agrees to the sign-in. Returns the code they get.
    pub fn agree(&self, address: &str) -> String {
        let asked: HashMap<String, String> = Url::parse(address).unwrap().query_pairs().into_owned().collect();
        assert_eq!((asked["response_type"].as_str(), asked["code_challenge_method"].as_str()), ("code", "S256"));
        assert!(asked["scope"].contains("playlist"));
        let code = format!("code-{}", asked["state"]);
        let promise = (asked["code_challenge"].clone(), asked["redirect_uri"].clone());
        self.world.lock().unwrap().challenges.insert(code.clone(), promise);
        code
    }

    /// Someone who opens the address and agrees, on this computer.
    pub fn browser(&self, address: &str) {
        let code = self.agree(address);
        let asked: HashMap<String, String> = Url::parse(address).unwrap().query_pairs().into_owned().collect();
        let redirect = asked["redirect_uri"].clone();
        let state = asked["state"].clone();
        let browser = self.browser.clone();
        std::thread::spawn(move || {
            // Browsers connect ahead of time and say nothing yet.
            let host = redirect.trim_start_matches("http://").trim_end_matches("/callback").to_string();
            let _silent = std::net::TcpStream::connect(host);
            let visit = |address: String| {
                let mut page = browser.get(address).call().expect("an answer from the sign-in page");
                page.body_mut().read_to_string().unwrap()
            };
            visit(redirect.replace("/callback", "/favicon.ico"));
            // Someone else may try their own code.
            visit(format!("{redirect}?code=evil&state=guess"));
            assert!(visit(format!("{redirect}?code={code}&state={state}")).contains("Signed in"));
            std::thread::sleep(Duration::from_millis(300));
        });
    }

    pub fn sync(&self, options: Options) -> anyhow::Result<(Vec<Outcome>, usize)> {
        let mut app = self.app();
        let screen = Screen::silent();
        Sync { spotify: &mut app.spotify, tidal: &mut app.tidal, state: &mut app.state, options, screen }.run()
    }

    /// The one outcome of a sync that must go well.
    pub fn sync_one(&self, options: Options) -> Outcome {
        let (mut outcomes, failed) = self.sync(options).unwrap();
        assert_eq!((outcomes.len(), failed), (1, 0));
        outcomes.remove(0)
    }

    /// The song ids in a Tidal playlist, in order.
    pub fn tidal(&self, name: &str) -> Vec<String> {
        let world = self.world.lock().unwrap();
        let lists: Vec<_> = world.tidal.values().filter(|p| p.name == name).collect();
        assert_eq!(lists.len(), 1, "playlists called {name}");
        lists[0].items.iter().map(|(_, t)| t.clone()).collect()
    }

    /// Requests since the last call that contain a text.
    pub fn count(&self, text: &str) -> usize {
        self.world.lock().unwrap().log.iter().filter(|l| l.contains(text)).count()
    }

    /// Some time passes, and Tidal shows what is true.
    pub fn later(&self) {
        self.world.lock().unwrap().old = None;
    }

    /// Requests that change something on Tidal.
    pub fn changes(&self) -> usize {
        self.count("POST") + self.count("PATCH") + self.count("DELETE")
    }

    /// The Spotify entries, to edit as their owner would.
    pub fn spotify(&self, edit: impl FnOnce(&mut Vec<Value>)) {
        edit(&mut self.world.lock().unwrap().spotify[0].entries);
    }

    /// The entries of the only Tidal playlist, to edit by hand.
    pub fn by_hand(&self, edit: impl FnOnce(&mut Vec<(String, String)>)) {
        edit(&mut self.world.lock().unwrap().tidal.values_mut().next().unwrap().items);
    }

    pub fn forget_log(&self) {
        self.world.lock().unwrap().log.clear();
    }

    pub fn state_file(&self) -> PathBuf {
        self.settings.data.join("state.json")
    }
}

type Answer = (u16, Value, Option<String>);

impl World {
    pub fn new(songs: &[&str], catalogue: &[&str]) -> Self {
        let entries = songs.iter().map(|s| spotify_entry(s)).collect();
        let list = SpotifyList { id: "sp1".into(), name: "Mix".into(), owner: "me".into(), entries };
        World { spotify: vec![list], catalogue: catalogue.iter().map(|t| track(t)).collect(), ..World::default() }
    }

    fn answer(&mut self, base: &str, request: &tiny_http::Request, body: &str) -> Answer {
        let url = Url::parse(base).unwrap().join(request.url()).unwrap();
        let header = |name: &'static str| {
            request.headers().iter().find(|h| h.field.equiv(name)).map(|h| h.value.as_str().to_string())
        };
        let query: Vec<(String, String)> = url.query_pairs().into_owned().collect();
        if url.path().ends_with("/token") {
            return self.token(body);
        }
        self.count += 1;
        if self.trouble_every > 0 && self.count.is_multiple_of(self.trouble_every) {
            match self.count / self.trouble_every % 3 {
                0 => return (429, json!({"errors": [{"detail": "slow down"}]}), Some("0".into())),
                1 => return (503, json!("oops"), None),
                _ => self.tokens.clear(),
            }
        }
        let token = header("Authorization").unwrap_or_default().replace("Bearer ", "");
        if !self.tokens.contains(&token) {
            return (401, json!({"error": {"message": "expired"}}), None);
        }
        let method = request.method().to_string();
        self.log.push(format!("{method} {} {body}", url.as_str().replace(base, "")));
        let (status, value) = if let Some(path) = url.path().strip_prefix("/spotify/v1") {
            self.spotify_api(base, path, &query)
        } else {
            let path = url.path().strip_prefix("/tidal/v2").unwrap().to_string();
            assert_eq!(header("Accept").as_deref(), Some("application/vnd.api+json"));
            if method != "GET" {
                assert_eq!(header("Content-Type").as_deref(), Some("application/vnd.api+json"));
                let key = header("Idempotency-Key").expect("a key on every change");
                if let Some((status, value)) = self.done.get(&key) {
                    return (*status, value.clone(), None);
                }
                let (status, value) = self.tidal_change(&method, &path, &serde_json::from_str(body).unwrap());
                self.done.insert(key, (status, value.clone()));
                if std::mem::take(&mut self.lose_reply) {
                    return (502, json!("lost"), None);
                }
                (status, value)
            } else {
                self.tidal_read(&path, &query)
            }
        };
        (status, value, None)
    }

    fn token(&mut self, body: &str) -> Answer {
        let form: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes()).into_owned().collect();
        assert_eq!(form["client_id"], "client");
        let good = match form["grant_type"].as_str() {
            "authorization_code" => self.challenges.remove(&form["code"]).is_some_and(|(challenge, redirect)| {
                let verifier = Sha256::digest(form["code_verifier"].as_bytes());
                URL_SAFE_NO_PAD.encode(verifier) == challenge && redirect == form["redirect_uri"]
            }),
            "refresh_token" => !self.forget_sign_ins && form["refresh_token"].starts_with("refresh"),
            _ => false,
        };
        if !good {
            return (400, json!({"error": "invalid_grant", "error_description": "not valid"}), None);
        }
        self.made += 1;
        let token = format!("token-{}", self.made);
        self.tokens.insert(token.clone());
        (
            200,
            json!({"access_token": token, "refresh_token": format!("refresh-{}", self.made), "expires_in": 3600}),
            None,
        )
    }

    fn spotify_api(&mut self, base: &str, path: &str, query: &[(String, String)]) -> (u16, Value) {
        let number = |key: &str| query.iter().find(|(k, _)| k == key).and_then(|(_, v)| v.parse::<usize>().ok());
        let (limit, offset) = (number("limit").unwrap_or(20), number("offset").unwrap_or(0));
        if limit > 50 {
            return (400, json!({"error": {"message": "Invalid limit"}}));
        }
        let page = |all: Vec<Value>| {
            let next = (offset + limit < all.len() && !self.cut_short)
                .then(|| format!("{base}/spotify/v1{path}?limit={limit}&offset={}", offset + limit));
            (
                200,
                json!({"items": all.iter().skip(offset).take(limit).collect::<Vec<_>>(), "next": next, "total": all.len()}),
            )
        };
        match path {
            "/me" => (200, json!({"id": "me"})),
            "/me/playlists" => page(
                self.spotify
                    .iter()
                    .map(|p| {
                        json!({"id": p.id, "name": p.name, "description": "", "owner": {"id": p.owner},
                        "snapshot_id": URL_SAFE_NO_PAD.encode(Sha256::digest(json!(p.entries).to_string()))})
                    })
                    .collect(),
            ),
            _ => {
                if let Some(id) = path.strip_prefix("/tracks/") {
                    let mut all = self.spotify.iter().flat_map(|p| &p.entries);
                    return match all.find(|e| e["item"]["id"] == id) {
                        Some(e) => (200, e["item"].clone()),
                        None => (404, json!({"error": {"message": "Not found"}})),
                    };
                }
                let id = path.strip_prefix("/playlists/").and_then(|p| p.strip_suffix("/items")).unwrap();
                let list = self.spotify.iter().find(|p| p.id == id).unwrap();
                if list.owner != "me" {
                    return (403, json!({"error": {"message": "Forbidden"}}));
                }
                page(list.entries.clone())
            }
        }
    }

    fn tidal_read(&mut self, path: &str, query: &[(String, String)]) -> (u16, Value) {
        let get = |key: &str| query.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
        let includes = |what: &str| query.iter().any(|(k, v)| k == "include" && v == what);
        let from: usize = get("page[cursor]").and_then(|c| c.parse().ok()).unwrap_or(0);
        if path == "/users/me" {
            return (200, json!({"data": {"id": "u", "type": "users", "attributes": {"country": "NL"}}}));
        }
        if path == "/playlists" {
            assert_eq!(get("filter[owners.id]").as_deref(), Some("me"));
            let all: Vec<Value> = self
                .tidal
                .iter()
                .map(|(id, p)| json!({"id": id, "type": "playlists", "attributes": {"name": p.name}}))
                .collect();
            return (200, json!({"data": all, "links": {"self": "/playlists"}}));
        }
        assert_eq!(get("countryCode").as_deref(), Some("NL"), "{path}");
        if path == "/tracks" {
            assert!(includes("artists") && includes("albums"));
            let codes = get("filter[isrc]");
            let asked: Vec<String> =
                codes.clone().or(get("filter[id]")).unwrap().split(',').map(str::to_string).collect();
            if asked.len() > 20 {
                return (400, json!({"errors": [{"detail": "too many"}]}));
            }
            let mut found: Vec<Track> = Vec::new();
            for a in &asked {
                let mut all = self.catalogue.iter().filter(|t| if codes.is_some() { t.isrc == *a } else { t.id == *a });
                // Several codes bring one song each, one code brings all.
                if codes.is_some() && asked.len() > 1 {
                    found.extend(all.next().cloned());
                } else {
                    found.extend(all.cloned());
                }
            }
            return (200, document(&found, true));
        }
        if path == "/searchResults" {
            assert!(includes("tracks") && includes("tracks.artists") && includes("tracks.albums"));
            if let Some(left) = &mut self.searches_left {
                if *left == 0 {
                    return (500, json!("down"));
                }
                *left -= 1;
            }
            let text = get("filter[query]").unwrap();
            assert!(!text.is_empty() && text.chars().count() <= 256);
            let words: Vec<String> = fold(&text).split(' ').map(str::to_string).collect();
            let hits = |t: &Track| {
                let version = t.version.clone().unwrap_or_default();
                let all = fold(&format!("{} {version} {} {}", t.title, t.artists.join(" "), t.album));
                words.iter().filter(|w| all.split(' ').any(|x| x == *w)).count()
            };
            let mut found: Vec<Track> =
                self.catalogue.iter().filter(|t| hits(t) * 2 >= words.len().max(2)).cloned().collect();
            found.sort_by_key(|t| std::cmp::Reverse(hits(t)));
            found.truncate(20);
            let inner = document(&found, !self.bare_search);
            let links: Vec<Value> = found.iter().map(|t| json!({"id": t.id, "type": "tracks"})).collect();
            let mut included = inner["data"].as_array().unwrap().clone();
            included.extend(inner["included"].as_array().unwrap().clone());
            let result = json!({"id": text, "type": "searchResults", "relationships": {"tracks": {"data": links}}});
            return (200, json!({"data": [result], "included": included}));
        }
        let id = path.strip_prefix("/playlists/").and_then(|p| p.strip_suffix("/relationships/items")).unwrap();
        if from == 0 {
            self.old = self.old.take().filter(|(_, left)| *left > 0).map(|(lists, left)| (lists, left - 1));
        }
        let shown = self.old.as_ref().map_or(&self.tidal, |(lists, _)| lists);
        let Some(list) = shown.get(id) else {
            return (404, json!({"errors": [{"detail": "no such playlist"}]}));
        };
        let page: Vec<Value> = list
            .items
            .iter()
            .skip(from)
            .take(20)
            .map(|(place, track)| json!({"id": track, "type": "tracks", "meta": {"itemId": place}}))
            .collect();
        let mut links = json!({"self": path});
        if from + 20 < list.items.len() {
            links["next"] = format!("{path}?countryCode=NL&page[cursor]={}", from + 20).into();
        }
        (200, json!({"data": page, "links": links}))
    }

    fn tidal_change(&mut self, method: &str, path: &str, body: &Value) -> (u16, Value) {
        self.made += 1;
        if let ("PATCH", Some(id)) = (method, path.strip_prefix("/playlists/").filter(|p| !p.contains('/'))) {
            assert_eq!(body["data"]["id"], id);
            let name = body["data"]["attributes"]["name"].as_str().unwrap();
            self.tidal.get_mut(id).unwrap().name = name.into();
            return (200, json!({"data": {"id": id, "type": "playlists"}}));
        }
        if path == "/playlists" {
            let a = &body["data"]["attributes"];
            assert_eq!((&body["data"]["type"], &a["accessType"]), (&json!("playlists"), &json!("UNLISTED")));
            let id = format!("td{}", self.made);
            let name = a["name"].as_str().unwrap().to_string();
            self.tidal.insert(id.clone(), TidalList { name, items: Vec::new() });
            return (201, json!({"data": {"id": id, "type": "playlists"}}));
        }
        let id = path.strip_prefix("/playlists/").and_then(|p| p.strip_suffix("/relationships/items")).unwrap();
        if self.lag > 0 && self.old.is_none() {
            self.old = Some((self.tidal.clone(), self.lag));
        }
        let Some(list) = self.tidal.get_mut(id) else {
            return (404, json!({"errors": [{"detail": "no such playlist"}]}));
        };
        if method != "POST" {
            let most = if method == "DELETE" { 50 } else { 20 };
            let asked = body["data"].as_array().unwrap();
            assert!(!asked.is_empty() && asked.len() <= most);
            let mut taken: Vec<(String, String)> = Vec::new();
            for a in asked {
                let entry = (a["meta"]["itemId"].as_str().unwrap().to_string(), a["id"].as_str().unwrap().to_string());
                let Some(at) = list.items.iter().position(|i| *i == entry) else {
                    return (404, json!({"errors": [{"detail": "no such entry"}]}));
                };
                taken.push(list.items.remove(at));
            }
            if method == "PATCH" {
                let before = body["meta"]["positionBefore"].as_str();
                let at =
                    before.map(|b| list.items.iter().position(|(p, _)| p == b).expect("a place that is not moved"));
                if self.turn_round {
                    taken.reverse();
                }
                let at = at.unwrap_or(list.items.len());
                list.items.splice(at..at, taken);
            }
            return (200, json!({"links": {"self": path}}));
        }
        let tracks: Vec<String> =
            body["data"].as_array().unwrap().iter().map(|t| t["id"].as_str().unwrap().to_string()).collect();
        if tracks.len() > 50 || tracks.iter().any(|t| self.refuse.contains(t)) {
            return (400, json!({"errors": [{"detail": "cannot add"}]}));
        }
        let mut at = match body["meta"]["positionBefore"].as_str() {
            Some(place) => match list.items.iter().position(|(p, _)| p == place) {
                Some(at) => at,
                None => return (404, json!({"errors": [{"detail": "no such place"}]})),
            },
            None => list.items.len(),
        };
        // Copies within one request do not count as being there already.
        let there: Vec<String> = list.items.iter().map(|(_, t)| t.clone()).collect();
        for (n, track) in tracks.into_iter().enumerate() {
            let track = self.swap.get(&track).cloned().unwrap_or(track);
            if body["meta"]["onDuplicates"] == "SKIP" && there.contains(&track) {
                continue;
            }
            list.items.insert(at, (format!("place-{}-{n}", self.made), track));
            at += 1;
        }
        (201, json!({"data": []}))
    }
}

/// Tracks as a JSON:API document, with or without who made them.
fn document(tracks: &[Track], whole: bool) -> Value {
    let (mut data, mut included) = (Vec::new(), Vec::new());
    for t in tracks {
        let links = |kind: &str, names: &[String]| -> Vec<Value> {
            names.iter().map(|n| json!({"id": format!("{kind}-{n}"), "type": kind})).collect()
        };
        let album = [t.album.clone()];
        let mut one = json!({"id": t.id, "type": "tracks", "attributes": {
            "title": t.title, "version": t.version, "duration": format!("PT{}M{}S", t.seconds / 60, t.seconds % 60),
            "isrc": t.isrc, "explicit": false, "availability": if t.playable { json!(["STREAM", "DJ"]) } else { json!([]) }}});
        if whole {
            one["relationships"] =
                json!({"artists": {"data": links("artists", &t.artists)}, "albums": {"data": links("albums", &album)}});
            for (kind, field, names) in [("artists", "name", &t.artists[..]), ("albums", "title", &album[..])] {
                for n in names {
                    included.push(json!({"id": format!("{kind}-{n}"), "type": kind, "attributes": {field: n}}));
                }
            }
        }
        data.push(one);
    }
    json!({"data": data, "included": included, "links": {"self": "/tracks"}})
}

/// The same line format as [`track`], as Spotify lists it.
pub fn spotify_entry(text: &str) -> Value {
    let t = track(text);
    json!({"added_at": "2026-01-01T00:00:00Z", "is_local": false, "item": {
        "id": t.id, "type": "track", "name": t.title, "is_local": false, "explicit": false,
        "artists": t.artists.iter().map(|a| json!({"name": a})).collect::<Vec<_>>(),
        "album": {"name": t.album}, "duration_ms": t.seconds * 1000 + 400,
        "external_ids": if t.isrc.is_empty() { json!({}) } else { json!({"isrc": t.isrc}) }}})
}

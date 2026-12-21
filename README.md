# Spotify to Tidal

Makes your Tidal playlists the same as your Spotify playlists, and keeps them that way. Add, remove or move a song on Spotify, and Tidal follows. Run it when you like, or let it watch on a server.

- Finds songs by their recording code first, then by name, artist, version and length. A song labelled as live, remix or karaoke is not taken for the original.
- Matches it is not sure about are left out and shown to you.
- Uses the official Spotify and Tidal APIs. You sign in on their own pages, and no passwords or secrets are stored.

## Setup

### 1. Install Rust

From [rustup.rs](https://rustup.rs). If you have it already, run `rustup update` first.

### 2. Register an app with Spotify

1. Open the [Spotify dashboard](https://developer.spotify.com/dashboard) and choose **Create app**. Spotify asks for a Premium account for this.
2. Add the redirect address `http://127.0.0.1:8888/callback`, exactly like that. `localhost` is not accepted.
3. Tick **Web API**, save, and copy the **Client ID**.

### 3. Register an app with Tidal

1. Open the [Tidal dashboard](https://developer.tidal.com/dashboard) and create an app.
2. Add the same redirect address, `http://127.0.0.1:8888/callback`.
3. Turn on these scopes, which are off at first: `user.read`, `playlists.read`, `playlists.write`, `search.read`.
4. Copy the **Client ID**.

### 4. Fill in the settings

Copy `.env.example` to `.env` and put in both client IDs. Client secrets are not needed.

### 5. Run it

See first what would happen, without changing anything on Tidal:

```
cargo run --release -- --dry-run
```

Then for real:

```
cargo run --release
```

The first time, your browser opens twice to sign in. To have it as a command of its own, run `cargo install --path .` and use `spotify-to-tidal` instead of `cargo run --release --`. It reads `.env` and the `data` folder from the folder you run it in.

## On a server

`spotify-to-tidal watch` looks at Spotify every 15 minutes and syncs the playlists that changed. A look costs two small requests, so it can be often. Once a day it goes through all playlists, for songs that have come to Tidal since.

On TrueNAS:

1. Make a dataset for the app, such as `apps/spotify-to-tidal`. If you have synced from your computer already, copy what is in your `data` folder there.
2. Let the app write to it:

   ```
   sudo chown -R 568:568 /mnt/Pool2/apps/spotify-to-tidal
   ```

3. Go to **Apps > Discover Apps > ⋮ > Install via YAML**, paste [compose.yaml](compose.yaml), and fill in your client IDs and the path.
4. Sign in, unless you copied your `data` folder:

   ```
   sudo docker exec -it spotify-to-tidal spotify-to-tidal login
   ```

   Open the address it shows in any browser. After you agree, the browser ends on a page that does not load. Copy the address of that page and paste it in the terminal.

The log in the TrueNAS app shows every song that was added or removed. The other commands work in the same way, for example `sudo docker exec -it spotify-to-tidal spotify-to-tidal review`.

Do not keep syncing from your computer with a copy of the same `data` folder: a sign-in can only be renewed in one place. Sign in again on one of them if you want both.

## Options

| Option | What it does |
|---|---|
| `--playlist "Name"` | Only this playlist. Can be repeated. |
| `--include-followed` | Also playlists by other people. Spotify only shares the songs of those you work on together. |
| `--dry-run` | Shows what would change. |
| `--verbose` | Shows every added song and what it was matched with. |
| `--retry` | Searches again now for songs that were not found. This happens weekly by itself. |
| `--add-doubtful` | Adds doubtful matches without asking. |
| `--restore` | Adds songs again that are gone from the Tidal playlist. |
| `--exact` | Also removes songs from Tidal that were never in the Spotify playlist. Look first with `--dry-run --verbose`. |
| `--remove-many` | Removes songs even if that is a large part of a playlist. |
| `--data-dir FOLDER` | Where sign-ins and found songs are kept. The default is `data`. |

## Commands

| Command | What it does |
|---|---|
| `watch` | Keeps running, and syncs whenever a playlist changes on Spotify. `--every MINUTES` or `CHECK_EVERY` sets how often it looks. Takes the options above too. |
| `report` | Lists the songs that are not on Tidal or need a check. |
| `review` | Shows the doubtful matches one by one, for you to accept or reject. |
| `fix SPOTIFY-LINK TIDAL-LINK` | Says yourself which Tidal song it is. |
| `login` | Signs in again, for example with another account. |

## Good to know

- A Tidal playlist with the same name is filled up instead of made twice. New ones are only visible to people with the link.
- Songs that are in the Tidal playlist already, even as another release, are not added again.
- A song is only removed from Tidal when it was in the Spotify playlist at an earlier sync and is not any more. Songs you added on Tidal yourself stay; `--verbose` lists them.
- When more than 10 songs and more than a quarter of a playlist would go at once, nothing is removed until you say so with `--remove-many`. This is in case Spotify sends an incomplete list.
- `removed.txt` in the `data` folder lists everything that was removed, with links.
- A playlist you delete on Spotify stays on Tidal.
- A song you remove on Tidal stays removed, unless you use `--restore`.
- A song that is in a playlist twice is twice on Tidal too. The single and the album version of a song may be one song on Tidal, and are there once.
- Local files are looked for on Tidal when they have an artist and a title. Podcasts are skipped.
- Tidal deletes releases now and then, mostly when a label puts up a new one. Once a week the sync finds those songs again and swaps them.
- Playlist covers cannot be copied: Tidal does not let other apps set them.
- The `data` folder holds your sign-ins. Do not share it.

## Development

`cargo test` runs everything, including whole syncs against pretend versions of both services. The matching rules are in `src/matching`, and `examples/match_bench.rs` scores them on a list of songs.

`sync.py` is the earlier Python version.

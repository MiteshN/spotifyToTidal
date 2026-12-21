use std::collections::BTreeSet;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, Parser, Subcommand};

use spotify_to_tidal::app::{self, App, Settings};
use spotify_to_tidal::auth::SignInNeeded;
use spotify_to_tidal::files;
use spotify_to_tidal::matching::Song;
use spotify_to_tidal::state::{Answer, State};
use spotify_to_tidal::sync::{Options, Screen, Sync};
use spotify_to_tidal::watch::Watch;

/// Makes your Tidal playlists the same as your Spotify playlists, and keeps them that way.
#[derive(Parser)]
#[command(version, args_conflicts_with_subcommands = true)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    sync: SyncArgs,
    /// Where sign-ins and found songs are kept
    #[arg(long, global = true, env = "DATA_DIR", default_value = "data", value_name = "FOLDER")]
    data_dir: PathBuf,
}

#[derive(Subcommand)]
enum Command {
    /// Sync your playlists (also what happens without a command)
    Sync(SyncArgs),
    /// Keep running, and sync whenever a playlist changes on Spotify
    Watch {
        /// Minutes between two looks at Spotify
        #[arg(long, env = "CHECK_EVERY", default_value_t = 15, value_name = "MINUTES",
              value_parser = clap::value_parser!(u64).range(1..=1440))]
        every: u64,
        #[command(flatten)]
        sync: SyncArgs,
    },
    /// Sign in to Spotify and Tidal again
    Login,
    /// List the songs that are not on Tidal or need a check
    Report,
    /// Go through the doubtful matches and say which are right
    Review,
    /// Say which Tidal song a Spotify song is
    Fix {
        /// Link to the song on Spotify
        spotify: String,
        /// Link to the song on Tidal
        tidal: String,
    },
}

#[derive(Args, Default)]
struct SyncArgs {
    /// Only this playlist, in upper or lower case; can be repeated
    #[arg(long, value_name = "NAME")]
    playlist: Vec<String>,
    /// Also playlists by other people that you follow
    #[arg(long)]
    include_followed: bool,
    /// Show what would change, without changing anything on Tidal
    #[arg(long)]
    dry_run: bool,
    /// Show every song that is added and what it was matched with
    #[arg(long, short)]
    verbose: bool,
    /// Search again now for songs that were not found (happens weekly by itself)
    #[arg(long)]
    retry: bool,
    /// Add doubtful matches too, instead of leaving them for "review"
    #[arg(long)]
    add_doubtful: bool,
    /// Add songs again that are gone from the Tidal playlist
    #[arg(long)]
    restore: bool,
    /// Also remove songs from Tidal that were never in the Spotify playlist
    #[arg(long)]
    exact: bool,
    /// Remove songs even if that is a large part of a playlist
    #[arg(long)]
    remove_many: bool,
}

impl From<SyncArgs> for Options {
    fn from(args: SyncArgs) -> Self {
        Options {
            followed: args.include_followed,
            only: args.playlist,
            dry_run: args.dry_run,
            verbose: args.verbose,
            again: args.retry,
            doubtful: args.add_doubtful,
            restore: args.restore,
            exact: args.exact,
            many: args.remove_many,
            changed: false,
            brief: false,
        }
    }
}

fn main() -> ExitCode {
    // A missing .env is fine when the variables are set another way. Read first, for some set options.
    let settings = match dotenvy::dotenv() {
        Err(e) if !e.not_found() => Err(anyhow!("could not read .env: {e}")),
        _ => Ok(()),
    };
    match settings.and_then(|()| run(Cli::parse())) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("\nError: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<bool> {
    let data = cli.data_dir;
    if let Some(Command::Watch { every, sync }) = cli.command {
        if sync.dry_run {
            bail!("--dry-run is for a single sync, not for watch");
        }
        Watch::new(settings(&data)?, sync.into()).run(Duration::from_secs(every * 60));
    }
    let _lock = match cli.command {
        Some(Command::Report) => None,
        _ => Some(files::lock(&data, || println!("Waiting for another run to finish..."))?),
    };
    let args = match cli.command {
        Some(Command::Report) => return report(&app::state(&data)?),
        Some(Command::Review) => return review(&mut app::state(&data)?),
        Some(Command::Login) => {
            connect(&data, true)?;
            println!("Signed in to both.");
            return Ok(true);
        }
        Some(Command::Fix { spotify, tidal }) => return fix(&mut connect(&data, false)?, &spotify, &tidal),
        Some(Command::Sync(args)) => args,
        Some(Command::Watch { .. }) => unreachable!("handled above"),
        None => cli.sync,
    };
    let mut app = connect(&data, false)?;
    let dry_run = args.dry_run;
    let mut sync = Sync {
        spotify: &mut app.spotify,
        tidal: &mut app.tidal,
        state: &mut app.state,
        options: args.into(),
        screen: Screen::default(),
    };
    let (outcomes, failed) = sync.run()?;
    let sum = |f: fn(&spotify_to_tidal::sync::Outcome) -> usize| outcomes.iter().map(f).sum::<usize>();
    println!(
        "\n{} playlists done. {}: {} added, {} removed, {} moved.",
        outcomes.len(),
        if dry_run { "Songs that would be" } else { "Songs" },
        sum(|o| o.added),
        sum(|o| o.removed),
        sum(|o| o.moved)
    );
    if sum(|o| o.extra) > 0 {
        println!(
            "{} songs are only on Tidal and stay there. --verbose lists them, --exact removes them.",
            sum(|o| o.extra)
        );
    }
    if sum(|o| o.dead) > 0 {
        println!(
            "{} entries can no longer be played, because Tidal deleted them. --exact removes them.",
            sum(|o| o.dead)
        );
    }
    if sum(|o| o.check) > 0 {
        println!(
            "{} matches are doubtful and were left out. Look at them with: spotify-to-tidal review",
            sum(|o| o.check)
        );
    }
    if sum(|o| o.missing) > 0 {
        println!("{} songs were not found on Tidal. List them with: spotify-to-tidal report", sum(|o| o.missing));
    }
    if failed > 0 {
        println!("{failed} playlists were skipped, see above.");
    }
    Ok(failed == 0)
}

fn settings(data: &std::path::Path) -> Result<Settings> {
    Settings::read(data, |name| std::env::var(name).ok())
}

fn connect(data: &std::path::Path, anew: bool) -> Result<App> {
    let settings = settings(data)?;
    let mut app = App::new(&settings)?;
    let needed = anew || app.signed_in().is_err_and(|e| e.is::<SignInNeeded>());
    let typed = needed.then(typed_lines);
    app.sign_in(anew, typed.as_ref(), |name, address| {
        println!("\nSign in to {name} in your browser. If it does not open, go to:\n{address}\n");
        println!("Is that browser on another computer? Then its last page does not load. Paste its address here.");
        let _ = open::that_detached(address);
    })?;
    Ok(app)
}

/// What is typed, line by line, while something else goes on.
fn typed_lines() -> Receiver<String> {
    let (send, lines) = channel();
    std::thread::spawn(move || std::io::stdin().lock().lines().map_while(|l| l.ok()).try_for_each(|l| send.send(l)));
    lines
}

fn report(state: &State) -> Result<bool> {
    let mut any = false;
    for playlist in state.playlists.values() {
        let of = |answer: Answer| {
            let unique: BTreeSet<&String> = playlist.songs.iter().collect();
            let found = unique.into_iter().filter_map(|id| state.songs.get(id));
            found.filter(move |f| f.answer == answer).collect::<Vec<_>>()
        };
        let (missing, check) = (of(Answer::Missing), of(Answer::Check));
        if missing.is_empty() && check.is_empty() {
            continue;
        }
        any = true;
        println!("\n{}", playlist.name);
        for f in missing {
            println!("  not on Tidal: {}", f.song.in_full());
        }
        for f in check {
            println!("  to check:     {}", f.song.in_full());
            if let Some(t) = &f.tidal {
                println!("       maybe:   {}  ({})", t.in_full(), f.reason);
            }
        }
    }
    if !any {
        println!("Nothing to report: every song seen so far was found.");
    }
    Ok(true)
}

fn review(state: &mut State) -> Result<bool> {
    let ids: Vec<String> = state
        .songs
        .iter()
        .filter(|(_, f)| f.answer == Answer::Check && f.tidal.is_some())
        .map(|(id, _)| id.clone())
        .collect();
    if ids.is_empty() {
        println!("No doubtful matches.");
        return Ok(true);
    }
    let mut lines = std::io::stdin().lock().lines();
    let mut accepted = 0;
    'songs: for (n, id) in ids.iter().enumerate() {
        let Some(found) = state.songs.get_mut(id) else { continue };
        let Some(tidal) = found.tidal.clone() else { continue };
        println!("\n{} of {}: {}", n + 1, ids.len(), found.reason);
        println!("  Spotify  {}", found.song.in_full());
        if !id.starts_with("spotify:local:") {
            println!("           https://open.spotify.com/track/{id}");
        }
        println!("  Tidal    {}\n           https://tidal.com/track/{}", tidal.in_full(), tidal.id);
        loop {
            print!("The same song? [y]es, [n]o, [s]kip, [q]uit: ");
            std::io::stdout().flush()?;
            let Some(answer) = lines.next().transpose()? else { break 'songs };
            match answer.trim().to_lowercase().as_str() {
                "y" | "yes" => {
                    found.answer = Answer::Chosen;
                    accepted += 1;
                }
                "n" | "no" => {
                    found.rejected.insert(tidal.id.clone());
                    found.answer = Answer::Missing;
                    found.tidal = None;
                    // Look for another one at the next sync.
                    found.checked = 0;
                }
                "s" | "skip" => {}
                "q" | "quit" => break 'songs,
                _ => continue,
            }
            break;
        }
        state.revisit(id);
        state.save()?;
    }
    println!("\n{accepted} accepted. The next sync adds them.");
    Ok(true)
}

/// The id in a song link of either service, or the id itself.
fn song_id(link: &str) -> Result<String> {
    let mut part = link.trim();
    for sign in ["spotify:track:", "/track/"] {
        part = part.split_once(sign).map_or(part, |(_, rest)| rest);
    }
    let id = part.split(['?', '/', '#']).next().unwrap_or_default();
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        bail!("\"{link}\" is no link to a song");
    }
    Ok(id.to_string())
}

fn fix(app: &mut App, spotify: &str, tidal: &str) -> Result<bool> {
    let (from, to) = (song_id(spotify)?, song_id(tidal)?);
    let song: Song = app.spotify.song(&from)?;
    let found = app.tidal.by_ids(std::slice::from_ref(&to))?;
    let target = found.iter().find(|s| s.id == to).context("Tidal has no song with that link")?;
    app.state.record(&song, Answer::Chosen, Some(target), "chosen by you");
    app.state.revisit(&from);
    app.state.save()?;
    let shown = &app.state.songs[&from];
    println!("Spotify  {}\nTidal    {}", shown.song.in_full(), spotify_to_tidal::state::Brief::from(target).in_full());
    println!("Saved. The next sync puts it in, instead of what was there for this song.");
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links() {
        for link in [
            "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC?si=abc",
            "https://open.spotify.com/intl-de/track/4uLU6hMCjMI75M1A2tKUQC",
            "spotify:track:4uLU6hMCjMI75M1A2tKUQC",
            "4uLU6hMCjMI75M1A2tKUQC",
        ] {
            assert_eq!(song_id(link).unwrap(), "4uLU6hMCjMI75M1A2tKUQC");
        }
        assert_eq!(song_id("https://tidal.com/browse/track/77640617/u").unwrap(), "77640617");
        assert_eq!(song_id("https://listen.tidal.com/album/1/track/77640617").unwrap(), "77640617");
        assert!(song_id("https://open.spotify.com/playlist/abc").is_err());
        assert!(song_id("").is_err());
    }

    #[test]
    fn commands_and_flags() {
        let cli = |args: &str| Cli::try_parse_from(args.split(' '));
        assert_eq!(cli("x --playlist A --playlist B --dry-run").unwrap().sync.playlist, ["A", "B"]);
        assert!(matches!(cli("x report --data-dir d").unwrap().command, Some(Command::Report)));
        assert!(matches!(cli("x sync -v").unwrap().command, Some(Command::Sync(a)) if a.verbose));
        assert!(cli("x fix onlyone").is_err());
        assert!(matches!(cli("x watch --every 5 --exact").unwrap().command, Some(Command::Watch { every: 5, .. })));
        assert!(cli("x watch --every 0").is_err());
    }
}

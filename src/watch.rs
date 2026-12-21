//! Keeps Tidal up to date by itself: looks at Spotify now and then, and syncs what changed.

use std::time::Duration;

use anyhow::Result;

use crate::app::{App, Settings};
use crate::files;
use crate::state::{clock, now};
use crate::sync::{Options, Outcome, Screen, Sync};

/// Every playlist is gone through this often even when Spotify did not change: Tidal may have, and songs that
/// were missing may be there by now.
const FULL_EVERY: u64 = 24 * 3600;

pub struct Watch {
    pub settings: Settings,
    pub options: Options,
    /// Said once, not at every check.
    problem: Option<String>,
}

impl Watch {
    pub fn new(settings: Settings, options: Options) -> Self {
        Watch { settings, options, problem: None }
    }

    /// Checks forever.
    pub fn run(&mut self, every: Duration) -> ! {
        println!("Checking Spotify every {} minutes.", every.as_secs() / 60);
        loop {
            let result = self.check(Screen::default());
            if let Some(news) = self.news(&result) {
                println!("{}  {news}", clock(now()));
            }
            std::thread::sleep(every);
        }
    }

    /// One look at Spotify, and a sync of the playlists that changed.
    pub fn check(&self, screen: Screen) -> Result<Vec<Outcome>> {
        // Loaded anew every time, for someone may have signed in or reviewed matches in between.
        let _lock = files::lock(&self.settings.data, || {})?;
        let mut app = App::new(&self.settings)?;
        app.signed_in()?;
        let full = now().saturating_sub(app.state.full_at) >= FULL_EVERY;
        let options = Options { changed: !full, brief: true, verbose: true, ..self.options.clone() };
        let mut sync =
            Sync { spotify: &mut app.spotify, tidal: &mut app.tidal, state: &mut app.state, options, screen };
        let (outcomes, _) = sync.run()?;
        if full {
            app.state.full_at = now();
            app.state.save()?;
        }
        Ok(outcomes)
    }

    /// What to say about a check, if it is anything new.
    pub fn news<T>(&mut self, result: &Result<T>) -> Option<String> {
        let problem = result.as_ref().err().map(|e| format!("{e:#}"));
        if problem == self.problem {
            return None;
        }
        self.problem = problem;
        Some(self.problem.clone().unwrap_or("Working again.".into()))
    }
}

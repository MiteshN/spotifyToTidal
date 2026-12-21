//! Everything the commands need, put together from the settings.

use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::time::Duration;

use anyhow::{Context, Result, bail};

use crate::api::{self, Api, Pace};
use crate::auth::{Service, Session};
use crate::spotify::{self, Spotify};
use crate::state::State;
use crate::tidal::{self, Tidal};

#[derive(Clone, Debug)]
pub struct Settings {
    pub spotify: Service,
    pub tidal: Service,
    pub spotify_api: String,
    pub tidal_api: String,
    pub data: PathBuf,
    pub pace: Pace,
}

const SIGN_IN_TIME: Duration = Duration::from_secs(300);
const REDIRECT: &str = "http://127.0.0.1:8888/callback";

impl Settings {
    /// Reads the settings, from the environment or an `.env` file.
    pub fn read(data: &Path, get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let get = |name: &str| get(name).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let mut missing = Vec::new();
        let mut id = |name: &str| {
            get(name).filter(|v| !v.starts_with("your_")).unwrap_or_else(|| {
                missing.push(name.to_string());
                String::new()
            })
        };
        let (spotify_id, tidal_id) = (id("SPOTIFY_CLIENT_ID"), id("TIDAL_CLIENT_ID"));
        if !missing.is_empty() {
            bail!(
                "{} not set. Copy .env.example to .env and fill it in; the README says where to get them",
                missing.join(" and ")
            );
        }
        let redirect = |name: &str| get(name).unwrap_or_else(|| REDIRECT.to_string());
        Ok(Settings {
            spotify: Service {
                name: "Spotify",
                authorize_url: "https://accounts.spotify.com/authorize".into(),
                token_url: "https://accounts.spotify.com/api/token".into(),
                client_id: spotify_id,
                redirect_uri: redirect("SPOTIFY_REDIRECT_URI"),
                scopes: spotify::SCOPES,
                patience: SIGN_IN_TIME,
            },
            tidal: Service {
                name: "Tidal",
                authorize_url: "https://login.tidal.com/authorize".into(),
                token_url: "https://auth.tidal.com/v1/oauth2/token".into(),
                client_id: tidal_id,
                redirect_uri: redirect("TIDAL_REDIRECT_URI"),
                scopes: tidal::SCOPES,
                patience: SIGN_IN_TIME,
            },
            spotify_api: spotify::API.into(),
            tidal_api: tidal::API.into(),
            data: data.to_path_buf(),
            pace: Pace::default(),
        })
    }
}

pub struct App {
    pub spotify: Spotify,
    pub tidal: Tidal,
    pub state: State,
}

pub fn state(data: &Path) -> Result<State> {
    State::load(&data.join("state.json"))
}

impl App {
    pub fn new(settings: &Settings) -> Result<Self> {
        let agent = api::agent();
        let session =
            |service: &Service, file: &str| Session::new(service.clone(), settings.data.join(file), agent.clone());
        let spotify = session(&settings.spotify, "spotify_token.json")?;
        let tidal = session(&settings.tidal, "tidal_token.json")?;
        Ok(App {
            spotify: Spotify {
                api: Api::new(spotify, agent.clone(), &settings.spotify_api, "application/json", settings.pace),
            },
            tidal: Tidal::new(Api::new(tidal, agent.clone(), &settings.tidal_api, tidal::MEDIA, settings.pace)),
            state: state(&settings.data)?,
        })
    }

    /// Fails unless both services accept the saved sign-in.
    pub fn signed_in(&mut self) -> Result<()> {
        self.spotify.api.session.access()?;
        self.tidal.api.session.access()?;
        Ok(())
    }

    /// Signs in where needed, or everywhere when `anew`. `show` opens an address for a service. `typed` gets
    /// the address the browser ended on, for a browser on another computer.
    pub fn sign_in(&mut self, anew: bool, typed: Option<&Receiver<String>>, show: impl Fn(&str, &str)) -> Result<()> {
        for session in [&mut self.spotify.api.session, &mut self.tidal.api.session] {
            let name = session.service.name;
            let needed = anew
                || match session.access() {
                    Ok(_) => false,
                    Err(e) if e.is::<crate::auth::SignInNeeded>() => true,
                    Err(e) => return Err(e),
                };
            if needed {
                session
                    .sign_in(typed, |address| show(name, address))
                    .with_context(|| format!("could not sign in to {name}"))?;
            }
        }
        Ok(())
    }
}

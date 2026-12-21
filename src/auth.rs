//! Signing in with the browser (OAuth with PKCE), for both services. Needs no client secret.

use std::path::PathBuf;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

use crate::files;
use crate::loopback::Loopback;

#[derive(Clone, Debug)]
pub struct Service {
    pub name: &'static str,
    pub authorize_url: String,
    pub token_url: String,
    pub client_id: String,
    pub redirect_uri: String,
    pub scopes: &'static str,
    /// How long signing in with the browser may take.
    pub patience: Duration,
}

#[derive(Clone, Serialize, Deserialize)]
struct Tokens {
    access_token: String,
    refresh_token: Option<String>,
    /// Seconds since 1970.
    expires_at: u64,
}

#[derive(Deserialize)]
struct TokenReply {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

pub struct Session {
    pub service: Service,
    agent: ureq::Agent,
    file: PathBuf,
    tokens: Option<Tokens>,
}

/// The service no longer accepts the saved sign-in.
#[derive(Debug)]
pub struct SignInNeeded(&'static str);

impl std::fmt::Display for SignInNeeded {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "you need to sign in to {}, with: spotify-to-tidal login", self.0)
    }
}
impl std::error::Error for SignInNeeded {}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|e| anyhow!("no random numbers from the system: {e}"))?;
    Ok(bytes)
}

/// A random UUID, to mark a request so repeating it does nothing twice.
pub fn unique_key() -> Result<String> {
    let mut b: [u8; 16] = random()?;
    b[6] = b[6] & 0x0f | 0x40;
    b[8] = b[8] & 0x3f | 0x80;
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    Ok([&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]].join("-"))
}

impl Session {
    pub fn new(service: Service, file: PathBuf, agent: ureq::Agent) -> Result<Self> {
        let tokens = files::read(&file)?;
        Ok(Session { service, agent, file, tokens })
    }

    /// A token that is good for the next minute at least.
    pub fn access(&mut self) -> Result<String> {
        match &self.tokens {
            None => Err(SignInNeeded(self.service.name).into()),
            Some(t) if t.expires_at > now() + 60 => Ok(t.access_token.clone()),
            Some(_) => self.refresh(),
        }
    }

    /// Trades the refresh token for a new access token.
    pub fn refresh(&mut self) -> Result<String> {
        let old = self.tokens.as_ref().and_then(|t| t.refresh_token.clone()).ok_or(SignInNeeded(self.service.name))?;
        let client_id = self.service.client_id.clone();
        let form = [("grant_type", "refresh_token"), ("refresh_token", &old), ("client_id", &client_id)];
        self.fetch(&form, Some(&old))
    }

    fn fetch(&mut self, form: &[(&str, &str)], old_refresh: Option<&str>) -> Result<String> {
        let name = self.service.name;
        let mut tries = 0;
        let (status, text) = loop {
            tries += 1;
            let problem = match self.agent.post(&self.service.token_url).send_form(form.iter().copied()) {
                Ok(mut reply) => {
                    let status = reply.status().as_u16();
                    let text = reply.body_mut().read_to_string().unwrap_or_default();
                    if status < 500 && status != 429 {
                        break (status, text);
                    }
                    anyhow!("{name}'s sign-in service answered {status}")
                }
                Err(e) => anyhow::Error::from(e).context(format!("could not reach {name} to sign in")),
            };
            if tries == 4 {
                return Err(problem);
            }
            std::thread::sleep(Duration::from_millis(400 << tries));
        };
        if status != 200 {
            // The reply names the reason but never holds a token.
            let said: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            if old_refresh.is_some() && matches!(status, 400 | 401) {
                return Err(SignInNeeded(name).into());
            }
            let why = said["error_description"].as_str().or(said["error"].as_str()).unwrap_or("no reason given");
            bail!("{name} refused the sign-in ({status}): {why}");
        }
        let reply: TokenReply =
            serde_json::from_str(&text).map_err(|_| anyhow!("{name} sent a sign-in reply that makes no sense"))?;
        let tokens = Tokens {
            access_token: reply.access_token,
            refresh_token: reply.refresh_token.or(old_refresh.map(str::to_string)),
            expires_at: now() + reply.expires_in.unwrap_or(3600),
        };
        files::write(&self.file, &tokens)?;
        Ok(self.tokens.insert(tokens).access_token.clone())
    }

    /// Signs in through the browser. `show` gets the address to open.
    pub fn sign_in(&mut self, typed: Option<&Receiver<String>>, show: impl FnOnce(&str)) -> Result<()> {
        let service = self.service.clone();
        let redirect = Url::parse(&service.redirect_uri)
            .with_context(|| format!("{} is no valid redirect address", service.redirect_uri))?;
        let (Some(host), Some(port)) = (redirect.host_str(), redirect.port_or_known_default()) else {
            bail!("the redirect address {redirect} has no host");
        };
        if redirect.scheme() != "http" || !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
            bail!("the redirect address must be on this computer, like http://127.0.0.1:8888/callback");
        }
        let page = Loopback::open(host.trim_matches(['[', ']']), port)?;

        let verifier = URL_SAFE_NO_PAD.encode(random::<48>()?);
        let state = URL_SAFE_NO_PAD.encode(random::<18>()?);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let address = Url::parse_with_params(
            &service.authorize_url,
            [
                ("response_type", "code"),
                ("client_id", &service.client_id),
                ("redirect_uri", &service.redirect_uri),
                ("scope", service.scopes),
                ("code_challenge_method", "S256"),
                ("code_challenge", &challenge),
                ("state", &state),
            ],
        )?;
        show(address.as_str());
        let code = wait_for_code(&page, typed, &redirect, &state, &service)?;
        let form = [
            ("grant_type", "authorization_code"),
            ("code", &code),
            ("redirect_uri", &service.redirect_uri),
            ("client_id", &service.client_id),
            ("code_verifier", &verifier),
        ];
        self.fetch(&form, None)?;
        Ok(())
    }
}

/// Waits for the browser to come back, ignoring anything else that calls.
fn wait_for_code(
    page: &Loopback,
    typed: Option<&Receiver<String>>,
    redirect: &Url,
    state: &str,
    service: &Service,
) -> Result<String> {
    let name = service.name;
    let end = Instant::now() + service.patience;
    loop {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            bail!("nobody signed in to {name} within {} minutes", service.patience.as_secs().div_ceil(60));
        }
        if let Some(line) = typed.and_then(|t| t.try_recv().ok()).filter(|l| !l.trim().is_empty()) {
            match reply(redirect, line.trim(), state) {
                Some(Ok(code)) => return Ok(code),
                Some(Err(why)) => bail!("{name} did not sign you in: {why}"),
                None => println!("That is not where {name} sends you. The address starts with {redirect}?"),
            }
        }
        let Some(visit) = page.next(left.min(Duration::from_millis(200))) else { continue };
        match reply(redirect, &visit.target, state) {
            Some(Ok(code)) => {
                visit.answer("200 OK", &format!("Signed in to {name}. You can close this tab."));
                return Ok(code);
            }
            Some(Err(why)) => {
                visit.answer("200 OK", &format!("{name} did not sign you in. The terminal says why."));
                bail!("{name} did not sign you in: {why}");
            }
            None => visit.answer("404 Not Found", "Nothing here."),
        }
    }
}

/// The code in the address a browser was sent back to, or why there is none. Nothing when the address
/// does not belong to this sign-in.
fn reply(redirect: &Url, address: &str, state: &str) -> Option<Result<String, String>> {
    let url = redirect.join(address).ok()?;
    let get = |key: &str| url.query_pairs().find(|(k, _)| k == key).map(|(_, v)| v.into_owned());
    if url.path() != redirect.path() || get("state").as_deref() != Some(state) {
        return None;
    }
    let why = || get("error_description").or(get("error")).unwrap_or("no reason given".into());
    Some(get("code").ok_or_else(why))
}

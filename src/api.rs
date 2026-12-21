//! Signed-in JSON requests that wait when told to, and try again after a hiccup.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;

use crate::auth::{Session, unique_key};

/// The service understood the request and refused it.
#[derive(Debug)]
pub struct Refused {
    pub service: &'static str,
    pub status: u16,
    pub detail: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{} answered {}: {}", self.service, self.status, self.detail)
    }
}
impl std::error::Error for Refused {}

/// The status of a refusal, when that is what the error is.
pub fn refusal(error: &anyhow::Error) -> Option<u16> {
    error.downcast_ref::<Refused>().map(|r| r.status)
}

#[derive(Clone, Copy, Debug)]
pub struct Pace {
    /// Between two requests.
    pub gap: Duration,
    /// Before the first repeat; doubles each time.
    pub backoff: Duration,
    pub tries: u32,
    /// A service that asks for more than this is given up on for now.
    pub longest_wait: Duration,
}

impl Default for Pace {
    fn default() -> Self {
        Pace {
            gap: Duration::from_millis(200),
            backoff: Duration::from_secs(1),
            tries: 7,
            longest_wait: Duration::from_secs(120),
        }
    }
}

pub fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .user_agent(concat!("spotify-to-tidal/", env!("CARGO_PKG_VERSION")))
        .build()
        .into()
}

#[derive(Clone, Copy)]
enum Method {
    Get,
    Post,
    Patch,
    Delete,
}

pub struct Api {
    pub session: Session,
    agent: ureq::Agent,
    base: String,
    media: &'static str,
    pace: Pace,
    last: Option<Instant>,
}

impl Api {
    pub fn new(session: Session, agent: ureq::Agent, base: &str, media: &'static str, pace: Pace) -> Self {
        Api { session, agent, base: base.trim_end_matches('/').to_string(), media, pace, last: None }
    }

    pub fn get(&mut self, path: &str, query: &[(&str, &str)]) -> Result<Value> {
        self.send(Method::Get, path, query, &Value::Null)
    }

    pub fn post(&mut self, path: &str, body: &Value) -> Result<Value> {
        self.send(Method::Post, path, &[], body)
    }

    pub fn patch(&mut self, path: &str, body: &Value) -> Result<Value> {
        self.send(Method::Patch, path, &[], body)
    }

    pub fn delete(&mut self, path: &str, body: &Value) -> Result<Value> {
        self.send(Method::Delete, path, &[], body)
    }

    /// Gives the service time to carry something out, longer for each time it was not enough.
    pub fn pause(&self, times: u32) {
        std::thread::sleep(self.pace.backoff * 2u32.pow(times));
    }

    /// Where a path or a "next page" link leads. The sign-in never goes to another server.
    fn address(&self, link: &str) -> Result<String> {
        if link.starts_with(&format!("{}/", self.base)) {
            return Ok(link.to_string());
        }
        if !link.starts_with('/') {
            bail!("{} linked to another server", self.session.service.name);
        }
        // "/v2/playlists/…" and "/playlists/…" both occur.
        let root = url::Url::parse(&self.base)?.path().to_string();
        let path = match link.strip_prefix(root.as_str()) {
            Some(rest) if root != "/" && rest.starts_with('/') => rest,
            _ => link,
        };
        Ok(format!("{}{path}", self.base))
    }

    fn send(&mut self, method: Method, path: &str, query: &[(&str, &str)], body: &Value) -> Result<Value> {
        let service = self.session.service.name;
        let address = self.address(path)?;
        // One key for all repeats, so a request that did arrive is not carried out twice.
        let key = unique_key()?;
        let (mut tries, mut renewed) = (0, 0);
        loop {
            if let Some(last) = self.last {
                std::thread::sleep(self.pace.gap.saturating_sub(last.elapsed()));
            }
            let token = format!("Bearer {}", self.session.access()?);
            self.last = Some(Instant::now());
            let agent = &self.agent;
            let change = match method {
                Method::Get => None,
                Method::Post => Some(agent.post(&address)),
                Method::Patch => Some(agent.patch(&address)),
                Method::Delete => Some(agent.delete(&address).force_send_body()),
            };
            let sent = match change {
                Some(request) => request
                    .header("Authorization", &token)
                    .header("Accept", self.media)
                    .header("Content-Type", self.media)
                    .header("Idempotency-Key", &key)
                    .send(body.to_string()),
                None => agent
                    .get(&address)
                    .header("Authorization", &token)
                    .header("Accept", self.media)
                    .query_pairs(query.iter().copied())
                    .call(),
            };
            let lost = || format!("could not reach {service}");
            let (problem, asked) = match sent {
                Err(e) => (anyhow::Error::from(e).context(lost()), None),
                Ok(mut reply) => {
                    let status = reply.status().as_u16();
                    let asked = reply
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok()?.trim().parse().ok())
                        .map(Duration::from_secs);
                    match reply.body_mut().read_to_string() {
                        Err(e) => (anyhow::Error::from(e).context(lost()), None),
                        Ok(text) if status < 300 => {
                            if text.trim().is_empty() {
                                return Ok(Value::Null);
                            }
                            return serde_json::from_str(&text)
                                .with_context(|| format!("{service} sent a damaged reply"));
                        }
                        Ok(text) => {
                            if status == 401 && renewed < 3 {
                                renewed += 1;
                                self.session.refresh()?;
                                continue;
                            }
                            let refused = Refused { service, status, detail: detail(&text) };
                            if status != 429 && status < 500 {
                                return Err(refused.into());
                            }
                            if status == 429 {
                                // Too fast: stay slower from here on.
                                let slower = self.pace.gap.mul_f32(1.5);
                                self.pace.gap = slower.min(Duration::from_secs(2));
                            }
                            (refused.into(), asked)
                        }
                    }
                }
            };
            tries += 1;
            if tries >= self.pace.tries {
                return Err(problem);
            }
            let wait = asked.unwrap_or(self.pace.backoff * 2u32.pow(tries - 1));
            if wait > self.pace.longest_wait {
                return Err(anyhow!(
                    "{service} asks to wait {} minutes before going on. What was found so far is saved, so just run it again later",
                    wait.as_secs().div_ceil(60)
                ));
            }
            std::thread::sleep(wait);
        }
    }
}

/// The reason in an error reply, from either service's format.
fn detail(text: &str) -> String {
    let said: Value = serde_json::from_str(text).unwrap_or_default();
    let first = &said["errors"][0];
    [&first["detail"], &first["title"], &first["code"], &said["error"]["message"], &said["error"]]
        .iter()
        .find_map(|v| v.as_str())
        .unwrap_or("no reason given")
        .to_string()
}

use std::{io, path::PathBuf};
use tower_pool_proto::{Rgb, Size, valid_term};

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Profile {
    pub term: String,
    pub size: Size,
    /// The terminal's default foreground and background, once one told.
    #[serde(default)]
    pub colors: [Option<Rgb>; 2],
}
impl Default for Profile {
    fn default() -> Self {
        Self {
            term: "xterm-256color".into(),
            size: Size::default(),
            colors: [None; 2],
        }
    }
}
pub(crate) struct Preferences {
    path: PathBuf,
    profile: Profile,
}
impl Preferences {
    /// Preferences only make new sessions more convenient, so a file that
    /// cannot be read or saved never stops the pool or an attach.
    pub(crate) fn open(path: PathBuf) -> Self {
        let saved = match tower_pal::read_private(&path) {
            Ok(bytes) => serde_json::from_slice::<Profile>(&bytes)
                .map_err(io::Error::other)
                .and_then(|profile| {
                    let valid = valid_term(&profile.term)
                        && profile.size.rows > 0
                        && profile.size.cols > 0
                        && profile.size.bounded().is_ok();
                    valid
                        .then_some(profile)
                        .ok_or_else(|| io::Error::other("invalid saved terminal preferences"))
                }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Profile::default()),
            Err(e) => Err(e),
        };
        let profile = saved.unwrap_or_else(|error| {
            eprintln!("tower-terminal-pool: terminal preferences were not read: {error}");
            Profile::default()
        });
        Self { path, profile }
    }
    pub(crate) fn current(&self) -> Profile {
        self.profile.clone()
    }
    pub(crate) fn remember(&mut self, term: String, size: Size) {
        let colors = self.profile.colors;
        self.save(Profile { term, size, colors });
    }
    /// Keeps the colours a terminal reported and returns those now known.
    pub(crate) fn colors(&mut self, colors: [Option<Rgb>; 2]) -> [Option<Rgb>; 2] {
        let mut profile = self.profile.clone();
        for (known, reported) in profile.colors.iter_mut().zip(colors) {
            *known = reported.or(*known);
        }
        self.save(profile);
        self.profile.colors
    }
    fn save(&mut self, profile: Profile) {
        // Most attaches come from the same terminal as the one before.
        if profile == self.profile {
            return;
        }
        let saved = serde_json::to_vec(&profile)
            .map_err(io::Error::other)
            .and_then(|bytes| tower_pal::write_private(&self.path, &bytes));
        if let Err(error) = saved {
            eprintln!("tower-terminal-pool: terminal preferences were not saved: {error}");
        }
        self.profile = profile;
    }
}

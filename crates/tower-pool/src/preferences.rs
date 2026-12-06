use std::{io, path::PathBuf};
use tokio::{sync::watch, task::JoinHandle};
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
    profile: Profile,
    /// What the task that writes the file is to save next.
    changed: watch::Sender<Profile>,
}
impl Preferences {
    /// Preferences only make new sessions more convenient, so a file that
    /// cannot be read or saved never stops the pool or an attach. The file
    /// is written by the task returned, which ends once the preferences are
    /// dropped and the last change is saved: no connection waits for a disk.
    pub(crate) fn open(path: PathBuf) -> (Self, JoinHandle<()>) {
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
        let (changed, mut changes) = watch::channel(profile.clone());
        let saving = tokio::spawn(async move {
            while changes.changed().await.is_ok() {
                let profile = changes.borrow_and_update().clone();
                let path = path.clone();
                let saved = tokio::task::spawn_blocking(move || {
                    serde_json::to_vec(&profile)
                        .map_err(io::Error::other)
                        .and_then(|bytes| tower_pal::write_private(&path, &bytes))
                });
                if let Ok(Err(error)) = saved.await {
                    eprintln!("tower-terminal-pool: terminal preferences were not saved: {error}");
                }
            }
        });
        (Self { profile, changed }, saving)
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
        self.profile = profile.clone();
        self.changed.send_replace(profile);
    }
}

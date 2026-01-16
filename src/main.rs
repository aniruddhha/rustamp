use iced::{
    time,
    widget::{button, column, container, row, scrollable, text, Column},
    Element, Length, Theme,
};
use rodio::{Decoder, OutputStreamBuilder, Sink};
use std::{
    fs,
    io::BufReader,
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
    time::Duration,
};

const MUSIC_DIR: &str = "./music";

fn main() -> iced::Result {
    iced::application(App::new, App::update, App::view)
        .title("RustAmp v1 (Step 4 - Rodio integrated)")
        .theme(Theme::Dark)
        .subscription(App::subscription)
        .run()
}

// ---------------- UI messages ----------------

#[derive(Debug, Clone)]
enum Message {
    Tick,
    SelectSong(usize),
    ReloadSongs,
    PlayPressed,
    PausePressed,
    StopPressed,
}

// ---------------- Player thread protocol ----------------

// UI -> Player
#[derive(Debug)]
enum PlayerCommand {
    Load(PathBuf), // choose a track
    Play,
    Pause,
    Stop,
}

// Player -> UI
#[derive(Debug, Clone)]
enum PlayerEvent {
    StateChanged(PlayerState),
    TrackChanged(Option<PathBuf>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlayerState {
    Stopped,
    Playing,
    Paused,
}

// ---------------- Data model ----------------

#[derive(Debug, Clone)]
struct Song {
    path: PathBuf,
    title: String,
}

// ---------------- App state ----------------

#[derive(Debug)]
struct App {
    songs: Vec<Song>,
    selected: Option<usize>,

    player_tx: mpsc::Sender<PlayerCommand>,
    player_rx: mpsc::Receiver<PlayerEvent>,

    current_track_title: Option<String>,
    player_state: PlayerState,
}

impl App {
    fn new() -> Self {
        let songs = load_songs(MUSIC_DIR);

        let (cmd_tx, cmd_rx) = mpsc::channel::<PlayerCommand>();
        let (evt_tx, evt_rx) = mpsc::channel::<PlayerEvent>();

        spawn_player_thread(cmd_rx, evt_tx);

        Self {
            songs,
            selected: None,
            player_tx: cmd_tx,
            player_rx: evt_rx,
            current_track_title: None,
            player_state: PlayerState::Stopped,
        }
    }

    fn subscription(&self) -> iced::Subscription<Message> {
        time::every(Duration::from_millis(150)).map(|_| Message::Tick)
    }

    fn update(&mut self, message: Message) {
        match message {
            Message::Tick => {
                while let Ok(evt) = self.player_rx.try_recv() {
                    match evt {
                        PlayerEvent::StateChanged(st) => self.player_state = st,
                        PlayerEvent::TrackChanged(path_opt) => {
                            self.current_track_title =
                                path_opt.as_ref().map(|p| file_stem_or_name(p));
                        }
                    }
                }
            }

            Message::SelectSong(i) => {
                self.selected = Some(i);
                if let Some(song) = self.songs.get(i) {
                    let _ = self.player_tx.send(PlayerCommand::Load(song.path.clone()));
                }
            }

            Message::ReloadSongs => {
                self.songs = load_songs(MUSIC_DIR);
                self.selected = None;
                println!("Reloaded songs");
            }

            Message::PlayPressed => {
                let _ = self.player_tx.send(PlayerCommand::Play);
            }

            Message::PausePressed => {
                let _ = self.player_tx.send(PlayerCommand::Pause);
            }

            Message::StopPressed => {
                let _ = self.player_tx.send(PlayerCommand::Stop);
            }
        }
    }

    fn view(&self) -> Element<Message> {
        let state_str = match self.player_state {
            PlayerState::Stopped => "Stopped",
            PlayerState::Playing => "Playing",
            PlayerState::Paused => "Paused",
        };

        let header = column![
            text("RustAmp v1").size(28),
            text("Step 4: Threads + channels + rodio playback").size(14),
            text(format!(
                "Track: {}",
                self.current_track_title.clone().unwrap_or_else(|| "-".into())
            ))
            .size(16),
            text(format!("State: {}", state_str)).size(16),
        ]
        .spacing(6);

        let controls = row![
            button("Play").on_press(Message::PlayPressed),
            button("Pause").on_press(Message::PausePressed),
            button("Stop").on_press(Message::StopPressed),
            button("Reload").on_press(Message::ReloadSongs),
        ]
        .spacing(10);

        let mut list: Column<Message> = column![text("Songs").size(18)].spacing(8);

        if self.songs.is_empty() {
            list = list.push(text("No songs found. Put files in ./music").size(14));
        } else {
            for (i, song) in self.songs.iter().enumerate() {
                let is_selected = self.selected == Some(i);
                let label = if is_selected {
                    format!("▶ {}", song.title)
                } else {
                    song.title.clone()
                };

                list = list.push(
                    button(text(label))
                        .width(Length::Fill)
                        .on_press(Message::SelectSong(i)),
                );
            }
        }

        let song_list = scrollable(list).height(Length::Fill);

        let content = column![header, controls, song_list]
            .padding(16)
            .spacing(16);

        container(content).into()
    }
}

// ---------------- Player thread core (NOW WITH AUDIO) ----------------

fn spawn_player_thread(rx: mpsc::Receiver<PlayerCommand>, ui_evt: mpsc::Sender<PlayerEvent>) {
    thread::spawn(move || {
        // Open system default audio output.
        // Keep this value alive for the entire thread lifetime.
        let stream = OutputStreamBuilder::open_default_stream()
            .expect("Failed to open default audio output stream");

        let mut state = PlayerState::Stopped;
        let mut loaded_track: Option<PathBuf> = None;
        let mut sink: Option<Sink> = None;

        let emit_state = |ui_evt: &mpsc::Sender<PlayerEvent>, st: PlayerState| {
            let _ = ui_evt.send(PlayerEvent::StateChanged(st));
        };

        let emit_track = |ui_evt: &mpsc::Sender<PlayerEvent>, p: Option<PathBuf>| {
            let _ = ui_evt.send(PlayerEvent::TrackChanged(p));
        };

        // Initial UI state
        emit_state(&ui_evt, state);
        emit_track(&ui_evt, None);

        for cmd in rx {
            match cmd {
                PlayerCommand::Load(path) => {
                    // Stop current playback when selecting a new track (simple v1 behavior)
                    if let Some(s) = sink.take() {
                        s.stop();
                    }
                    state = PlayerState::Stopped;
                    emit_state(&ui_evt, state);

                    loaded_track = Some(path.clone());
                    emit_track(&ui_evt, Some(path));
                }

                PlayerCommand::Play => {
                    let Some(path) = loaded_track.clone() else {
                        println!("[core] Play ignored (no track loaded)");
                        continue;
                    };

                    match state {
                        PlayerState::Paused => {
                            // Resume
                            if let Some(s) = &sink {
                                s.play();
                                state = PlayerState::Playing;
                                emit_state(&ui_evt, state);
                            }
                        }
                        PlayerState::Playing => {
                            // Already playing — do nothing
                        }
                        PlayerState::Stopped => {
                            // Start playback from beginning (simple v1)
                            if let Some(old) = sink.take() {
                                old.stop();
                            }

                            match fs::File::open(&path) {
                                Ok(file) => {
                                    let reader = BufReader::new(file);

                                    match Decoder::try_from(reader) {
                                        Ok(source) => {
                                            let new_sink = Sink::connect_new(&stream.mixer());
                                            new_sink.append(source);
                                            new_sink.play();

                                            sink = Some(new_sink);
                                            state = PlayerState::Playing;
                                            emit_state(&ui_evt, state);
                                        }
                                        Err(e) => {
                                            eprintln!("[core] Decode error: {e:?}");
                                            state = PlayerState::Stopped;
                                            emit_state(&ui_evt, state);
                                        }
                                    }
                                }
                                Err(e) => {
                                    eprintln!("[core] File open error: {e:?}");
                                    state = PlayerState::Stopped;
                                    emit_state(&ui_evt, state);
                                }
                            }
                        }
                    }
                }

                PlayerCommand::Pause => {
                    // Only pause when playing
                    if state == PlayerState::Playing {
                        if let Some(s) = &sink {
                            s.pause();
                            state = PlayerState::Paused;
                            emit_state(&ui_evt, state);
                        }
                    }
                }

                PlayerCommand::Stop => {
                    if let Some(s) = sink.take() {
                        s.stop();
                    }
                    state = PlayerState::Stopped;
                    emit_state(&ui_evt, state);
                }
            }
        }
    });
}

// ---------------- File scanning helpers (same as Step 2/3) ----------------

fn load_songs(dir: &str) -> Vec<Song> {
    let mut out = Vec::new();

    let Ok(entries) = fs::read_dir(dir) else {
        return out;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if !is_supported_audio(&path) {
            continue;
        }

        out.push(Song {
            title: file_stem_or_name(&path),
            path,
        });
    }

    out.sort_by(|a, b| a.title.to_lowercase().cmp(&b.title.to_lowercase()));
    out
}

fn is_supported_audio(path: &Path) -> bool {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_lowercase())
    {
        Some(ext) if matches!(ext.as_str(), "mp3" | "wav" | "flac" | "ogg" | "m4a") => true,
        _ => false,
    }
}

fn file_stem_or_name(path: &Path) -> String {
    path.file_stem()
        .or_else(|| path.file_name())
        .and_then(|s| s.to_str())
        .unwrap_or("Unknown")
        .to_string()
}

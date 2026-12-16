use std::io::{self, Stdout};
use std::time::Duration;

use anyhow::{Context, Result};
#[cfg(unix)]
use crossterm::event::{
    KeyboardEnhancementFlags, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::{
    cursor::Show,
    event::{
        self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event as TerminalEvent, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEventKind,
    },
    execute,
    terminal::{
        disable_raw_mode, enable_raw_mode, BeginSynchronizedUpdate, EndSynchronizedUpdate,
        EnterAlternateScreen, LeaveAlternateScreen,
    },
};
use ratatui::{backend::CrosstermBackend, Terminal};

use crate::loop_cmd::Settings;

use super::{render, state::Chat};

pub(super) const FRAME_INTERVAL: Duration = Duration::from_millis(33);
pub(super) type Screen = Terminal<CrosstermBackend<Stdout>>;

pub(super) fn terminal_event() -> Result<Option<TerminalEvent>> {
    // Mouse capture also reports motion. Drain it without scheduling a redraw for each event.
    for _ in 0..32 {
        if !event::poll(Duration::ZERO)? {
            break;
        }
        let input = event::read()?;
        if !matches!(input, TerminalEvent::Mouse(mouse)
            if !matches!(mouse.kind, MouseEventKind::ScrollUp | MouseEventKind::ScrollDown | MouseEventKind::Down(MouseButton::Left)))
        {
            return Ok(Some(input));
        }
    }
    Ok(None)
}

pub(super) fn is_exit(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('c' | 'd')) && key.modifiers.contains(KeyModifiers::CONTROL)
}

pub(super) fn draw(screen: &mut Screen, chat: &mut Chat, settings: &Settings) -> Result<()> {
    execute!(screen.backend_mut(), BeginSynchronizedUpdate)?;
    let drawn = screen
        .draw(|frame| render::draw(frame, chat, settings.model.as_deref()))
        .map(|_| ());
    let ended = execute!(screen.backend_mut(), EndSynchronizedUpdate);
    drawn.and(ended)?;
    Ok(())
}

pub(super) struct TerminalGuard;

pub(super) fn open() -> Result<(TerminalGuard, Screen)> {
    let guard = TerminalGuard::enter()?;
    let screen = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    Ok((guard, screen))
}

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode().context("enable terminal raw mode")?;
        let guard = Self;
        execute!(
            io::stdout(),
            EnterAlternateScreen,
            EnableBracketedPaste,
            EnableMouseCapture
        )?;
        // Terminals with the enhanced keyboard protocol can distinguish Shift+Enter from Enter.
        #[cfg(unix)]
        execute!(
            io::stdout(),
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )?;
        Ok(guard)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        let _ = execute!(io::stdout(), PopKeyboardEnhancementFlags);
        let _ = execute!(
            io::stdout(),
            DisableMouseCapture,
            DisableBracketedPaste,
            LeaveAlternateScreen,
            Show
        );
        let _ = disable_raw_mode();
    }
}

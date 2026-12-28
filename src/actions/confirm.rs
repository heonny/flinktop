//! The steps between choosing an action and sending it. Only this module can make a
//! `Confirmed`, without which nothing is sent, and only `Dialog` can move its own stage.

use std::time::{Duration, Instant};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use unicode_width::UnicodeWidthChar;

use super::{Action, Facts, Target};

/// Keys typed before the question appeared can still arrive after it, as over a slow SSH
/// connection.
const DEAF_FOR: Duration = Duration::from_millis(500);

/// The user typed the confirmation and the job was still as shown when asked again.
#[derive(Debug)]
pub struct Confirmed {
    action: Action,
    facts: Facts,
    trigger_id: String,
    is_resend: bool,
}

impl Confirmed {
    pub fn action(&self) -> Action {
        self.action
    }

    pub fn target(&self) -> &Target {
        &self.facts.target
    }

    /// The directory the question named.
    pub fn savepoint_dir(&self) -> Option<&str> {
        self.facts.savepoint_dir.as_ref().ok()?.as_deref()
    }

    pub fn trigger_id(&self) -> &str {
        &self.trigger_id
    }

    /// Whether the same request was sent before and its outcome is unknown.
    pub fn is_resend(&self) -> bool {
        self.is_resend
    }

    #[cfg(test)]
    pub fn for_test(action: Action, trigger_id: &str, is_resend: bool) -> Self {
        Self {
            action,
            facts: super::tests::facts(),
            trigger_id: trigger_id.to_owned(),
            is_resend,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Stage {
    Menu,
    Loading,
    /// Nothing was sent, and why.
    Refused(String),
    Asking {
        facts: Facts,
        input: String,
        /// When the whole question was on the screen first; nothing is heard before.
        shown_at: Option<Instant>,
        note: Option<&'static str>,
    },
    /// Reading the job once more before sending.
    Checking(Facts),
}

pub struct Dialog {
    action: Action,
    target: Target,
    trigger_id: String,
    is_resend: bool,
    stage: Stage,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reaction {
    None,
    Close,
    ReadFacts,
}

impl Dialog {
    /// `resend` is the action that was sent under this id before. Only that one can be sent
    /// again.
    pub fn new(target: Target, trigger_id: String, resend: Option<Action>) -> Self {
        Self {
            action: resend.unwrap_or(Action::ALL[0]),
            target,
            trigger_id,
            is_resend: resend.is_some(),
            stage: Stage::Menu,
        }
    }

    pub fn refused(target: Target, reason: String) -> Self {
        Self {
            stage: Stage::Refused(reason),
            ..Self::new(target, String::new(), None)
        }
    }

    pub fn action(&self) -> Action {
        self.action
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn trigger_id(&self) -> &str {
        &self.trigger_id
    }

    pub fn is_resend(&self) -> bool {
        self.is_resend
    }

    /// What the menu offers.
    pub fn choices(&self) -> Vec<Action> {
        if self.is_resend {
            vec![self.action]
        } else {
            Action::ALL.to_vec()
        }
    }

    fn choose(&mut self, step: isize) {
        let choices = self.choices();
        let at = choices.iter().position(|a| *a == self.action).unwrap_or(0);
        if let Some(action) = at.checked_add_signed(step).and_then(|to| choices.get(to)) {
            self.action = *action;
        }
    }

    pub fn stage(&self) -> &Stage {
        &self.stage
    }

    /// To be called after each draw. A question that did not fit the screen has not been
    /// read, so it takes no answer.
    pub fn drawn(&mut self, is_complete: bool, now: Instant) {
        if let Stage::Asking {
            input, shown_at, ..
        } = &mut self.stage
        {
            if !is_complete {
                *shown_at = None;
                input.clear();
            } else if shown_at.is_none() {
                *shown_at = Some(now);
            }
        }
    }

    /// To be called instead of `handle_key` for keys that arrived together, as pasted text
    /// does where the terminal does not mark it. Windows never does.
    pub fn discard_burst(&mut self) {
        if let Stage::Asking { input, note, .. } = &mut self.stage {
            input.clear();
            *note = Some("Several keys arrived at once, as if pasted. Please type it.");
        }
    }

    /// What to type to confirm.
    pub fn password(&self) -> &str {
        const LENGTH: usize = 6;
        let Target { jid, name, .. } = &self.target;
        match self.action {
            Action::Checkpoint | Action::Savepoint => "yes",
            Action::Stop => match jid.get(..LENGTH) {
                // Such ids are the same on many clusters.
                Some(start) if start.bytes().any(|b| b != b'0') => start,
                _ if can_be_typed_as_shown(name) => name,
                _ => jid,
            },
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent, now: Instant) -> Reaction {
        if key.code == KeyCode::Esc {
            return Reaction::Close;
        }
        let password = self.password().to_owned();
        match &mut self.stage {
            Stage::Menu if key.code == KeyCode::Enter => {
                self.stage = Stage::Loading;
                Reaction::ReadFacts
            }
            Stage::Menu => {
                match key.code {
                    KeyCode::Down | KeyCode::Char('j') => self.choose(1),
                    KeyCode::Up | KeyCode::Char('k') => self.choose(-1),
                    _ => {}
                }
                Reaction::None
            }
            Stage::Asking {
                facts,
                input,
                shown_at,
                note,
            } if shown_at.is_some_and(|at| now >= at + DEAF_FOR) => match key.code {
                KeyCode::Enter if *input == password => {
                    self.stage = Stage::Checking(facts.clone());
                    Reaction::ReadFacts
                }
                KeyCode::Enter => {
                    input.clear();
                    *note = Some("That does not match. Nothing was sent.");
                    Reaction::None
                }
                KeyCode::Backspace => {
                    input.pop();
                    Reaction::None
                }
                KeyCode::Char(ch)
                    if !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                {
                    input.push(ch);
                    Reaction::None
                }
                _ => Reaction::None,
            },
            _ => Reaction::None,
        }
    }

    /// Takes the facts asked for last. The first ones become the question; when read again
    /// after the answer, they have to be the same.
    pub fn apply(&mut self, facts: Result<Facts, String>) -> Option<Confirmed> {
        let facts = match facts {
            Ok(facts) => facts,
            Err(error) => {
                self.stage = Stage::Refused(format!("Could not read the job. {error}"));
                return None;
            }
        };
        if facts.target != self.target {
            self.stage = Stage::Refused(
                "This is no longer the job the menu was opened for: its name or start time \
                 changed."
                    .into(),
            );
            return None;
        }
        if let Some(reason) = facts.refusal(self.action) {
            self.stage = Stage::Refused(reason);
            return None;
        }
        let note = match &self.stage {
            Stage::Checking(shown) if *shown == facts => {
                return Some(Confirmed {
                    action: self.action,
                    facts,
                    trigger_id: self.trigger_id.clone(),
                    is_resend: self.is_resend,
                });
            }
            Stage::Checking(_) => Some("The job changed. Nothing was sent. Please read again."),
            Stage::Loading => None,
            _ => return None,
        };
        self.stage = Stage::Asking {
            facts,
            input: String::new(),
            shown_at: None,
            note,
        };
        None
    }
}

fn can_be_typed_as_shown(name: &str) -> bool {
    let is_visible = |ch: char| ch.width().is_some_and(|width| width > 0);
    !name.is_empty() && name == name.trim() && name.chars().all(is_visible)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{TRIGGER, facts};
    use super::*;

    fn asking(now: Instant) -> Dialog {
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), None);
        assert_eq!(
            dialog.handle_key(KeyCode::Enter.into(), now),
            Reaction::ReadFacts
        );
        assert!(dialog.apply(Ok(facts())).is_none());
        dialog.drawn(true, now);
        dialog
    }

    fn answer(dialog: &mut Dialog, text: &str, at: Instant) -> Reaction {
        for ch in text.chars() {
            dialog.handle_key(KeyCode::Char(ch).into(), at);
        }
        dialog.handle_key(KeyCode::Enter.into(), at)
    }

    #[test]
    fn sends_only_after_the_whole_word_and_a_second_look() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        for wrong in ["", "y", "ye", "yess", "YES", "no"] {
            assert_eq!(
                answer(&mut asking(now), wrong, later),
                Reaction::None,
                "{wrong}"
            );
        }

        let mut dialog = asking(now);
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::ReadFacts);
        let confirmed = dialog.apply(Ok(facts())).unwrap();
        assert_eq!(confirmed.trigger_id(), TRIGGER);
        assert_eq!(confirmed.target(), &facts().target);
    }

    #[test]
    fn ignores_what_was_typed_before_the_question_could_be_read() {
        let now = Instant::now();
        let mut dialog = asking(now);
        assert_eq!(answer(&mut dialog, "yes", now), Reaction::None);
        let later = now + DEAF_FOR;
        assert_eq!(
            dialog.handle_key(KeyCode::Enter.into(), later),
            Reaction::None
        );
    }

    #[test]
    fn takes_no_answer_to_a_question_that_was_not_on_the_screen() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), None);
        dialog.handle_key(KeyCode::Enter.into(), now);
        dialog.apply(Ok(facts()));
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::None);

        dialog.drawn(false, now);
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::None);

        // Made smaller while typing.
        dialog.drawn(true, now);
        dialog.handle_key(KeyCode::Char('y').into(), later);
        dialog.drawn(false, later);
        dialog.drawn(true, later);
        assert_eq!(answer(&mut dialog, "es", later + DEAF_FOR), Reaction::None);

        // Typed whole while it cannot be seen.
        let mut dialog = asking(now);
        dialog.drawn(false, later);
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::None);
    }

    #[test]
    fn typing_can_be_corrected_and_shortcuts_are_not_text() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut dialog = asking(now);
        dialog.handle_key(KeyCode::Char('x').into(), later);
        dialog.handle_key(KeyCode::Backspace.into(), later);
        let control = KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL);
        dialog.handle_key(control, later);
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::ReadFacts);
    }

    #[test]
    fn asks_again_when_the_job_changed_after_the_answer() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut dialog = asking(now);
        answer(&mut dialog, "yes", later);
        let changed = Facts {
            tolerable_failures: Some(3),
            ..facts()
        };

        assert!(dialog.apply(Ok(changed)).is_none());
        let Stage::Asking { input, note, .. } = &dialog.stage else {
            panic!("{:?}", dialog.stage);
        };
        assert!(input.is_empty() && note.is_some());
    }

    #[test]
    fn sends_nothing_when_the_second_look_fails_or_finds_another_job() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut restarted = facts();
        restarted.target.start_time += 1;
        let mut renamed = facts();
        renamed.target.name = "payments".into();
        let mut stopped = facts();
        stopped.state = "FAILING".into();

        for second in [
            Err("timeout".into()),
            Ok(restarted),
            Ok(renamed),
            Ok(stopped),
        ] {
            let mut dialog = asking(now);
            answer(&mut dialog, "yes", later);
            assert!(dialog.apply(second).is_none());
            assert!(matches!(dialog.stage, Stage::Refused(_)));
        }
    }

    #[test]
    fn keys_that_arrive_together_do_not_count() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut dialog = asking(now);
        for ch in "yes".chars() {
            dialog.handle_key(KeyCode::Char(ch).into(), later);
        }
        dialog.discard_burst();
        assert_eq!(answer(&mut dialog, "", later), Reaction::None);
    }

    #[test]
    fn the_menu_moves_between_actions_and_the_question_is_for_the_chosen_one() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), None);
        assert_eq!(dialog.action(), Action::Checkpoint);
        dialog.handle_key(KeyCode::Up.into(), now);
        assert_eq!(dialog.action(), Action::Checkpoint);
        for action in [Action::Savepoint, Action::Stop, Action::Stop] {
            dialog.handle_key(KeyCode::Char('j').into(), now);
            assert_eq!(dialog.action(), action);
        }
        dialog.handle_key(KeyCode::Char('k').into(), now);
        dialog.handle_key(KeyCode::Enter.into(), now);
        dialog.apply(Ok(facts()));
        dialog.drawn(true, now);
        // Text by now, and the choice is made.
        dialog.handle_key(KeyCode::Up.into(), later);
        dialog.handle_key(KeyCode::Char('k').into(), later);
        dialog.handle_key(KeyCode::Backspace.into(), later);
        assert_eq!(answer(&mut dialog, "yes", later), Reaction::ReadFacts);
        let confirmed = dialog.apply(Ok(facts())).unwrap();
        assert_eq!(confirmed.action(), Action::Savepoint);
        assert_eq!(confirmed.savepoint_dir(), Some("s3://sp"));
    }

    #[test]
    fn a_stop_takes_the_start_of_the_job_id_and_nothing_else() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let ask = |jid: &str, name: &str| {
            let mut facts = facts();
            facts.target.jid = jid.into();
            facts.target.name = name.into();
            let mut dialog = Dialog::new(facts.target.clone(), TRIGGER.into(), None);
            for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
                dialog.handle_key(key.into(), now);
            }
            dialog.apply(Ok(facts));
            dialog.drawn(true, now);
            dialog
        };
        let jid = facts().target.jid;
        for wrong in ["", "yes", "3f9a1", "3F9A1C", "orders", &jid] {
            let reaction = answer(&mut ask(&jid, "orders"), wrong, later);
            assert_eq!(reaction, Reaction::None, "{wrong}");
        }
        let mut dialog = ask(&jid, "orders");
        assert_eq!(answer(&mut dialog, "3f9a1c", later), Reaction::ReadFacts);
        assert_eq!(dialog.apply(Ok(facts())).unwrap().action(), Action::Stop);

        let zeros = "0".repeat(32);
        for wrong in ["", "000000"] {
            let reaction = answer(&mut ask(&zeros, "orders"), wrong, later);
            assert_eq!(reaction, Reaction::None, "{wrong}");
        }
        let mut dialog = ask(&zeros, "orders");
        assert_eq!(answer(&mut dialog, "orders", later), Reaction::ReadFacts);
        for name in ["", " ", "orders ", "or\tders", "or\u{200b}ders"] {
            let mut unclear = ask(&zeros, name);
            assert_eq!(answer(&mut unclear, name, later), Reaction::None);
            assert_eq!(answer(&mut unclear, &zeros, later), Reaction::ReadFacts);
        }
    }

    #[test]
    fn only_the_same_action_can_be_sent_again() {
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), Some(Action::Savepoint));
        for key in [KeyCode::Up, KeyCode::Down] {
            dialog.handle_key(key.into(), Instant::now());
            assert_eq!(dialog.action(), Action::Savepoint);
        }
        assert_eq!(dialog.choices(), [Action::Savepoint]);
    }

    #[test]
    fn asks_again_when_savepoints_go_elsewhere_after_the_answer() {
        let now = Instant::now();
        let mut dialog = asking(now);
        answer(&mut dialog, "yes", now + DEAF_FOR);
        let moved = Facts {
            savepoint_dir: Ok(Some("s3://other".into())),
            ..facts()
        };
        assert!(dialog.apply(Ok(moved)).is_none());
        assert!(matches!(dialog.stage, Stage::Asking { .. }));
    }

    #[test]
    fn escape_leaves_every_stage() {
        let now = Instant::now();
        let mut dialog = asking(now);
        assert_eq!(dialog.handle_key(KeyCode::Esc.into(), now), Reaction::Close);
        answer(&mut dialog, "yes", now + DEAF_FOR);
        assert_eq!(dialog.handle_key(KeyCode::Esc.into(), now), Reaction::Close);
    }
}

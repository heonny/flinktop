//! The steps between choosing an action and sending it. Only this module can make a
//! `Confirmed`, without which nothing is sent, and only `Dialog` can move its own stage.

use std::fmt;
use std::time::{Duration, Instant};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use unicode_width::UnicodeWidthChar;

use super::{Action, Facts, Requirements, Target, Vertex, Wanted, requirements};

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
    wanted: Vec<Wanted>,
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

    pub fn wanted(&self) -> &[Wanted] {
        &self.wanted
    }

    /// Of all vertices, as Flink wants them.
    pub fn requirements(&self) -> Requirements {
        requirements(&self.facts, &self.wanted)
    }

    /// Whether every vertex runs with the parallelism asked for already.
    pub fn changes_nothing_now(&self) -> bool {
        let changes = changes(&self.facts, &self.wanted);
        changes.iter().all(|change| change.is_as_now())
    }

    /// Empty for all but a rescale.
    pub fn what_changes(&self) -> String {
        let changes = changes(&self.facts, &self.wanted);
        let changes: Vec<_> = changes.iter().map(Change::to_string).collect();
        changes.join("; ")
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
            wanted: Vec::new(),
        }
    }

    #[cfg(test)]
    pub fn rescale_for_test(facts: Facts, wanted: Vec<Wanted>) -> Self {
        Self {
            facts,
            wanted,
            ..Self::for_test(Action::Rescale, "", false)
        }
    }
}

/// Another parallelism for a vertex.
pub struct Change<'a> {
    /// As in the table of vertices. Names can differ in their last characters only.
    number: usize,
    vertex: &'a Vertex,
    to: i64,
}

impl Change<'_> {
    pub fn is_as_now(&self) -> bool {
        self.vertex.parallelism == self.to
    }
}

impl fmt::Display for Change<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self { number, vertex, to } = self;
        let Vertex {
            name, parallelism, ..
        } = vertex;
        write!(f, "#{number} {name}, now {parallelism}, new {to}")
    }
}

pub fn changes<'a>(facts: &'a Facts, wanted: &[Wanted]) -> Vec<Change<'a>> {
    let vertices = facts.vertices.iter().flatten().flatten().enumerate();
    vertices
        .filter_map(|(at, vertex)| {
            let wanted = wanted.iter().find(|w| w.id == vertex.id)?;
            Some(Change {
                number: at + 1,
                vertex,
                to: wanted.parallelism,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
pub enum Stage {
    Menu,
    Loading,
    /// Nothing was sent, and why.
    Refused(String),
    /// Taking the new parallelism of each vertex.
    Editing {
        facts: Facts,
        /// By vertex. Empty leaves it as it is.
        typed: Vec<String>,
        selected: usize,
        note: Option<String>,
    },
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
    /// What the menu offers.
    choices: Vec<Action>,
    resend: Option<Action>,
    /// Whether flinktop asked for a savepoint of this job that is not over.
    is_saving: bool,
    /// Whether a cancel of unknown outcome was sent before.
    was_cancel_sent: bool,
    /// Whether a rescale is not over, which may start the job again at any time.
    is_rescaling: bool,
    /// The question whether to lose a savepoint, after the one whether to cancel.
    is_second: bool,
    wanted: Vec<Wanted>,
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
    /// again, or the job canceled.
    pub fn new(target: Target, trigger_id: String, resend: Option<Action>) -> Self {
        let choices = match resend {
            Some(action) => vec![action, Action::Cancel],
            None => Action::ALL.to_vec(),
        };
        Self {
            action: choices[0],
            target,
            trigger_id,
            choices,
            resend,
            is_saving: false,
            was_cancel_sent: false,
            is_rescaling: false,
            is_second: false,
            wanted: Vec::new(),
            stage: Stage::Menu,
        }
    }

    /// While another action is not over.
    pub fn only_cancel(target: Target, trigger_id: String) -> Self {
        Self {
            action: Action::Cancel,
            choices: vec![Action::Cancel],
            ..Self::new(target, trigger_id, None)
        }
    }

    pub fn with_cancel_sent(self, was_cancel_sent: bool) -> Self {
        Self {
            was_cancel_sent,
            ..self
        }
    }

    pub fn with_rescale_open(self, is_rescaling: bool) -> Self {
        Self {
            is_rescaling,
            ..self
        }
    }

    pub fn is_rescaling(&self) -> bool {
        self.is_rescaling
    }

    pub fn with_savepoint_running(self, is_saving: bool) -> Self {
        Self { is_saving, ..self }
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

    /// Where Flink takes no id, it only tells the report from that of the action beside it.
    pub fn trigger_id(&self) -> String {
        if self.action.has_id() {
            self.trigger_id.clone()
        } else {
            format!("{}-{}", self.action.noun(), self.trigger_id)
        }
    }

    pub fn wanted(&self) -> &[Wanted] {
        &self.wanted
    }

    pub fn is_resend(&self) -> bool {
        self.is_sent_before(self.action)
    }

    pub fn is_sent_before(&self, action: Action) -> bool {
        self.resend == Some(action) || action == Action::Cancel && self.was_cancel_sent
    }

    pub fn is_second(&self) -> bool {
        self.is_second
    }

    #[cfg(test)]
    pub fn is_saving(&self) -> bool {
        self.is_saving
    }

    pub fn choices(&self) -> &[Action] {
        &self.choices
    }

    fn choose(&mut self, step: isize) {
        let choices = &self.choices;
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
        if self.is_second {
            return "lose it";
        }
        match self.action {
            Action::Checkpoint | Action::Savepoint => "yes",
            Action::Rescale | Action::Stop | Action::Cancel => match jid.get(..LENGTH) {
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
            Stage::Editing {
                facts,
                typed,
                selected,
                note,
            } => {
                match key.code {
                    KeyCode::Down | KeyCode::Char('j') => {
                        *selected = (*selected + 1).min(typed.len().saturating_sub(1));
                    }
                    KeyCode::Up | KeyCode::Char('k') => *selected = selected.saturating_sub(1),
                    KeyCode::Char(digit) if digit.is_ascii_digit() => {
                        typed[*selected].push(digit);
                    }
                    KeyCode::Backspace => {
                        typed[*selected].pop();
                    }
                    KeyCode::Enter => match wanted(facts, typed) {
                        Ok(wanted) => {
                            self.wanted = wanted;
                            self.stage = Stage::Asking {
                                facts: facts.clone(),
                                input: String::new(),
                                shown_at: None,
                                note: None,
                            };
                        }
                        Err(reason) => *note = Some(reason),
                    },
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

    /// Not knowing counts as yes.
    fn loses_savepoint(&self, facts: &Facts) -> bool {
        let is_taken = match &facts.snapshots {
            Ok(snapshots) => snapshots.running_savepoints > 0 || snapshots.has_unlisted,
            Err(_) => true,
        };
        self.action == Action::Cancel && (self.is_saving || is_taken)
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
            Stage::Checking(shown) if facts.is_as_shown(shown, self.action) => {
                if self.is_second || !self.loses_savepoint(&facts) {
                    return Some(Confirmed {
                        action: self.action,
                        facts,
                        trigger_id: self.trigger_id(),
                        is_resend: self.is_resend(),
                        wanted: self.wanted.clone(),
                    });
                }
                self.is_second = true;
                None
            }
            Stage::Checking(_) => {
                self.is_second = false;
                Some("The job changed. Nothing was sent. Please read again.")
            }
            Stage::Loading => None,
            _ => return None,
        };
        self.stage = if self.action == Action::Rescale {
            let vertices = facts.vertices.iter().flatten().flatten().count();
            Stage::Editing {
                facts,
                typed: vec![String::new(); vertices],
                selected: 0,
                note: note.map(Into::into),
            }
        } else {
            Stage::Asking {
                facts,
                input: String::new(),
                shown_at: None,
                note,
            }
        };
        None
    }
}

fn wanted(facts: &Facts, typed: &[String]) -> Result<Vec<Wanted>, String> {
    let mut wanted = Vec::new();
    let vertices = facts.vertices.iter().flatten().flatten();
    for (at, (vertex, typed)) in vertices.zip(typed).enumerate() {
        if typed.is_empty() {
            continue;
        }
        let most = vertex.max_parallelism;
        let parallelism = typed.parse().ok().filter(|n| (1..=most).contains(n));
        let Some(parallelism) = parallelism else {
            return Err(format!("#{} takes 1 to {most}, not {typed}.", at + 1));
        };
        if parallelism != vertex.bounds.upper_bound {
            wanted.push(Wanted {
                id: vertex.id.clone(),
                parallelism,
            });
        }
    }
    if wanted.is_empty() {
        return Err("No vertex gets another parallelism.".into());
    }
    Ok(wanted)
}

fn can_be_typed_as_shown(name: &str) -> bool {
    let is_visible = |ch: char| ch.width().is_some_and(|width| width > 0);
    !name.is_empty() && name == name.trim() && name.chars().all(is_visible)
}

#[cfg(test)]
mod tests {
    use super::super::Snapshots;
    use super::super::tests::{TRIGGER, facts, rescalable};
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
        for action in [
            Action::Savepoint,
            Action::Rescale,
            Action::Stop,
            Action::Cancel,
            Action::Cancel,
        ] {
            dialog.handle_key(KeyCode::Char('j').into(), now);
            assert_eq!(dialog.action(), action);
        }
        for _ in 0..3 {
            dialog.handle_key(KeyCode::Char('k').into(), now);
        }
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
            for key in [KeyCode::Down, KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
                dialog.handle_key(key.into(), now);
            }
            assert_eq!(dialog.action(), Action::Stop);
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

    fn canceling(now: Instant, facts: Facts) -> Dialog {
        let mut dialog = Dialog::only_cancel(facts.target.clone(), TRIGGER.into());
        dialog.handle_key(KeyCode::Enter.into(), now);
        assert!(dialog.apply(Ok(facts)).is_none());
        dialog.drawn(true, now);
        dialog
    }

    #[test]
    fn a_cancel_takes_the_start_of_the_job_id_and_nothing_else() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        for wrong in ["", "yes", "lose it", "3f9a1"] {
            let mut dialog = canceling(now, facts());
            assert_eq!(answer(&mut dialog, wrong, later), Reaction::None, "{wrong}");
        }
        let mut dialog = canceling(now, facts());
        assert_eq!(answer(&mut dialog, "3f9a1c", later), Reaction::ReadFacts);
        // Checkpoints go on and a failing job changes its state while the user types.
        let mut later_facts = facts();
        later_facts.state = "RESTARTING".into();
        let confirmed = dialog.apply(Ok(later_facts)).unwrap();
        assert_eq!(confirmed.action(), Action::Cancel);
    }

    fn rescaling(typed: &[&str]) -> Dialog {
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), None);
        let now = Instant::now();
        for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
            dialog.handle_key(key.into(), now);
        }
        assert_eq!(dialog.action(), Action::Rescale);
        assert!(dialog.apply(Ok(rescalable())).is_none());
        for typed in typed {
            for ch in typed.chars() {
                dialog.handle_key(KeyCode::Char(ch).into(), now);
            }
            dialog.handle_key(KeyCode::Down.into(), now);
        }
        dialog.handle_key(KeyCode::Enter.into(), now);
        dialog
    }

    #[test]
    fn a_rescale_takes_only_a_parallelism_that_can_be_and_differs() {
        for (typed, why) in [
            (&["", ""][..], "No vertex"),
            (&["2", "1"], "No vertex"),
            (&["0"], "#1 takes 1 to 128"),
            (&["129"], "#1 takes 1 to 128"),
            (&["99999999999999999999"], "#1 takes 1 to 128"),
            (&["3", "2"], "#2 takes 1 to 1"),
        ] {
            let dialog = rescaling(typed);
            let Stage::Editing { note, .. } = dialog.stage() else {
                panic!("{typed:?} is asked about");
            };
            assert!(note.as_ref().unwrap().starts_with(why), "{note:?}");
        }
        let mut dialog = rescaling(&["129"]);
        dialog.handle_key(KeyCode::Up.into(), Instant::now());
        dialog.handle_key(KeyCode::Backspace.into(), Instant::now());
        dialog.handle_key(KeyCode::Enter.into(), Instant::now());
        assert_eq!(dialog.wanted()[0].parallelism, 12);
    }

    #[test]
    fn a_rescale_is_sent_as_typed_after_the_job_id_and_a_second_look() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let ask = || {
            let mut dialog = rescaling(&["3"]);
            assert_eq!(
                answer(&mut dialog, "3f9a1c", now),
                Reaction::None,
                "too early"
            );
            dialog.drawn(true, now);
            assert_eq!(answer(&mut dialog, "yes", later), Reaction::None);
            assert_eq!(answer(&mut dialog, "3f9a1c", later), Reaction::ReadFacts);
            dialog
        };
        let confirmed = ask().apply(Ok(rescalable())).unwrap();
        let wanted = Wanted {
            id: "a1".into(),
            parallelism: 3,
        };
        assert_eq!(confirmed.wanted(), [wanted]);

        let mut changed = rescalable();
        changed.vertices.as_mut().unwrap().as_mut().unwrap()[0]
            .bounds
            .upper_bound = 5;
        let mut dialog = ask();
        assert!(dialog.apply(Ok(changed)).is_none());
        let Stage::Editing { typed, note, .. } = dialog.stage() else {
            panic!("it goes on with what was typed for another state");
        };
        assert!(typed.iter().all(String::is_empty) && note.is_some());
    }

    #[test]
    fn losing_a_savepoint_takes_a_second_answer() {
        let now = Instant::now();
        let later = now + DEAF_FOR;
        let with = |snapshots| Facts {
            snapshots,
            ..facts()
        };
        let quiet = facts().snapshots.unwrap();
        let running = with(Ok(Snapshots {
            running_savepoints: 1,
            ..quiet.clone()
        }));
        let unread = with(Err("503".into()));
        let unlisted = with(Ok(Snapshots {
            has_unlisted: true,
            ..quiet.clone()
        }));
        for (facts, is_saving) in [
            (running.clone(), false),
            (unread, false),
            (unlisted, false),
            (facts(), true),
        ] {
            let mut dialog = canceling(now, facts.clone()).with_savepoint_running(is_saving);
            answer(&mut dialog, "3f9a1c", later);
            assert!(dialog.apply(Ok(facts.clone())).is_none());
            assert!(dialog.is_second() && matches!(dialog.stage, Stage::Asking { .. }));
            // It has not been on the screen yet.
            assert_eq!(answer(&mut dialog, "lose it", later), Reaction::None);
            dialog.drawn(true, later);
            let last = later + DEAF_FOR;
            for wrong in ["", "yes", "3f9a1c"] {
                assert_eq!(answer(&mut dialog, wrong, last), Reaction::None);
            }
            assert_eq!(answer(&mut dialog, "lose it", last), Reaction::ReadFacts);
            assert!(dialog.apply(Ok(facts)).is_some());
        }

        // The savepoint got ready before the second answer, so there is a new choice to make.
        let mut dialog = canceling(now, running.clone());
        answer(&mut dialog, "3f9a1c", later);
        dialog.apply(Ok(running));
        dialog.drawn(true, later);
        answer(&mut dialog, "lose it", later + DEAF_FOR);
        assert!(dialog.apply(Ok(facts())).is_none());
        assert!(!dialog.is_second());
    }

    #[test]
    fn only_the_same_action_can_be_sent_again() {
        let mut dialog = Dialog::new(facts().target, TRIGGER.into(), Some(Action::Savepoint));
        assert_eq!(dialog.choices(), [Action::Savepoint, Action::Cancel]);
        dialog.handle_key(KeyCode::Up.into(), Instant::now());
        assert!(dialog.is_resend() && dialog.trigger_id() == TRIGGER);
        dialog.handle_key(KeyCode::Down.into(), Instant::now());
        // A cancel is no resend, and leaves the report of the first request alone.
        assert_eq!(dialog.action(), Action::Cancel);
        assert!(!dialog.is_resend() && dialog.trigger_id() != TRIGGER);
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

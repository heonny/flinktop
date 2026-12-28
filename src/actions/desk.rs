//! Runs the dialog and keeps what was sent, for the screen and for the summary at the end.

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Instant;

use ratatui::crossterm::event::KeyEvent;

use super::confirm::{Dialog, Reaction};
use super::{Action, Actions, Facts, Progress, Target, new_trigger_id};

pub struct Report {
    pub action: Action,
    pub target: Target,
    pub trigger_id: String,
    pub progress: Progress,
    /// Which sending `progress` belongs to; the same request can be sent again.
    sending: u64,
}

impl Report {
    #[cfg(test)]
    pub fn for_test(progress: Progress) -> Self {
        Self {
            action: Action::Checkpoint,
            target: super::tests::facts().target,
            trigger_id: String::new(),
            progress,
            sending: 0,
        }
    }

    pub fn summary(&self) -> String {
        let what = self.action.noun();
        let state = match &self.progress {
            Progress::Sending => "sending".into(),
            Progress::Running => "running".into(),
            Progress::Unknown(why) => format!("unknown whether it ran: {why}"),
            Progress::Saved {
                location,
                job_state,
            } => format!("saved, job is {job_state}, not seen to finish yet: {location}"),
            Progress::Succeeded(result) => format!("succeeded: {result}"),
            Progress::Failed { cause, job_state } => {
                format!("failed, job is {job_state}: {}", root_cause(cause))
            }
            Progress::Rejected { why, job_state } => {
                format!("refused, job is {job_state}: {why}")
            }
        };
        format!("{what} {state}")
    }
}

/// So that a line break in a job name cannot pass for a report of its own.
fn one_line(text: &str) -> String {
    text.replace(['\n', '\r'], " ")
}

/// The last `Caused by` of a stack trace, which names the reason.
fn root_cause(trace: &str) -> &str {
    let mut lines = trace.lines();
    let first = lines.next().unwrap_or_default();
    lines
        .filter_map(|line| line.trim().strip_prefix("Caused by: "))
        .next_back()
        .unwrap_or(first)
}

enum DeskEvent {
    Facts(u64, Result<Facts, String>),
    Progress(u64, String, Progress),
}

enum Lock {
    Free,
    Busy,
    Resend(String, Action),
}

pub struct Desk {
    actions: Actions,
    pub dialog: Option<Dialog>,
    /// Whether the last draw had room for all of the dialog.
    pub is_dialog_complete: bool,
    /// Counts the dialogs, so that an answer for a closed one is not taken for the next.
    dialog_number: u64,
    sendings: u64,
    pub reports: Vec<Report>,
    /// The user asked to quit while an action was not over.
    pub is_quitting: bool,
    events: (Sender<DeskEvent>, Receiver<DeskEvent>),
}

impl Desk {
    pub fn new(actions: Actions) -> Self {
        Self {
            actions,
            dialog: None,
            is_dialog_complete: false,
            dialog_number: 0,
            sendings: 0,
            reports: Vec::new(),
            is_quitting: false,
            events: mpsc::channel(),
        }
    }

    pub fn latest_for(&self, target: &Target) -> Option<&Report> {
        self.reports.iter().rev().find(|r| r.target == *target)
    }

    /// While an action on the job is not over, no other can start. One of unknown outcome
    /// can only be sent again, under its own id.
    fn lock(&self, target: &Target) -> Lock {
        let mut of_job = self.reports.iter().filter(|r| r.target == *target);
        match of_job.find(|r| !r.progress.is_final()) {
            None => Lock::Free,
            Some(report) if matches!(report.progress, Progress::Unknown(_)) => {
                Lock::Resend(report.trigger_id.clone(), report.action)
            }
            Some(_) => Lock::Busy,
        }
    }

    pub fn open(&mut self, target: Target) {
        let request = match self.lock(&target) {
            Lock::Free => new_trigger_id().map(|id| (id, None)),
            Lock::Resend(id, action) => Ok((id, Some(action))),
            Lock::Busy => Err("An action on this job is still running.".into()),
        };
        self.dialog_number += 1;
        self.dialog = Some(match request {
            Ok((trigger_id, resend)) => Dialog::new(target, trigger_id, resend),
            Err(reason) => Dialog::refused(target, reason),
        });
    }

    pub fn handle_key(&mut self, key: KeyEvent, now: Instant) {
        let Some(dialog) = &mut self.dialog else {
            return;
        };
        match dialog.handle_key(key, now) {
            Reaction::None => {}
            Reaction::Close => self.dialog = None,
            Reaction::ReadFacts => {
                let (actions, events) = (self.actions.clone(), self.events.0.clone());
                let (number, jid) = (self.dialog_number, dialog.target().jid.clone());
                thread::spawn(move || {
                    let _ = events.send(DeskEvent::Facts(number, actions.facts(&jid)));
                });
            }
        }
    }

    pub fn poll(&mut self) {
        while let Ok(event) = self.events.1.try_recv() {
            match event {
                DeskEvent::Facts(number, facts) if number == self.dialog_number => {
                    self.apply_facts(facts);
                }
                DeskEvent::Facts(..) => {}
                DeskEvent::Progress(sending, trigger_id, progress) => {
                    self.apply_progress(sending, &trigger_id, progress);
                }
            }
        }
    }

    /// After sending again, two threads ask about the same request. What the older one
    /// finds out in the end holds for both, its doubts do not. Nor may a doubt hide where a
    /// savepoint is.
    fn apply_progress(&mut self, sending: u64, trigger_id: &str, progress: Progress) {
        let mut reports = self.reports.iter_mut();
        let report = reports.find(|r| r.trigger_id == trigger_id);
        let is_saved = |p: &Progress| matches!(p, Progress::Saved { .. });
        let is_certain = progress.is_final() || is_saved(&progress);
        if let Some(report) = report
            && !report.progress.is_final()
            && (is_certain || report.sending == sending && !is_saved(&report.progress))
        {
            report.progress = progress;
        }
    }

    fn apply_facts(&mut self, facts: Result<Facts, String>) {
        let Some(confirmed) = self.dialog.as_mut().and_then(|d| d.apply(facts)) else {
            return;
        };
        let trigger_id = confirmed.trigger_id().to_owned();
        // The first request may have been answered while the dialog was open.
        let is_still_right = match self.lock(confirmed.target()) {
            Lock::Free => !confirmed.is_resend(),
            Lock::Resend(id, _) => confirmed.is_resend() && id == trigger_id,
            Lock::Busy => false,
        };
        if !is_still_right {
            let reason = "What was sent before has changed its state meanwhile. See the line \
                          under the job.";
            let target = confirmed.target().clone();
            self.dialog = Some(Dialog::refused(target, reason.into()));
            return;
        }
        self.dialog = None;
        self.sendings += 1;
        let sending = self.sendings;
        self.reports.retain(|r| r.trigger_id != trigger_id);
        self.reports.push(Report {
            action: confirmed.action(),
            target: confirmed.target().clone(),
            trigger_id: trigger_id.clone(),
            progress: Progress::Sending,
            sending,
        });
        let (actions, events) = (self.actions.clone(), self.events.0.clone());
        thread::spawn(move || {
            actions.run(&confirmed, |progress| {
                let event = DeskEvent::Progress(sending, trigger_id.clone(), progress);
                events.send(event).is_ok()
            });
        });
    }

    /// To be called once a draw has reached the terminal.
    pub fn drawn(&mut self, now: Instant) {
        if let Some(dialog) = &mut self.dialog {
            dialog.drawn(self.is_dialog_complete, now);
        }
    }

    /// Whether to stay for now. The second request to quit goes through.
    pub fn holds_quit(&mut self) -> bool {
        let is_pending = self.reports.iter().any(|r| !r.progress.is_final());
        let holds = is_pending && !self.is_quitting;
        self.is_quitting = true;
        holds
    }

    /// What was sent, for the terminal after flinktop has ended. Failures come with the
    /// whole cause, since a path in it may be all that is left of a savepoint.
    pub fn farewell(&self) -> String {
        let mut text = String::new();
        for report in &self.reports {
            text += &format!(
                "{} ({}), trigger id {}: {}\n",
                one_line(&report.target.name),
                report.target.jid,
                report.trigger_id,
                one_line(&report.summary())
            );
            match &report.progress {
                Progress::Failed { cause, .. } => text += &format!("{}\n", cause.trim_end()),
                progress if !progress.is_final() => {
                    text += "It may still run: quitting flinktop does not stop it.\n";
                }
                _ => {}
            }
        }
        crate::api::printable(&text)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ratatui::crossterm::event::KeyCode;

    use super::super::confirm::Stage;
    use super::super::tests::{Requests, facts, posts, serve};
    use super::*;

    const JOB: &str =
        r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING"}"#;

    fn desk(post: impl Fn() -> Option<(u16, String)> + Send + 'static) -> (Desk, Requests) {
        let (actions, requests) = serve(move |request| {
            if request.starts_with("POST") {
                return post();
            }
            let body = match request.rsplit('/').next().unwrap() {
                "config" if request.contains("checkpoints") => {
                    r#"{"interval":2000,"tolerable_failed_checkpoints":0}"#
                }
                "config" => r#"[{"key":"state.savepoints.dir","value":"s3://sp"}]"#,
                last if last.starts_with("3f9a1c") => JOB,
                _ => return Some((404, "{}".into())),
            };
            Some((200, body.into()))
        });
        (Desk::new(actions), requests)
    }

    fn wait(desk: &mut Desk, until: impl Fn(&Desk) -> bool) {
        for _ in 0..2_000 {
            desk.poll();
            if until(desk) {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
        panic!("it did not happen");
    }

    fn confirm(desk: &mut Desk) {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        desk.handle_key(KeyCode::Enter.into(), now);
        wait(desk, |d| matches!(stage(d), Stage::Asking { .. }));
        desk.dialog.as_mut().unwrap().drawn(true, now);
        for ch in "yes".chars() {
            desk.handle_key(KeyCode::Char(ch).into(), later);
        }
        desk.handle_key(KeyCode::Enter.into(), later);
        wait(desk, |d| !matches!(stage_of(d), Some(Stage::Checking(_))));
    }

    fn stage_of(desk: &Desk) -> Option<&Stage> {
        desk.dialog.as_ref().map(Dialog::stage)
    }

    fn stage(desk: &Desk) -> &Stage {
        stage_of(desk).unwrap()
    }

    fn report(trigger_id: &str, progress: Progress) -> Report {
        Report {
            trigger_id: trigger_id.into(),
            ..Report::for_test(progress)
        }
    }

    fn is_unknown(desk: &Desk) -> bool {
        matches!(desk.reports[0].progress, Progress::Unknown(_))
    }

    #[test]
    fn an_unanswered_request_is_only_repeated_under_its_own_id() {
        let (mut desk, requests) = desk(|| None);
        desk.open(facts().target);
        confirm(&mut desk);
        wait(&mut desk, is_unknown);
        assert_eq!(posts(&requests), 1);
        let first = desk.reports[0].trigger_id.clone();

        desk.open(facts().target);
        assert!(desk.dialog.as_ref().unwrap().is_resend());
        confirm(&mut desk);
        wait(&mut desk, is_unknown);

        assert_eq!(desk.reports.len(), 1);
        assert_eq!(desk.reports[0].trigger_id, first);
        let requests = requests.lock().unwrap();
        let sent: Vec<_> = requests.iter().filter(|r| r.starts_with("POST")).collect();
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|request| request.contains(&first)));
    }

    #[test]
    fn a_lost_savepoint_is_not_sent_again_as_a_checkpoint() {
        let (mut desk, requests) = desk(|| None);
        desk.open(facts().target);
        desk.handle_key(KeyCode::Down.into(), Instant::now());
        confirm(&mut desk);
        wait(&mut desk, is_unknown);
        assert_eq!(desk.reports[0].action, Action::Savepoint);

        desk.open(facts().target);
        desk.handle_key(KeyCode::Up.into(), Instant::now());
        confirm(&mut desk);
        wait(&mut desk, is_unknown);
        assert_eq!(posts(&requests), 2);
        let requests = requests.lock().unwrap();
        let mut sent = requests.iter().filter(|r| r.starts_with("POST"));
        assert!(sent.all(|r| r.contains("/savepoints ")));
    }

    #[test]
    fn a_running_action_locks_its_job() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(report("1", Progress::Running));

        desk.open(facts().target);
        let refused = |desk: &Desk| matches!(stage(desk), Stage::Refused(_));
        assert!(refused(&desk));

        desk.reports[0].progress = Progress::Succeeded(String::new());
        desk.open(facts().target);
        assert!(!refused(&desk));
    }

    #[test]
    fn closing_before_the_second_look_sends_nothing() {
        let (mut desk, requests) = desk(|| None);
        desk.open(facts().target);
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        desk.handle_key(KeyCode::Enter.into(), now);
        wait(&mut desk, |d| matches!(stage(d), Stage::Asking { .. }));
        desk.dialog.as_mut().unwrap().drawn(true, now);
        for key in [
            KeyCode::Char('y'),
            KeyCode::Char('e'),
            KeyCode::Char('s'),
            KeyCode::Enter,
            KeyCode::Esc,
        ] {
            desk.handle_key(key.into(), later);
        }
        // The next dialog has asked its own question by the time this answer is read.
        desk.open(facts().target);
        desk.handle_key(KeyCode::Enter.into(), later);
        let closed = desk.dialog_number - 1;
        let late = DeskEvent::Facts(closed, Err("for the closed dialog".into()));
        desk.events.0.send(late).unwrap();
        wait(&mut desk, |d| !matches!(stage(d), Stage::Loading));

        assert!(matches!(stage(&desk), Stage::Asking { .. }));
        assert_eq!(posts(&requests), 0);
    }

    #[test]
    fn does_not_send_again_what_was_answered_while_the_dialog_was_open() {
        let (mut desk, requests) = desk(|| None);
        desk.reports
            .push(report("1", Progress::Unknown(String::new())));
        desk.open(facts().target);
        desk.apply_progress(0, "1", Progress::Succeeded("checkpoint 4".into()));
        confirm(&mut desk);

        assert!(matches!(stage(&desk), Stage::Refused(_)));
        assert_eq!(posts(&requests), 0);
        assert!(matches!(desk.reports[0].progress, Progress::Succeeded(_)));
    }

    #[test]
    fn an_older_sending_reports_only_the_end() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(report("1", Progress::Sending));
        desk.reports[0].sending = 2;

        desk.apply_progress(1, "1", Progress::Unknown(String::new()));
        assert_eq!(desk.reports[0].progress, Progress::Sending);
        let end = Progress::Succeeded("checkpoint 4".into());
        desk.apply_progress(1, "1", end.clone());
        desk.apply_progress(2, "1", Progress::Unknown(String::new()));
        assert_eq!(desk.reports[0].progress, end);
    }

    #[test]
    fn a_doubt_does_not_hide_where_a_savepoint_is() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(report("1", Progress::Running));
        desk.reports[0].sending = 2;
        let saved = Progress::Saved {
            location: "s3://sp/1".into(),
            job_state: "unknown".into(),
        };
        desk.apply_progress(1, "1", saved.clone());
        desk.apply_progress(2, "1", Progress::Unknown("gone".into()));
        assert_eq!(desk.reports[0].progress, saved);
        assert!(desk.farewell().contains("s3://sp/1"));
        assert!(desk.holds_quit());

        desk.open(facts().target);
        assert!(matches!(stage(&desk), Stage::Refused(_)));
        desk.apply_progress(1, "1", Progress::Succeeded("s3://sp/1".into()));
        assert!(matches!(desk.reports[0].progress, Progress::Succeeded(_)));
    }

    #[test]
    fn does_not_send_while_another_action_started_meanwhile() {
        let (mut desk, requests) = desk(|| None);
        desk.open(facts().target);
        desk.reports.push(report("1", Progress::Running));
        confirm(&mut desk);

        assert!(matches!(stage(&desk), Stage::Refused(_)));
        assert_eq!(posts(&requests), 0);
    }

    #[test]
    fn says_what_became_of_each_action() {
        let failed = Progress::Failed {
            cause: "a.B: top\n\tat x\nCaused by: c.D: disk full".into(),
            job_state: "RESTARTING".into(),
        };
        let rejected = Progress::Rejected {
            why: "400 no".into(),
            job_state: "RUNNING".into(),
        };
        let (mut desk, _) = desk(|| None);
        for (id, progress, summary) in [
            (
                "1",
                failed,
                "checkpoint failed, job is RESTARTING: c.D: disk full",
            ),
            ("2", rejected, "checkpoint refused, job is RUNNING: 400 no"),
            (
                "3",
                Progress::Succeeded("checkpoint 4".into()),
                "checkpoint succeeded: checkpoint 4",
            ),
            (
                "4",
                Progress::Unknown("timeout".into()),
                "checkpoint unknown whether it ran: timeout",
            ),
        ] {
            desk.reports.push(report(id, progress));
            assert_eq!(desk.reports.last().unwrap().summary(), summary);
            let line = format!(
                "orders ({}), trigger id {id}: {summary}\n",
                facts().target.jid
            );
            assert!(desk.farewell().contains(&line), "{}", desk.farewell());
        }
        assert_eq!(desk.farewell().matches("It may still run").count(), 1);
    }

    #[test]
    fn the_place_of_a_savepoint_is_left_on_the_terminal() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(Report {
            action: Action::Savepoint,
            ..report("1", Progress::Succeeded("s3://sp/savepoint-1".into()))
        });
        let text = desk.farewell();
        assert!(
            text.contains("savepoint succeeded: s3://sp/savepoint-1\n"),
            "{text}"
        );
    }

    #[test]
    fn another_job_of_the_same_id_is_not_the_one_asked_about_before() {
        let (mut desk, _) = desk(|| None);
        desk.reports
            .push(report("1", Progress::Unknown(String::new())));
        let mut restarted = facts().target;
        restarted.start_time += 1;

        assert!(desk.latest_for(&restarted).is_none());
        let mut renamed = facts().target;
        renamed.name = "payments".into();
        assert!(desk.latest_for(&renamed).is_none());
        desk.open(renamed);
        assert!(!desk.dialog.as_ref().unwrap().is_resend());
        desk.open(restarted);
        let dialog = desk.dialog.as_ref().unwrap();
        assert!(!dialog.is_resend() && dialog.trigger_id() != "1");
    }

    #[test]
    fn quitting_with_an_open_action_takes_two_requests_and_leaves_a_trace() {
        let (mut desk, _) = desk(|| None);
        assert!(!desk.holds_quit());
        desk.is_quitting = false;
        desk.reports.push(report("abc", Progress::Running));

        assert!(desk.holds_quit());
        assert!(!desk.holds_quit());
        for progress in [Progress::Sending, Progress::Unknown(String::new())] {
            desk.is_quitting = false;
            desk.reports[0].progress = progress;
            assert!(desk.holds_quit());
        }
        assert!(desk.farewell().contains("abc"));

        desk.reports[0].progress = Progress::Failed {
            cause: "top\n\tat x\nCaused by: \u{1b}[2Jfile:/sp/1\n".into(),
            job_state: "FAILED".into(),
        };
        desk.reports[0].target.name = "orders\nfake report".into();
        let text = desk.farewell();
        assert!(text.contains("at x") && !text.contains('\u{1b}'));
        assert!(text.starts_with("orders fake report ("));

        desk.is_quitting = false;
        assert!(!desk.holds_quit());
    }
}

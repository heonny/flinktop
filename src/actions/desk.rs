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
    /// What a rescale asked for, or empty.
    asked: String,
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
            asked: String::new(),
            sending: 0,
        }
    }

    pub fn summary(&self) -> String {
        let what = match self.asked.as_str() {
            "" => self.action.noun().to_owned(),
            asked => format!("{} ({asked})", self.action.noun()),
        };
        let state = match &self.progress {
            Progress::Sending => "sending".into(),
            Progress::Running => "running".into(),
            Progress::Unknown(why) => format!("unknown whether it ran: {why}"),
            Progress::Saved {
                location,
                job_state,
            } if job_state == "unknown" => format!(
                "saved, not seen to finish: the job, as it was, is no longer seen. A cluster in \
                 application mode shuts down with it, but it may also have started again: \
                 {location}"
            ),
            Progress::Saved {
                location,
                job_state,
            } => format!("saved, job is {job_state}, not seen to finish yet: {location}"),
            Progress::Waiting(why) => format!("not done yet: {why}"),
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
pub fn one_line(text: &str) -> String {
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
    Facts(u64, Box<Result<Facts, String>>),
    Progress(u64, String, Progress),
}

enum Lock {
    Free,
    Busy,
    Resend(String, Action),
    /// An action is still running, which a job must not have to wait for.
    OnlyCancel,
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

    /// The latest report, and before a cancel also that of the action beside it: it may
    /// name the only savepoint there is. By the id alone: when the JobManager goes down, the
    /// job is gone or comes back with another start time, and that is when they matter most.
    pub fn shown_for(&self, jid: &str) -> [Option<&Report>; 2] {
        let mut of_job = self.reports.iter().rev().filter(|r| r.target.jid == jid);
        let latest = of_job.next();
        let beside = latest
            .filter(|latest| latest.action == Action::Cancel)
            .and_then(|_| of_job.find(|r| r.action != Action::Cancel));
        [latest, beside]
    }

    fn has_open(&self, target: &Target, action: Action) -> bool {
        self.open_reports(target).any(|r| r.action == action)
    }

    fn open_reports(&self, target: &Target) -> impl Iterator<Item = &Report> {
        let is_open = move |r: &&Report| r.target == *target && !r.progress.is_final();
        self.reports.iter().filter(is_open)
    }

    /// While an action on the job is not over, no other can start but a cancel. One of
    /// unknown outcome can only be sent again, under its own id. A cancel of unknown outcome
    /// locks nothing, or canceling again would be all that is left for a job that runs on.
    /// Nor does a rescale that is unknown or waits, as only another one can take it back. A
    /// stop that waits locks all but a cancel.
    fn lock(&self, target: &Target) -> Lock {
        let is_unknown = |r: &Report| matches!(r.progress, Progress::Unknown(_));
        let locks = |r: &&Report| match r.progress {
            Progress::Unknown(_) | Progress::Waiting(_) => r.action.has_id(),
            _ => true,
        };
        if self
            .open_reports(target)
            .filter(locks)
            .any(|r| r.action == Action::Cancel)
        {
            return Lock::Busy;
        }
        match self.open_reports(target).find(locks) {
            None => Lock::Free,
            Some(report) if is_unknown(report) => {
                Lock::Resend(report.trigger_id.clone(), report.action)
            }
            Some(_) => Lock::OnlyCancel,
        }
    }

    pub fn open(&mut self, target: Target) {
        let is_saving = self.open_reports(&target).any(|r| {
            matches!(r.action, Action::Savepoint | Action::Stop)
                && !matches!(r.progress, Progress::Saved { .. })
        });
        let refused = |reason| Dialog::refused(target.clone(), reason);
        let dialog =
            match self.lock(&target) {
                Lock::Free => new_trigger_id()
                    .map_or_else(refused, |id| Dialog::new(target.clone(), id, None)),
                Lock::Resend(id, action) => Dialog::new(target.clone(), id, Some(action)),
                Lock::OnlyCancel => new_trigger_id()
                    .map_or_else(refused, |id| Dialog::only_cancel(target.clone(), id)),
                Lock::Busy => refused("The job is already being canceled.".into()),
            };
        self.dialog_number += 1;
        // An open cancel is of unknown outcome here, or `lock` would have been `Busy`.
        let was_canceled = self.has_open(dialog.target(), Action::Cancel);
        let is_rescaling = self.has_open(dialog.target(), Action::Rescale);
        self.dialog = Some(
            dialog
                .with_savepoint_running(is_saving)
                .with_cancel_sent(was_canceled)
                .with_rescale_open(is_rescaling),
        );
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
                let (number, action) = (self.dialog_number, dialog.action());
                let jid = dialog.target().jid.clone();
                thread::spawn(move || {
                    let facts = Box::new(actions.facts(&jid, action));
                    let _ = events.send(DeskEvent::Facts(number, facts));
                });
            }
        }
    }

    pub fn poll(&mut self) {
        while let Ok(event) = self.events.1.try_recv() {
            match event {
                DeskEvent::Facts(number, facts) if number == self.dialog_number => {
                    self.apply_facts(*facts);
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
            Lock::Busy => false,
            _ if confirmed.action() == Action::Cancel => true,
            Lock::Free => !confirmed.is_resend(),
            Lock::Resend(id, _) => confirmed.is_resend() && id == trigger_id,
            Lock::OnlyCancel => false,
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
        // Sent again, the new request answers for the first one too.
        let is_replaced = |r: &Report| {
            let is_open_cancel = r.action == Action::Cancel && !r.progress.is_final();
            r.trigger_id == trigger_id
                || confirmed.action() == Action::Cancel
                    && is_open_cancel
                    && r.target == *confirmed.target()
        };
        self.reports.retain(|r| !is_replaced(r));
        self.reports.push(Report {
            action: confirmed.action(),
            target: confirmed.target().clone(),
            trigger_id: trigger_id.clone(),
            progress: Progress::Sending,
            asked: confirmed.what_changes(),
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
            let id = match report.action.has_id() {
                true => format!(", trigger id {}", report.trigger_id),
                false => String::new(),
            };
            text += &format!(
                "{} ({}){id}: {}\n",
                one_line(&report.target.name),
                report.target.jid,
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
            if !request.starts_with("GET") {
                return post();
            }
            let body = match request.rsplit('/').next().unwrap() {
                "config" if request.contains("checkpoints") => {
                    r#"{"interval":2000,"tolerable_failed_checkpoints":0}"#
                }
                "config" if !request.contains("jobmanager") => {
                    r#"{"features":{"web-cancel":true,"web-rescale":false}}"#
                }
                "checkpoints" => r#"{"history":[],"counts":{"in_progress":0}}"#,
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

        let offers = |desk: &mut Desk| {
            desk.open(facts().target);
            desk.dialog.as_ref().unwrap().choices().to_vec()
        };
        assert_eq!(offers(&mut desk), [Action::Cancel]);

        desk.reports[0].progress = Progress::Succeeded(String::new());
        assert_eq!(offers(&mut desk), Action::ALL);

        desk.reports[0].action = Action::Cancel;
        desk.reports[0].progress = Progress::Running;
        desk.open(facts().target);
        assert!(matches!(stage(&desk), Stage::Refused(_)));
        desk.reports[0].progress = Progress::Unknown(String::new());
        assert_eq!(offers(&mut desk), Action::ALL);
        let dialog = desk.dialog.as_ref().unwrap();
        assert!(dialog.is_sent_before(Action::Cancel));
        assert!(!dialog.is_resend(), "a checkpoint is no resend of it");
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
        let late = DeskEvent::Facts(closed, Box::new(Err("for the closed dialog".into())));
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
    fn a_rescale_leaves_a_trace_of_what_it_asked_for() {
        let (actions, requests) = serve(|request| {
            let body = match request {
                r if !r.starts_with("GET") => return None,
                r if r.ends_with("/resource-requirements") => {
                    r#"{"a1":{"parallelism":{"lowerBound":1,"upperBound":2}}}"#
                }
                r if r.ends_with("/checkpoints/config") => {
                    r#"{"interval":2000,"tolerable_failed_checkpoints":0}"#
                }
                r if r.ends_with("/checkpoints") => r#"{"history":[],"counts":{"in_progress":0}}"#,
                r if r.ends_with("/jobmanager/config") => "[]",
                "GET /config" => r#"{"features":{"web-cancel":true,"web-rescale":true}}"#,
                _ => {
                    r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING",
                        "vertices":[{"id":"a1","name":"Source","parallelism":2,
                        "maxParallelism":128,"status":"RUNNING"}]}"#
                }
            };
            Some((200, body.into()))
        });
        let mut desk = Desk::new(actions);
        desk.open(facts().target);
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
            desk.handle_key(key.into(), now);
        }
        wait(&mut desk, |d| matches!(stage(d), Stage::Editing { .. }));
        for key in [KeyCode::Char('3'), KeyCode::Enter] {
            desk.handle_key(key.into(), now);
        }
        desk.dialog.as_mut().unwrap().drawn(true, now);
        for ch in "3f9a1c".chars() {
            desk.handle_key(KeyCode::Char(ch).into(), later);
        }
        desk.handle_key(KeyCode::Enter.into(), later);
        wait(&mut desk, |d| {
            d.reports.first().is_some_and(|_| is_unknown(d))
        });

        let text = desk.farewell();
        assert!(text.contains("rescale (#1 Source, now 2, new 3)"), "{text}");
        let requests = requests.lock().unwrap();
        assert_eq!(requests.iter().filter(|r| r.starts_with("PUT")).count(), 1);
    }

    #[test]
    fn a_rescale_that_waits_or_is_unknown_can_be_taken_back() {
        let (mut desk, _) = desk(|| None);
        let rescale = |progress| Report {
            action: Action::Rescale,
            ..report("rescale-1", progress)
        };
        let offers = |desk: &mut Desk, progress| {
            desk.reports = vec![rescale(progress)];
            desk.open(facts().target);
            desk.dialog.as_ref().unwrap().choices().to_vec()
        };
        let running = offers(&mut desk, Progress::Running);
        assert_eq!(running, [Action::Cancel]);
        for open in [
            Progress::Waiting(String::new()),
            Progress::Unknown(String::new()),
        ] {
            assert_eq!(offers(&mut desk, open), Action::ALL);
            assert!(desk.dialog.as_ref().unwrap().is_rescaling());
            assert!(desk.holds_quit());
            desk.is_quitting = false;
        }
        assert!(!desk.farewell().contains("trigger id"));
        desk.reports[0].asked = "#1 Source, now 2, new 3".into();
        desk.reports[0].progress = Progress::Waiting("#1 is at 2".into());
        let text = desk.farewell();
        let line = "rescale (#1 Source, now 2, new 3) not done yet: #1 is at 2";
        assert!(
            text.contains(line) && text.contains("may still run"),
            "{text}"
        );
    }

    #[test]
    fn a_stop_that_waits_can_only_be_canceled() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(Report {
            action: Action::Stop,
            ..report("1", Progress::Waiting("tasks have failed".into()))
        });
        desk.open(facts().target);
        assert_eq!(desk.dialog.as_ref().unwrap().choices(), [Action::Cancel]);
    }

    fn confirm_cancel(desk: &mut Desk) {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        for _ in 0..4 {
            desk.handle_key(KeyCode::Down.into(), now);
        }
        assert_eq!(desk.dialog.as_ref().unwrap().action(), Action::Cancel);
        desk.handle_key(KeyCode::Enter.into(), now);
        wait(desk, |d| matches!(stage(d), Stage::Asking { .. }));
        desk.dialog.as_mut().unwrap().drawn(true, now);
        for ch in "3f9a1c".chars() {
            desk.handle_key(KeyCode::Char(ch).into(), later);
        }
        desk.handle_key(KeyCode::Enter.into(), later);
    }

    #[test]
    fn a_refused_repeat_of_a_lost_cancel_proves_nothing() {
        let (mut desk, requests) = desk(|| Some((404, "{}".into())));
        let lost = Report {
            action: Action::Cancel,
            ..report("cancel-1", Progress::Unknown(String::new()))
        };
        desk.reports.push(lost);
        desk.open(facts().target);
        confirm_cancel(&mut desk);
        wait(&mut desk, |d| {
            d.dialog.is_none() && d.reports[0].progress != Progress::Sending
        });
        assert_eq!(desk.reports.len(), 1, "one report for both");
        assert!(is_unknown(&desk));
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|r| r.starts_with("PATCH")).count(),
            1
        );
    }

    #[test]
    fn does_not_cancel_while_another_cancel_started_meanwhile() {
        let (mut desk, requests) = desk(|| None);
        desk.open(facts().target);
        confirm_cancel(&mut desk);
        desk.reports.push(Report {
            action: Action::Cancel,
            ..report("cancel-1", Progress::Running)
        });
        wait(&mut desk, |d| {
            matches!(stage_of(d), Some(Stage::Refused(_)))
        });
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|r| r.starts_with("GET"))
        );
    }

    #[test]
    fn an_unfinished_savepoint_or_stop_counts_as_one_to_lose() {
        for (action, is_saving) in [
            (Action::Savepoint, true),
            (Action::Stop, true),
            (Action::Checkpoint, false),
        ] {
            for progress in [Progress::Running, Progress::Unknown(String::new())] {
                let (mut desk, _) = desk(|| None);
                desk.reports.push(Report {
                    action,
                    ..report("1", progress)
                });
                desk.open(facts().target);
                assert_eq!(desk.dialog.as_ref().unwrap().is_saving(), is_saving);
            }
        }
    }

    #[test]
    fn a_cancel_goes_out_beside_a_running_savepoint_and_keeps_its_report() {
        let (mut desk, requests) = desk(|| None);
        desk.reports.push(Report {
            action: Action::Savepoint,
            ..report("1", Progress::Unknown(String::new()))
        });
        desk.open(facts().target);
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        desk.handle_key(KeyCode::Down.into(), now);
        desk.handle_key(KeyCode::Enter.into(), now);
        for (word, is_second) in [("3f9a1c", false), ("lose it", true)] {
            wait(&mut desk, |d| {
                matches!(stage(d), Stage::Asking { .. })
                    && d.dialog.as_ref().unwrap().is_second() == is_second
            });
            desk.dialog.as_mut().unwrap().drawn(true, now);
            assert_eq!(posts(&requests), 0);
            for ch in word.chars() {
                desk.handle_key(KeyCode::Char(ch).into(), later);
            }
            desk.handle_key(KeyCode::Enter.into(), later);
        }
        wait(&mut desk, |d| {
            d.reports.len() == 2 && d.reports[1].progress != Progress::Sending
        });

        assert_eq!(desk.reports[0].action, Action::Savepoint);
        assert_eq!(desk.reports[1].action, Action::Cancel);
        let shown = desk
            .shown_for(&facts().target.jid)
            .map(|r| r.unwrap().action);
        assert_eq!(shown, [Action::Cancel, Action::Savepoint]);
        let requests = requests.lock().unwrap();
        let changes: Vec<_> = requests.iter().filter(|r| !r.starts_with("GET ")).collect();
        assert_eq!(
            changes,
            [&format!("PATCH /jobs/{}?mode=cancel ", facts().target.jid)]
        );
        let text = desk.farewell();
        assert!(text.contains("trigger id 1: savepoint") && !text.contains("trigger id cancel"));
    }

    #[test]
    fn a_doubt_does_not_hide_where_a_savepoint_is() {
        let (mut desk, _) = desk(|| None);
        desk.reports.push(report("1", Progress::Running));
        desk.reports[0].sending = 2;
        desk.reports[0].action = Action::Stop;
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
        let dialog = desk.dialog.as_ref().unwrap();
        assert_eq!(dialog.choices(), [Action::Cancel]);
        assert!(
            !dialog.is_saving(),
            "a savepoint that is there cannot be lost"
        );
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

        let mut renamed = facts().target;
        renamed.name = "payments".into();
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

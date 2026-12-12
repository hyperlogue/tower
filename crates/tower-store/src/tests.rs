use super::*;
use tower_protocol::{Capabilities, Secret};

fn record(id: &str, native: Option<&str>, pid: Option<u32>) -> AgentRecord {
    AgentRecord {
        generation: None,
        checkout_id: None,
        id: id.into(),
        display_name: None,
        node: "node".into(),
        harness: "codex".into(),
        mode: None,
        ownership: "registered".into(),
        protocol: None,
        trust: "weak".into(),
        native_session_id: native.map(str::to_owned),
        pid,
        pid_start_time: pid.map(|_| 1),
        shared_process: false,
        cwd: "~/work/x".into(),
        status: "unknown".into(),
        status_detail: None,
        caps: Capabilities::unavailable("not_implemented"),
        pool_session: None,
        attach_count: 0,
        sources: vec!["cli".into()],
        registered_at: 100,
        updated_at: 100,
        last_seen: 100,
        revision: 0,
        labels: Default::default(),
        tags: Default::default(),
        needs_attention: false,
        task_refs: Vec::new(),
        sync_state: "synced".into(),
    }
}
fn setup() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("db")).unwrap();
    store.initialize("host", "node").unwrap();
    (dir, store)
}
fn rule(id: &str, action: &str) -> Rule {
    Rule {
        id: id.into(),
        from: "*".into(),
        to: "*".into(),
        action: action.into(),
        kind: None,
        created_by: "human".into(),
        created_at: 1,
    }
}
fn update(id: &str, seq: u64, status: &str) -> UpdateParams {
    UpdateParams {
        delivery: Patch::Missing,
        id: id.into(),
        token: Secret("unused-by-store".into()),
        seq,
        status: Some(status.into()),
        display_name: Patch::Missing,
        detail: Patch::Missing,
    }
}
#[test]
fn identity_is_stable_and_conflicts_do_not_merge() {
    let (_dir, s) = setup();
    s.register_test(record("first", None, Some(42)), b"hash")
        .unwrap();
    let merged = s
        .register_test(record("discarded", Some("native"), Some(42)), b"other-hash")
        .unwrap();
    assert!(!merged.created);
    assert_eq!(merged.agent.record.id, "first");
    assert_eq!(merged.agent.token_hash, b"hash");
    s.register_test(record("second", Some("other"), Some(43)), b"second")
        .unwrap();
    assert!(
        s.register_test(record("conflict", Some("native"), Some(43)), b"bad")
            .is_err()
    );
    assert_eq!(s.agents(&AgentFilter::default()).unwrap().len(), 2);
    // Reused PID is a new process, never a match for the former identity.
    let mut reused = record("reused", None, Some(42));
    reused.pid_start_time = Some(2);
    assert!(s.register_test(reused, b"new").unwrap().created);
}
#[test]
fn existing_owned_identity_cannot_be_replaced_by_registration() {
    let (_dir, s) = setup();
    let mut owned = record("owned", Some("thread"), Some(42));
    owned.ownership = "owned".into();
    owned.trust = "strong".into();
    owned.sources = vec!["launcher".into()];
    s.register_test(owned, b"owner").unwrap();
    let result = s
        .register_test(record("external", Some("thread"), Some(42)), b"external")
        .unwrap();
    assert_eq!(result.agent.record.id, "owned");
    assert_eq!(result.agent.record.ownership, "owned");
    assert_eq!(result.agent.token_hash, b"owner");
}
#[test]
fn partial_update_and_stale_source_order_preserve_newer_state() {
    let (_dir, s) = setup();
    s.register_test(record("a", Some("thread"), None), b"hash")
        .unwrap();
    let mut u = update("a", 10, "working");
    u.display_name = Patch::Set("name".into());
    u.detail = Patch::Set(Value::Object(
        [("model".into(), Value::String("model".into()))].into(),
    ));
    s.update(&u, 200).unwrap();
    u.seq = 11;
    u.display_name = Patch::Clear;
    u.detail = Patch::Set(Value::Object(
        [("last_tool".into(), Value::String("Bash".into()))].into(),
    ));
    let revision = s.update(&u, 201).unwrap().revision;
    let result = s.update(&update("a", 9, "idle"), 202).unwrap();
    assert!(!result.applied);
    assert_eq!(result.revision, revision);
    let current = s.agent("a").unwrap();
    assert_eq!(current.record.status, "working");
    assert_eq!(current.record.display_name, None);
    let Some(Value::Object(detail)) = current.record.status_detail else {
        panic!("missing detail")
    };
    assert_eq!(detail.len(), 2);
    assert!(
        s.update(&update("a", u64::MAX, "waiting_approval"), 203)
            .unwrap()
            .applied
    );
    s.mark_unconfirmed(204).unwrap();
    assert_eq!(s.agent("a").unwrap().seq, u64::MAX);
    assert_eq!(s.agent("a").unwrap().record.status, "unknown");
}
#[test]
fn policy_snapshot_is_atomic_separate_and_durable() {
    let (dir, s) = setup();
    s.put_rule(rule("local", "allow")).unwrap();
    s.set_enrollment("allgather", Some("remote-node")).unwrap();
    assert!(s.apply_policy(5, &[rule("remote", "deny")]).unwrap());
    assert!(!s.apply_policy(5, &[rule("remote", "deny")]).unwrap());
    assert!(s.apply_policy(4, &[]).is_err());
    assert!(s.apply_policy(5, &[]).is_err());
    assert!(
        s.apply_policy(6, &[rule("duplicate", "allow"), rule("duplicate", "deny")])
            .is_err()
    );
    let before = s.rules().unwrap();
    assert_eq!(before.policy_revision, Some(5));
    assert_eq!(before.allgather_rules[0].action, "deny");
    s.replace_rules(&[]).unwrap();
    drop(s);
    let s = Store::open(&dir.path().join("db")).unwrap();
    let host = s.initialize("host", "new-random-name").unwrap();
    assert_eq!(host.mode, "allgather");
    assert_eq!(host.node_name, "remote-node");
    let rules = s.rules().unwrap();
    assert!(rules.local_rules.is_empty());
    assert_eq!(rules.allgather_rules, before.allgather_rules);
    s.set_enrollment("standalone", None).unwrap();
    assert_eq!(s.host().unwrap().node_name, "node");
}
#[test]
fn expiration_uses_confirmed_end_and_protects_active_and_pending_recovery() {
    let (_dir, s) = setup();
    for id in ["ended", "active", "pending"] {
        let mut r = record(id, None, None);
        r.ownership = "owned".into();
        s.register_test(r, b"hash").unwrap();
    }
    s.unregister("ended", 200).unwrap();
    s.unregister("pending", 200).unwrap();
    s.lock()
        .unwrap()
        .execute(
            "UPDATE agents SET recovery_pending=1 WHERE id='pending'",
            [],
        )
        .unwrap();
    s.unregister("ended", 500).unwrap();
    assert_eq!(s.agent("ended").unwrap().ended_at, Some(200));
    assert!(s.expire(1199, 1000).unwrap().is_empty());
    assert_eq!(s.expire(1200, 1000).unwrap(), vec!["ended"]);
    assert!(s.agent("active").is_ok());
    assert!(s.agent("pending").is_ok());
    // Explicit registration before expiry wins over the cleanup transaction.
    s.register_test(record("candidate", Some("reg"), None), b"hash")
        .unwrap();
    s.unregister("candidate", 100).unwrap();
    s.register_test(record("ignored", Some("reg"), None), b"new")
        .unwrap();
    assert!(s.expire(1_000_000, 1000).unwrap().is_empty());
    assert!(s.agent("candidate").is_ok());
}
#[test]
fn the_next_deadline_is_the_earliest_expiry_or_unseen_registration() {
    let (_dir, s) = setup();
    assert_eq!(s.next_deadline(1000).unwrap(), None);
    let mut owned = record("owned", None, None);
    owned.ownership = "owned".into();
    s.register_test(owned, b"hash").unwrap();
    s.register_test(record("watched", Some("w"), Some(7)), b"hash")
        .unwrap();
    assert_eq!(s.next_deadline(1000).unwrap(), None);
    s.unregister("owned", 500_000).unwrap();
    assert_eq!(s.next_deadline(1000).unwrap(), Some(501_000));
    assert_eq!(
        s.next_deadline(u64::MAX).unwrap(),
        Some(500_000 + (i64::MAX / 4) as u64)
    );
    s.unregister("watched", 300).unwrap();
    assert_eq!(s.next_deadline(1000).unwrap(), Some(60_300));
    s.register_test(record("unseen", Some("u"), None), b"hash")
        .unwrap();
    assert_eq!(s.next_deadline(1000).unwrap(), Some(60_300));
    assert_eq!(s.expire(60_300, 1000).unwrap(), vec!["watched"]);
    assert_eq!(s.next_deadline(1000).unwrap(), Some(180_100));
}
#[test]
fn token_names_are_unique_and_revocation_is_immediate() {
    let (_dir, s) = setup();
    let info = TokenInfo {
        name: "test".into(),
        scope: vec!["read".into()],
        created_at: 10,
        expires_at: Some(20),
    };
    s.issue_token(info.clone(), b"digest").unwrap();
    assert!(s.issue_token(info, b"second").is_err());
    assert_eq!(s.tokens().unwrap().len(), 1);
    s.revoke_token("test").unwrap();
    assert!(s.tokens().unwrap().is_empty());
}

#[test]
fn registration_guard_rejects_a_different_resolved_identity_without_mutation() {
    let (_dir, store) = setup();
    store.register_test(record("a", None, None), b"a").unwrap();
    store
        .register_test(record("b", Some("native-b"), Some(42)), b"b")
        .unwrap();
    let before = store.agent("b").unwrap().record;
    let mut candidate = record("new", None, Some(42));
    candidate.display_name = Some("unauthorized change".into());
    assert!(store.register(candidate, b"other", "a").is_err());
    assert_eq!(store.agent("b").unwrap().record, before);
    assert_eq!(store.agent("b").unwrap().token_hash, b"b");
    assert!(
        store
            .register(record("new", None, None), b"other", "a")
            .is_err()
    );
    assert_eq!(store.agents(&AgentFilter::default()).unwrap().len(), 2);
}

impl Store {
    fn register_test(&self, candidate: AgentRecord, hash: &[u8]) -> Result<Registration> {
        let target = self.registration_target(&candidate)?;
        let expected = target.map_or_else(|| candidate.id.clone(), |a| a.record.id);
        self.register(candidate, hash, &expected)
    }
}

#[test]
fn shared_processes_keep_native_identities_separate_and_reject_ambiguous_pid_registration() {
    let (_dir, store) = setup();
    let mut a = record("shared-a", Some("thread-a"), Some(123));
    a.shared_process = true;
    a.mode = Some("app-server".into());
    let mut b = record("shared-b", Some("thread-b"), Some(123));
    b.shared_process = true;
    b.mode = Some("app-server".into());
    store.register(a.clone(), b"a", &a.id).unwrap();
    store.register(b.clone(), b"b", &b.id).unwrap();
    assert_eq!(
        store
            .agent_by_native_id(&a.harness, "thread-a")
            .unwrap()
            .record
            .id,
        a.id
    );
    assert_eq!(
        store
            .agent_by_native_id(&b.harness, "thread-b")
            .unwrap()
            .record
            .id,
        b.id
    );
    assert_eq!(
        store.registration_target(&b).unwrap().unwrap().record.id,
        b.id
    );
    let unknown = record("unknown", None, Some(123));
    assert!(store.registration_target(&unknown).is_err());
}

#[test]
fn policy_deltas_are_atomic_ordered_and_replay_safe_after_restart() {
    let (dir, store) = setup();
    store.put_rule(rule("local", "allow")).unwrap();
    store
        .apply_policy(7, &[rule("a", "deny"), rule("b", "ask")])
        .unwrap();
    let delta = tower_protocol::PolicyDelta {
        policy_id: "tower".into(),
        base_revision: 7,
        revision: 8,
        upserts: vec![rule("a", "allow")],
        removed: vec!["b".into()],
        order: vec!["a".into()],
    };
    assert!(store.apply_policy_delta(&delta).unwrap());
    let before = store.rules().unwrap();
    assert_eq!(before.allgather_rules, vec![rule("a", "allow")]);
    assert!(before.local_rules.iter().any(|r| r.id == "local"));
    drop(store);
    let store = Store::open(&dir.path().join("db")).unwrap();
    assert!(!store.apply_policy_delta(&delta).unwrap());
    let mut conflict = delta.clone();
    conflict.upserts = vec![rule("a", "deny")];
    assert!(store.apply_policy_delta(&conflict).is_err());
    let mut wrong = delta;
    wrong.revision = 9;
    assert!(store.apply_policy_delta(&wrong).is_err());
    wrong.base_revision = 8;
    wrong.removed.clear();
    wrong.order.clear();
    assert!(store.apply_policy_delta(&wrong).is_err());
    assert_eq!(
        store.rules().unwrap().allgather_rules,
        before.allgather_rules
    );
    let empty = tower_protocol::PolicyDelta {
        policy_id: "tower".into(),
        base_revision: 8,
        revision: 9,
        upserts: vec![],
        removed: vec!["a".into()],
        order: vec![],
    };
    assert!(store.apply_policy_delta(&empty).unwrap());
    assert!(store.rules().unwrap().allgather_rules.is_empty());
    assert_eq!(store.rules().unwrap().local_rules, before.local_rules);
}

#[test]
fn session_tags_and_attention_are_atomic_and_survive_reconstruction() {
    let (dir, s) = setup();
    s.register_test(record("a", None, None), b"token").unwrap();
    s.edit_session(
        "a",
        &["pinned".into(), "review".into(), "pinned".into()],
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        s.agent("a")
            .unwrap()
            .record
            .tags
            .into_iter()
            .collect::<Vec<_>>(),
        ["pinned", "review"]
    );
    s.update(&update("a", 1, "working"), 102).unwrap();
    assert!(!s.agent("a").unwrap().record.needs_attention);
    s.update(&update("a", 2, "idle"), 103).unwrap();
    assert!(s.agent("a").unwrap().record.needs_attention);
    let cleared = s
        .edit_session("a", &[], &["review".into()], Some(false))
        .unwrap();
    assert!(!cleared.needs_attention);
    assert_eq!(cleared.tags.into_iter().collect::<Vec<_>>(), ["pinned"]);
    s.mark_unconfirmed(105).unwrap();
    drop(s);
    let s = Store::open(&dir.path().join("db")).unwrap();
    s.update(&update("a", 3, "idle"), 106).unwrap();
    assert!(!s.agent("a").unwrap().record.needs_attention);
    s.update(&update("a", 4, "waiting_approval"), 107).unwrap();
    assert!(s.agent("a").unwrap().record.needs_attention);
    s.edit_session("a", &[], &[], Some(false)).unwrap();
    s.mark_unconfirmed(109).unwrap();
    s.update(&update("a", 5, "waiting_approval"), 110).unwrap();
    assert!(!s.agent("a").unwrap().record.needs_attention);
    s.update(&update("a", 6, "working"), 111).unwrap();
    s.update(&update("a", 7, "idle"), 112).unwrap();
    assert!(s.agent("a").unwrap().record.needs_attention);
    assert!(
        s.edit_session("a", &["bad\ntag".into()], &[], None)
            .is_err()
    );
    assert!(
        s.edit_session("a", &["tag".into()], &["tag".into()], None)
            .is_err()
    );
    assert!(
        s.edit_session(
            "a",
            &(0..64).map(|n| n.to_string()).collect::<Vec<_>>(),
            &[],
            None
        )
        .is_err()
    );
    assert!(s.agent("a").unwrap().record.needs_attention);
}

#[test]
fn raised_attention_holds_until_the_session_works_or_it_is_cleared() {
    let (_dir, s) = setup();
    s.register_test(record("a", None, None), b"token").unwrap();
    s.update(&update("a", 1, "idle"), 101).unwrap();
    assert!(!s.agent("a").unwrap().record.needs_attention);
    let raised = s.edit_session("a", &[], &[], Some(true)).unwrap();
    assert!(raised.needs_attention);
    s.update(&update("a", 2, "idle"), 102).unwrap();
    assert!(s.agent("a").unwrap().record.needs_attention);
    s.update(&update("a", 3, "working"), 103).unwrap();
    assert!(!s.agent("a").unwrap().record.needs_attention);
    s.edit_session("a", &[], &[], Some(true)).unwrap();
    s.update(&update("a", 4, "working"), 104).unwrap();
    assert!(s.agent("a").unwrap().record.needs_attention);
    let cleared = s.edit_session("a", &[], &[], Some(false)).unwrap();
    assert!(!cleared.needs_attention);
    assert!(cleared.revision > raised.revision);
}

#[test]
fn expected_stop_does_not_raise_attention_but_lost_process_does() {
    let (_dir, s) = setup();
    for id in ["expected", "unexpected"] {
        s.register_test(record(id, None, None), b"token").unwrap();
        s.update(&update(id, 1, "working"), 101).unwrap();
    }
    s.expect_stop("expected").unwrap();
    for id in ["expected", "unexpected"] {
        s.mark_lost(id, 102).unwrap();
    }
    assert!(!s.agent("expected").unwrap().record.needs_attention);
    assert!(s.agent("unexpected").unwrap().record.needs_attention);
}

#[test]
fn managed_metadata_distinguishes_no_title_observation_from_cleared_title() {
    let (_dir, store) = setup();
    let mut original = record("managed", None, None);
    original.ownership = "owned".into();
    original.protocol = Some("terminal".into());
    original.display_name = Some("Previous native session".into());
    let session = ManagedSession {
        id: original.id.clone(),
        protocol: "terminal".into(),
        binding: Value::Null,
        launch: None,
        auto_resume: false,
    };
    store.create_managed(original, b"hash", &session).unwrap();
    let mut observation = Observation {
        id: "managed".into(),
        binding: None,
        status: "idle".into(),
        pid: None,
        pid_start_time: None,
        caps: Capabilities::unavailable("fixture"),
        terminal: None,
        recovery_pending: false,
        metadata: Default::default(),
    };
    store
        .observe_managed("terminal", observation.clone(), 200)
        .unwrap();
    assert_eq!(
        store
            .agent("managed")
            .unwrap()
            .record
            .display_name
            .as_deref(),
        Some("Previous native session")
    );
    observation.metadata.display_name = Patch::Clear;
    observation.metadata.detail = Some(Value::Object(Default::default()));
    store.observe_managed("terminal", observation, 201).unwrap();
    assert_eq!(store.agent("managed").unwrap().record.display_name, None);
}

#[test]
fn attaching_a_viewer_publishes_without_marking_the_session_updated() {
    let (_dir, store) = setup();
    let mut original = record("managed", None, None);
    original.ownership = "owned".into();
    original.protocol = Some("terminal".into());
    let session = ManagedSession {
        id: original.id.clone(),
        protocol: "terminal".into(),
        binding: Value::Null,
        launch: None,
        auto_resume: false,
    };
    store.create_managed(original, b"hash", &session).unwrap();
    let terminal = |attach_count| tower_sessions::terminal::TerminalState {
        pool_session: "pool".into(),
        attach_count,
        running: true,
        terminated: false,
    };
    let mut observation = Observation {
        id: "managed".into(),
        binding: None,
        status: "idle".into(),
        pid: None,
        pid_start_time: None,
        caps: Capabilities::unavailable("fixture"),
        terminal: Some(terminal(1)),
        recovery_pending: false,
        metadata: Default::default(),
    };
    store
        .observe_managed("terminal", observation.clone(), 200)
        .unwrap();
    let settled = store.agent("managed").unwrap().record;

    for (count, now) in [(0, 300), (1, 400)] {
        observation.terminal = Some(terminal(count));
        store
            .observe_managed("terminal", observation.clone(), now)
            .unwrap();
        let record = store.agent("managed").unwrap().record;
        assert_eq!(record.attach_count, count);
        assert!(record.revision > settled.revision);
        assert_eq!(record.updated_at, settled.updated_at);
    }
    let tagged = store
        .edit_session("managed", &["pinned".into()], &[], Some(false))
        .unwrap();
    assert!(tagged.revision > settled.revision);
    assert_eq!(tagged.updated_at, settled.updated_at);

    observation.status = "working".into();
    store.observe_managed("terminal", observation, 500).unwrap();
    assert_eq!(store.agent("managed").unwrap().record.updated_at, 500);
}

#[test]
fn existing_managed_reservations_get_a_stable_generation_on_observation() {
    let (_dir, store) = setup();
    let mut original = record("managed", None, None);
    original.ownership = "owned".into();
    original.protocol = Some("terminal".into());
    let session = ManagedSession {
        id: original.id.clone(),
        protocol: "terminal".into(),
        binding: Value::Null,
        launch: None,
        auto_resume: false,
    };
    store.create_managed(original, b"hash", &session).unwrap();
    store.lock().unwrap().execute(
        "UPDATE agents SET public_json=json_remove(public_json, '$.generation') WHERE id='managed'", []
    ).unwrap();
    assert_eq!(store.agent("managed").unwrap().record.generation, None);
    let mut observation = Observation {
        id: session.id.clone(),
        binding: None,
        status: "idle".into(),
        pid: None,
        pid_start_time: None,
        caps: Capabilities::unavailable("fixture"),
        terminal: None,
        recovery_pending: false,
        metadata: Default::default(),
    };
    store
        .observe_managed("terminal", observation.clone(), 200)
        .unwrap();
    let generation = store.agent("managed").unwrap().record.generation.unwrap();
    observation.status = "working".into();
    store.observe_managed("terminal", observation, 201).unwrap();
    assert_eq!(
        store.agent("managed").unwrap().record.generation,
        Some(generation)
    );
    store.replace_managed(&session, None, 201).unwrap();
    let replacement = store.agent("managed").unwrap().record.generation.unwrap();
    assert_ne!(replacement, generation);
}
#[test]
fn a_repeated_report_writes_nothing_until_the_record_goes_unseen() {
    let (_dir, s) = setup();
    s.register_test(record("a", Some("n"), None), b"hash")
        .unwrap();
    let first = s
        .update_repeating(&update("a", 1, "working"), 1_000, 30_000)
        .unwrap();
    assert!(first.applied);
    let seq = s.agent("a").unwrap().seq;

    // The same status again: no revision, no write, and the sequence
    // number is still free for the next report.
    let again = s
        .update_repeating(&update("a", seq + 1, "working"), 20_000, 30_000)
        .unwrap();
    assert!(!again.applied);
    let stored = s.agent("a").unwrap();
    assert_eq!(
        (stored.record.revision, stored.record.last_seen, stored.seq),
        (first.revision, 1_000, seq)
    );

    // Unseen for the whole interval: only `last_seen` moves.
    s.update_repeating(&update("a", seq + 1, "working"), 31_000, 30_000)
        .unwrap();
    let stored = s.agent("a").unwrap();
    assert_eq!(
        (stored.record.revision, stored.record.last_seen),
        (first.revision, 31_000)
    );
    assert_eq!(stored.record.updated_at, 1_000);

    // A change is applied as usual.
    let changed = s
        .update_repeating(&update("a", seq + 1, "idle"), 32_000, 30_000)
        .unwrap();
    assert!(changed.applied && changed.revision > first.revision);
    assert!(s.agent("a").unwrap().record.needs_attention);
}

#[test]
fn only_status_writes_commit_without_waiting_for_the_disk() {
    let (_dir, s) = setup();
    s.register_test(record("a", Some("n"), None), b"hash")
        .unwrap();
    let level = |s: &Store| -> u32 {
        s.lock()
            .unwrap()
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap()
    };
    assert_eq!(level(&s), 2);
    {
        let relaxed = s.database.lock_relaxed().unwrap();
        let during: u32 = relaxed
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(during, 1);
    }
    // Every later commit waits again, whether the status write succeeded,
    // was skipped or failed.
    s.update(&update("a", 1, "working"), 200).unwrap();
    assert_eq!(level(&s), 2);
    s.update_repeating(&update("a", 2, "working"), 300, 30_000)
        .unwrap();
    assert_eq!(level(&s), 2);
    assert!(s.update(&update("missing", 1, "working"), 400).is_err());
    assert_eq!(level(&s), 2);
}

#[test]
fn transcript_cursors_belong_to_one_remote_and_count_what_is_pending() {
    let (dir, s) = setup();
    let file = |path: &str, offset: u64, size: u64, state| TranscriptFile {
        path: path.into(),
        harness: "claude-code".into(),
        native_session_id: "11111111-2222-4333-8444-555555555555".into(),
        relative_path: format!("projects/p{path}"),
        whole: path.ends_with(".json"),
        inode: u64::MAX,
        head_sha256: (offset > 0).then(|| vec![1; 32]),
        generation: 2,
        offset,
        size,
        mtime: 1_700_000_000_000,
        state,
        uploaded_at: (offset > 0).then_some(offset),
        verified: (offset == size).then_some(TranscriptVerified {
            length: offset,
            mtime: 1_700_000_000_000,
            at: 7,
        }),
        issue: (state == TranscriptState::Skipped).then(|| TranscriptIssue {
            kind: "rejected".into(),
            detail: "Too large".into(),
            at: 3,
        }),
    };
    assert_eq!(s.transcript_counts().unwrap(), (None, Default::default()));
    let files = [
        file("/a.jsonl", 10, 30, TranscriptState::Active),
        file("/b.jsonl", 5, 5, TranscriptState::Active),
        file("/c.json", 0, 4, TranscriptState::Skipped),
        file("/d.jsonl", 9, 20, TranscriptState::Deleted),
        file("/e.jsonl", 9, 3, TranscriptState::Active),
    ];
    s.save_transcript_files("https://one.example", &files, &[], 1)
        .unwrap();
    assert_eq!(s.transcript_files("https://one.example").unwrap(), files);
    assert_eq!(
        s.transcript_counts().unwrap(),
        (
            Some("https://one.example".into()),
            TranscriptCounts {
                tracked: 3,
                pending_files: 2,
                pending_bytes: 20,
                skipped: 1,
                deleted: 1,
                last_upload_at: Some(10),
                last_verified_at: Some(7),
            }
        )
    );
    assert_eq!(
        s.transcript_problems().unwrap(),
        [TranscriptProblem {
            harness: "claude-code".into(),
            relative_path: "projects/p/c.json".into(),
            pending: false,
            issue: files[2].issue.clone().unwrap(),
        }]
    );
    let moved = file("/a.jsonl", 30, 30, TranscriptState::Active);
    s.save_transcript_files(
        "https://one.example",
        std::slice::from_ref(&moved),
        &["/e.jsonl".into(), "/missing".into()],
        2,
    )
    .unwrap();
    let kept = s.transcript_files("https://one.example").unwrap();
    assert_eq!(kept.len(), 4);
    assert_eq!(kept[0], moved);
    assert_eq!(s.transcript_counts().unwrap().1.pending_files, 0);
    assert!(
        s.transcript_files("https://two.example")
            .unwrap()
            .is_empty()
    );
    assert_eq!(s.transcript_counts().unwrap(), (None, Default::default()));
    // A table left by an earlier build is replaced.
    s.lock()
        .unwrap()
        .execute_batch("DROP TABLE transcript_sync; CREATE TABLE transcript_sync(path TEXT)")
        .unwrap();
    drop(s);
    let s = Store::open(&dir.path().join("db")).unwrap();
    s.save_transcript_files("https://one.example", &files, &[], 1)
        .unwrap();
    assert_eq!(s.transcript_files("https://one.example").unwrap(), files);
}

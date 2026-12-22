#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use serde_json::json;
use tempfile::TempDir;

struct Harness {
    _directory: TempDir,
    client: reqwest::Client,
    url: String,
    gateway: Arc<Gateway>,
    app: Router,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Harness {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let token = directory.path().join("token");
        std::fs::write(&token, "boundary-secret").unwrap();
        let gateway = Gateway::new(
            BearerToken::load(&token).unwrap(),
            vec![directory.path().canonicalize().unwrap()],
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/acp/v2", listener.local_addr().unwrap());
        let app = router(gateway.clone()).unwrap();
        let served_app = app.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, served_app).await.unwrap();
        });
        Self {
            _directory: directory,
            client: reqwest::Client::new(),
            url,
            gateway,
            app,
            server,
        }
    }
    async fn raw(&self, value: Value) -> (StatusCode, Value) {
        match handle(
            State(self.gateway.clone()),
            Json(serde_json::from_value(value).unwrap()),
        )
        .await
        {
            Ok(Json(value)) => (StatusCode::OK, value),
            Err(Failure(status, message, _)) => (status, json!({"error":message})),
        }
    }

    async fn call(&self, value: Value) -> Value {
        let (status, value) = self.raw(value).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        value
    }
    async fn child(&self) {
        // A fake is used at the real ACP subprocess boundary, not a callback in
        // the supervisor. An explicit command releases delayed work deterministically.
        let source = r#"
import sys,json
pending=None
def emit(value):
 print(json.dumps(value),flush=True)
def result(req,value):
 emit({'jsonrpc':'2.0','id':req['id'],'result':value})
for line in sys.stdin:
 req=json.loads(line); method=req['method']
 if method=='initialize': result(req,{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}})
 elif method=='session/new': result(req,{'sessionId':'resident','configOptions':[]})
 elif method=='session/prompt':
  pending=req
  emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'resident','update':{'sessionUpdate':'state_update','state':'running'}}})
  emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'resident','update':{'sessionUpdate':'agent_message','content':[],'id':'started'}}})
 elif method=='$/cancel_request' and pending and req['params']['requestId']==pending['id']:
  emit({'jsonrpc':'2.0','id':pending['id'],'error':{'code':-32800,'message':'Request cancelled'}}); pending=None
 elif method=='session/cancel' or method=='kit/session/status':
  emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'resident','update':{'sessionUpdate':'state_update','state':'idle'}}})
  emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'resident','update':{'sessionUpdate':'agent_message','content':[],'id':method}}})
  if pending: result(pending,{'stopReason':'cancelled' if method=='session/cancel' else 'end_turn'}); pending=None
  if 'id' in req: result(req,{})
 elif 'id' in req: result(req,{})
"#;
        self.child_source("resident", source, &[]).await;
    }
    async fn child_source(&self, id: &str, source: &str, args: &[String]) {
        let child = tokio::process::Command::new("python3")
            .args(["-u", "-c", source])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let (activity_tx, activity) = watch::channel(0u64);
        let actor = Actor {
            id: id.to_owned(),
            root: self.gateway.roots[0].clone(),
            restore: false,
            closed: false,
            attachment: None,
            committed_owner: None,
            serial: 0,
            pending: HashMap::new(),
            initialized: None,
            session_result: None,
            session_info: None,
            state: json!({"sessionUpdate":"state_update","state":"idle"}),
            journal: VecDeque::new(),
            journal_bytes: 0,
            replay_complete: true,
            activity: activity_tx,
        };
        let (sender, receiver) = mpsc::channel(32);
        let (completion, stopped) = watch::channel(());
        tokio::spawn(async move {
            actor.run(child, receiver).await;
            drop(completion);
        });
        self.gateway.sessions.lock().await.insert(
            id.to_owned(),
            Entry {
                root: self.gateway.roots[0].clone(),
                sender,
                stopped,
                activity,
            },
        );
    }
    async fn attach(&self) -> String {
        self.call(json!({"op":"attach","session":"resident","replay":true}))
            .await["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn send(&self, attachment: &str, message: Value) {
        self.call(
            json!({"op":"send","session":"resident","attachment":attachment,"message":message}),
        )
        .await;
    }
    async fn events(&self, attachment: &str, predicate: impl Fn(&[Value]) -> bool) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let result = self.call(json!({"op":"poll","session":"resident","attachment":attachment,"cursor":0})).await;
                let events:Vec<_> = result["events"].as_array().unwrap().iter().map(|e|e["message"].clone()).collect();
                if predicate(&events) { break events; }
                tokio::task::yield_now().await;
            }
        }).await.unwrap()
    }
    async fn handshake(&self, attachment: &str) {
        self.send(
            attachment,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        )
        .await;
        self.events(attachment, |events| events.iter().any(|e| e["id"] == 1))
            .await;
        self.send(
            attachment,
            json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/ignored"}}),
        )
        .await;
        self.events(attachment, |events| events.iter().any(|e| e["id"] == 2))
            .await;
    }
}
#[tokio::test]
async fn prompt_withdrawal_maps_the_controller_request_id_to_the_child() {
    let harness = Harness::new().await;
    harness.child().await;
    let attachment = harness.attach().await;
    harness.handshake(&attachment).await;
    harness
        .send(
            &attachment,
            json!({"jsonrpc":"2.0","id":"held-prompt","method":"session/prompt","params":{"sessionId":"resident","delivery":"steer","prompt":[{"type":"text","text":"withdraw me"}]}}),
        )
        .await;
    harness
        .events(&attachment, |events| {
            events
                .iter()
                .any(|e| e["params"]["update"]["id"] == "started")
        })
        .await;
    harness
        .send(
            &attachment,
            json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"held-prompt"}}),
        )
        .await;
    let events = harness
        .events(&attachment, |events| {
            events.iter().any(|e| e["id"] == "held-prompt")
        })
        .await;
    assert!(
        events
            .iter()
            .any(|event| { event["id"] == "held-prompt" && event["error"]["code"] == -32800 })
    );
}

#[tokio::test]
async fn completed_actor_reclamation_keeps_live_replacement() {
    let harness = Harness::new().await;
    let source = "import sys; sys.stdin.read()";
    harness.child_source("resident", source, &[]).await;
    let mut old = harness.gateway.sessions.lock().await["resident"].clone();
    harness.child_source("resident", source, &[]).await;
    let mut replacement = harness.gateway.sessions.lock().await["resident"].clone();
    let (reply, _) = oneshot::channel();
    old.sender
        .send(Envelope {
            request: Request::Shutdown,
            reply,
        })
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), old.stopped.changed())
            .await
            .unwrap()
            .is_err()
    );
    // The old generation completed after replacement. Listing/repeated sweeps
    // must select the current entry, not remove a captured session ID.
    for _ in 0..2 {
        let rows = harness.call(json!({"op":"list"})).await;
        assert_eq!(rows["sessions"][0]["state"], "resident");
        assert!(
            harness.gateway.sessions.lock().await["resident"]
                .sender
                .same_channel(&replacement.sender)
        );
    }
    let (reply, _) = oneshot::channel();
    replacement
        .sender
        .send(Envelope {
            request: Request::Shutdown,
            reply,
        })
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), replacement.stopped.changed())
            .await
            .unwrap()
            .is_err()
    );
    for _ in 0..2 {
        let rows = harness.call(json!({"op":"list"})).await;
        assert_eq!(rows["sessions"], json!([]));
        assert!(harness.gateway.sessions.lock().await.is_empty());
    }
}

#[tokio::test]
async fn closed_command_receiver_does_not_reclaim_unfinished_actor() {
    let harness = Harness::new().await;
    let (sender, receiver) = mpsc::channel(1);
    let (completion, stopped) = watch::channel(());
    let (_activity, activity) = watch::channel(0);
    drop(receiver);
    harness.gateway.sessions.lock().await.insert(
        "stopping".into(),
        Entry {
            root: harness.gateway.roots[0].clone(),
            sender,
            stopped,
            activity,
        },
    );
    let rows = harness.call(json!({"op":"list"})).await;
    assert_eq!(rows["sessions"][0]["state"], "exited");
    assert_eq!(harness.gateway.sessions.lock().await.len(), 1);
    drop(completion);
    let rows = harness.call(json!({"op":"list"})).await;
    assert_eq!(rows["sessions"], json!([]));
    assert!(harness.gateway.sessions.lock().await.is_empty());
}

#[tokio::test]
async fn auth_precedes_parsing_and_registration_precedes_spawn() {
    let harness = Harness::new().await;
    for token in [None, Some("wrong")] {
        let mut request = harness.client.post(&harness.url).body("not json");
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        assert_eq!(
            request.send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let unregistered = tempfile::tempdir().unwrap();
    let (status, _) = harness
        .raw(json!({"op":"create","root":unregistered.path()}))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(harness.gateway.sessions.lock().await.is_empty());
    let (status, _) = harness
        .raw(json!({"op":"create","root":harness.gateway.roots[0],"session":"../../elsewhere"}))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(harness.gateway.sessions.lock().await.is_empty());
}
#[tokio::test]
async fn disconnect_replay_single_controller_and_stale_response_isolation() {
    let harness = Harness::new().await;
    harness.child().await;
    let first = harness.attach().await;
    harness.handshake(&first).await;
    assert_eq!(
        harness
            .raw(json!({"op":"attach","session":"resident","replay":true}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    harness.send(&first,json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}})).await;
    harness
        .events(&first, |events| {
            events
                .iter()
                .any(|e| e["params"]["update"]["id"] == "started")
        })
        .await;
    harness
        .call(json!({"op":"detach","session":"resident","attachment":first}))
        .await;
    let listed = harness.call(json!({"op":"list"})).await;
    assert_eq!(listed["sessions"][0]["state"], "resident");
    let second = harness.attach().await;
    harness.handshake(&second).await;
    let replay = harness.events(&second, |_| true).await;
    assert!(
        replay
            .iter()
            .any(|event| event["params"]["update"]["state"] == "running")
    );
    // A second startup on the same attachment must not duplicate replay.
    let (status, _) = harness
        .raw(json!({"op":"send","session":"resident","attachment":second,
        "message":{"jsonrpc":"2.0","id":90,"method":"session/new","params":{"sessionId":"resident"}}}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(harness.raw(json!({"op":"send","session":"resident","attachment":first,"message":{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"resident"}}})).await.0,StatusCode::CONFLICT);
    harness
        .send(
            &second,
            json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"resident"}}),
        )
        .await;
    let events = harness
        .events(&second, |events| {
            events
                .iter()
                .any(|e| e["params"]["update"]["id"] == "session/cancel")
        })
        .await;
    assert!(
        events
            .iter()
            .any(|e| e["params"]["update"]["id"] == "started")
    );
    assert!(
        !events.iter().any(|e| e["id"] == 3),
        "old response must not collide with new attachment request IDs"
    );
    assert!(
        events
            .iter()
            .any(|event| event["params"]["update"]["state"] == "idle")
    );
    // The same unacknowledged cursor can be fetched again without losing events.
    assert_eq!(events, harness.events(&second, |_| true).await);
    harness.send(&second,json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}})).await;
    harness
        .send(
            &second,
            json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"resident"}}),
        )
        .await;
    let events = harness
        .events(&second, |events| events.iter().any(|e| e["id"] == 4))
        .await;
    assert!(
        events
            .iter()
            .any(|e| e["id"] == 4 && e["result"]["stopReason"] == "cancelled")
    );
    // Malformed object shapes fail without poisoning the resident actor.
    let (status,_)=harness.raw(json!({"op":"send","session":"resident","attachment":second,"message":{"jsonrpc":"2.0","id":8,"method":"initialize","params":"wrong"}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    harness
        .send(
            &second,
            json!({"jsonrpc":"2.0","id":9,"method":"initialize","params":{}}),
        )
        .await;
    harness
        .events(&second, |events| events.iter().any(|e| e["id"] == 9))
        .await;
}
#[test]
fn bind_policy_requires_separate_explicit_opt_ins() {
    for private in [false, true] {
        for wildcard in [false, true] {
            for (address, expected) in [
                ("127.0.0.1:0", true),
                ("[::1]:0", true),
                ("10.1.2.3:80", private),
                ("172.16.0.1:80", private),
                ("192.168.1.1:80", private),
                ("[fd00::1]:80", private),
                ("0.0.0.0:80", wildcard),
                ("[::]:80", wildcard),
                ("8.8.8.8:80", false),
                ("[2606:4700:4700::1111]:80", false),
                ("169.254.1.1:80", false),
                ("[fe80::1]:80", false),
                ("224.0.0.1:80", false),
                ("[ff02::1]:80", false),
                ("255.255.255.255:80", false),
                ("[::ffff:8.8.8.8]:80", false),
            ] {
                assert_eq!(
                    permitted_address(address.parse().unwrap(), private, wildcard),
                    expected,
                    "{address}: private={private}, wildcard={wildcard}"
                );
            }
        }
    }
}

pub(super) fn isolated_actor() -> Actor {
    Actor {
        id: "resident".into(),
        root: PathBuf::from("/approved"),
        restore: false,
        closed: false,
        attachment: None,
        committed_owner: None,
        serial: 0,
        pending: HashMap::new(),
        initialized: None,
        session_result: None,
        session_info: None,
        state: json!({"sessionUpdate":"state_update","state":"idle"}),
        journal: VecDeque::new(),
        journal_bytes: 0,
        replay_complete: true,
        activity: watch::channel(0).0,
    }
}

#[tokio::test]
async fn accepted_child_write_retains_charge_after_dequeue_until_consumed() {
    use agent_client_protocol::{BoundedChannel, ChannelLimits, TransportFrame};
    use futures_util::StreamExt;

    for release_write in [false, true] {
        let (producer, mut incoming) = BoundedChannel::duplex(ChannelLimits {
            max_buffered_frames: 1,
            ..ChannelLimits::default()
        })
        .unwrap();
        let message = json!({"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}});
        producer
            .tx
            .try_send(TransportFrame::parse_json(&message.to_string()))
            .unwrap();
        let charge = Arc::new(incoming.rx.next().await.unwrap());
        let mut actor = isolated_actor();
        let (writes, mut receiver) = mpsc::channel(1);
        let attached = actor
            .command(
                Request::Attach {
                    startup: None,
                    session: actor.id.clone(),
                    replace: false,
                    replay: true,
                },
                &writes,
            )
            .unwrap();
        actor
            .command(
                Request::Send {
                    session: actor.id.clone(),
                    attachment: attached["attachment"].as_str().unwrap().into(),
                    message: message.clone(),
                    charge: Some(charge),
                },
                &writes,
            )
            .unwrap();
        // HTTP-side ownership is gone. Dequeue alone must not return capacity:
        // the child writer still has to serialize and write this payload.
        let mut writing = Some(receiver.try_recv().unwrap());
        if release_write {
            drop(writing.take());
        }
        let admitted = producer
            .tx
            .try_send(TransportFrame::parse_json(&message.to_string()));
        assert_eq!(admitted.is_ok(), release_write);
        drop(writing);
    }
}

#[test]
fn failed_child_enqueue_does_not_publish_pending_request() {
    let mut actor = isolated_actor();
    let (writes, mut receiver) = mpsc::channel(1);
    let attached = actor
        .command(
            Request::Attach {
                startup: None,
                session: actor.id.clone(),
                replace: false,
                replay: true,
            },
            &writes,
        )
        .unwrap();
    let attachment = attached["attachment"].as_str().unwrap().to_owned();
    writes
        .try_send(ChildWrite {
            withdrawals: Vec::new(),
            message: json!({"occupied":true}),
            _charge: None,
        })
        .unwrap();
    let request = || Request::Send {
        charge: None,
        session: "resident".into(),
        attachment: attachment.clone(),
        message: json!({"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}}),
    };
    assert!(actor.command(request(), &writes).is_err());
    assert!(actor.pending.is_empty());
    receiver.try_recv().unwrap();
    actor.command(request(), &writes).unwrap();
    assert_eq!(actor.pending.len(), 1);
    assert_eq!(
        receiver.try_recv().unwrap().message["method"],
        "session/prompt"
    );
}

#[test]
fn failed_replay_claim_preserves_owner_and_stale_release_preserves_replacement() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    let claim = |replace| Request::Attach {
        startup: None,
        session: "resident".into(),
        replace,
        replay: true,
    };
    let first = actor.command(claim(false), &writes).unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let second = actor.command(claim(true), &writes).unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(first, second);
    assert!(
        actor
            .command(
                Request::Detach {
                    session: actor.id.clone(),
                    attachment: first
                },
                &writes
            )
            .is_err()
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, second);
    actor.remember(json!({"payload":"x".repeat(MAX_REPLAY + 1)}));
    assert!(!actor.replay_complete);
    assert!(actor.journal_bytes <= MAX_REPLAY);
    assert!(actor.command(claim(true), &writes).is_err());
    assert_eq!(actor.attachment.as_ref().unwrap().id, second);
}

#[tokio::test]
async fn dropped_acceptance_future_does_not_cancel_resident_request() {
    let harness = Harness::new().await;
    harness.child().await;
    let attachment = harness.attach().await;
    harness.handshake(&attachment).await;
    let entry = harness.gateway.sessions.lock().await["resident"].clone();
    let (reply, accepted) = oneshot::channel();
    entry.sender.send(Envelope {
        request: Request::Send {
            charge: None,
            session: "resident".into(), attachment: attachment.clone(),
            message: json!({"jsonrpc":"2.0","id":51,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}}),
        }, reply,
    }).await.unwrap();
    drop(accepted);
    harness
        .events(&attachment, |events| {
            events
                .iter()
                .any(|event| event["params"]["update"]["state"] == "running")
        })
        .await;
    harness
        .send(
            &attachment,
            json!({"jsonrpc":"2.0","method":"kit/session/status","params":{"sessionId":"resident"}}),
        )
        .await;
    let events = harness
        .events(&attachment, |events| {
            events.iter().any(|event| event["id"] == 51)
        })
        .await;
    assert!(
        events
            .iter()
            .any(|event| event["id"] == 51 && event["result"]["stopReason"] == "end_turn")
    );
}

#[test]
fn transcript_replay_overflow_returns_error_not_truncated_success() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    let attachment = actor
        .command(
            Request::Attach {
                startup: None,
                session: actor.id.clone(),
                replace: false,
                replay: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    actor.pending.insert(
        1,
        Pending {
            attachment: attachment.clone(),
            original: json!(42),
            method: "session/resume".into(),
            explicit_delivery: false,
            withdrawal_pending: false,
            replay: true,
        },
    );
    actor.remember(json!({"payload":"x".repeat(MAX_REPLAY + 1)}));
    actor.output(json!({"jsonrpc":"2.0","id":1,"result":{"configOptions":[]}}));
    let events = actor
        .command(
            Request::Poll {
                session: actor.id.clone(),
                attachment,
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    let response = &events["events"][0]["message"];
    assert_eq!(response["id"], 42);
    assert!(response.get("error").is_some());
    assert!(response.get("result").is_none());
    assert!(!actor.attachment.as_ref().unwrap().live);
}

#[test]
fn no_replay_restore_and_claim_survive_incomplete_internal_cache() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.remember(json!({"payload":"x".repeat(MAX_REPLAY + 1)}));
    assert!(!actor.replay_complete);
    let attachment = actor
        .command(
            Request::Attach {
                startup: None,
                session: actor.id.clone(),
                replace: true,
                replay: false,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    actor.pending.insert(
        1,
        Pending {
            attachment: attachment.clone(),
            original: json!(42),
            method: "session/resume".into(),
            explicit_delivery: false,
            withdrawal_pending: false,
            replay: false,
        },
    );
    actor.output(json!({"jsonrpc":"2.0","id":1,"result":{"sessionId":"resident"}}));
    let owner = actor.attachment.as_ref().unwrap();
    assert!(owner.live);
    assert_eq!(owner.events.len(), 3);
    assert_eq!(owner.events[2].1["id"], 42);
    assert!(owner.events[2].1.get("error").is_none());
    assert_eq!(
        owner.events[2].1["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        false
    );
    // A later full-replay claimant still cannot evict this healthy controller.
    assert!(
        actor
            .command(
                Request::Attach {
                    startup: None,
                    session: actor.id.clone(),
                    replace: true,
                    replay: true,
                },
                &writes
            )
            .is_err()
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, attachment);
}

#[tokio::test]
async fn raw_sdk_body_limit_covers_declared_and_streamed_lengths() {
    let harness = Harness::new().await;
    let initialize = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"limit-test","version":"1"},"capabilities":{}}}).to_string();
    let at_limit = format!("{initialize}{}", " ".repeat(1024 * 1024 - initialize.len()));
    let oversized = format!("{at_limit} ");
    // Exercise early responses through the real router. A network client still
    // writing a rejected body can observe TCP reset instead of the already-sent
    // 401/413; that socket race is not this admission assertion. Integration
    // coverage separately sends an unknown-length oversized body over HTTP.
    use axum::body::Body;
    use tower::ServiceExt as _;
    let app = router(harness.gateway.clone()).unwrap();
    for streamed in [false, true] {
        for authorized in [false, true] {
            let body = if streamed {
                let chunks: Vec<_> = oversized
                    .as_bytes()
                    .chunks(65536)
                    .map(|chunk| Ok::<_, io::Error>(chunk.to_vec()))
                    .collect();
                Body::from_stream(futures_util::stream::iter(chunks))
            } else {
                Body::from(oversized.clone())
            };
            let mut request = axum::http::Request::builder()
                .method("POST")
                .uri("/acp/v2")
                .header("Content-Type", "application/json");
            if !streamed {
                request = request.header("Content-Length", oversized.len());
            }
            if authorized {
                request = request.header("Authorization", "Bearer boundary-secret");
            }
            let response = app
                .clone()
                .oneshot(request.body(body).unwrap())
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if authorized {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::UNAUTHORIZED
                },
                "streamed={streamed}, authorized={authorized}"
            );
        }
    }
    // Exactly the public limit still reaches the real SDK and initializes.
    let response = harness
        .client
        .post(&harness.url)
        .bearer_auth("boundary-secret")
        .header("Content-Type", "application/json")
        .body(at_limit)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let connection = response.headers()["acp-connection-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        response.json::<Value>().await.unwrap()["result"]["protocolVersion"],
        2
    );
    assert_eq!(
        harness
            .client
            .delete(&harness.url)
            .bearer_auth("boundary-secret")
            .header("acp-connection-id", &connection)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    for missing in [&connection, "not-a-connection"] {
        assert_eq!(
            harness
                .client
                .delete(&harness.url)
                .bearer_auth("boundary-secret")
                .header("acp-connection-id", missing)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
}

#[tokio::test]
async fn http_delete_drains_accepted_prompt_behind_blocked_initialization() {
    use axum::body::{Body, Bytes};
    use std::{future::Future as _, task::Poll};
    use tokio::io::AsyncReadExt as _;
    use tower::ServiceExt as _;
    async fn event(response: &mut reqwest::Response, buffer: &mut String) -> Value {
        loop {
            if let Some(end) = buffer.find("\n\n") {
                let frame: String = buffer.drain(..end + 2).collect();
                if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                    return serde_json::from_str(data).unwrap();
                }
            } else {
                let chunk = response
                    .chunk()
                    .await
                    .unwrap()
                    .expect("SSE ended before setup");
                buffer.push_str(std::str::from_utf8(&chunk).unwrap());
            }
        }
    }
    // Exercise both ordinary DELETE and cancellation of its HTTP requester.
    // Only the external ACP child boundary is fake; real HTTP/SDK mailboxes,
    // adapter serialization, actor ownership, and teardown all participate.
    for cancel_delete in [false, true] {
        let harness = Harness::new().await;
        harness.child().await;
        let blocked = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        harness
            .child_source(
                "blocked",
                r#"
import sys,json,socket
for line in sys.stdin:
 req=json.loads(line)
 if req['method']=='initialize':
  with socket.create_connection(('127.0.0.1',int(sys.argv[1]))) as gate:
   gate.sendall(b'R')
   assert gate.recv(1)==b'G'
  result={'protocolVersion':2,'info':{'name':'blocked','version':'1'},'capabilities':{}}
 else: result={'sessionId':'blocked','configOptions':[]}
 if 'id' in req: print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}),flush=True)
"#,
                &[blocked.local_addr().unwrap().port().to_string()],
            )
            .await;
        let initialized = harness.client.post(&harness.url).bearer_auth("boundary-secret").json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"drain-test","version":"1"},"capabilities":{}}})).send().await.unwrap();
        assert_eq!(initialized.status(), StatusCode::OK);
        let connection = initialized.headers()["acp-connection-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let mut stream = harness
            .client
            .get(&harness.url)
            .bearer_auth("boundary-secret")
            .header("acp-connection-id", &connection)
            .header("acp-session-id", "resident")
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        let post = |message: Value| {
            harness
                .client
                .post(&harness.url)
                .bearer_auth("boundary-secret")
                .header("acp-connection-id", &connection)
                .json(&message)
        };
        assert_eq!(post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"resident","cwd":harness.gateway.roots[0]}})).send().await.unwrap().status(), StatusCode::ACCEPTED);
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut buffer = String::new();
            loop {
                let message = event(&mut stream, &mut buffer).await;
                if message["id"] == 2 {
                    assert!(message.get("error").is_none(), "{message}");
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(post(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"blocked","cwd":harness.gateway.roots[0]}})).send().await.unwrap().status(), StatusCode::ACCEPTED);
        let (mut release, _) = tokio::time::timeout(Duration::from_secs(5), blocked.accept())
            .await
            .unwrap()
            .unwrap();
        let mut ready = [0];
        release.read_exact(&mut ready).await.unwrap();
        assert_eq!(ready, [b'R']);
        // A receives HTTP 202 while B still prevents adapter dispatch.
        assert_eq!(post(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"resident","prompt":[]}})).send().await.unwrap().status(), StatusCode::ACCEPTED);
        // Initialize the competing connections before reserving all eight MiB
        // of the SDK's global body budget. Both paths share this exact router.
        let mut other_connections = Vec::new();
        for _ in 0..8 {
            let response = harness.client.post(&harness.url).bearer_auth("boundary-secret").json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"body-holder","version":"1"},"capabilities":{}}})).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            other_connections.push(
                response.headers()["acp-connection-id"]
                    .to_str()
                    .unwrap()
                    .to_owned(),
            );
            let _ = response.bytes().await.unwrap();
        }
        let request = |method: &str, connection: &str, body: Body| {
            axum::http::Request::builder()
                .method(method)
                .uri("/acp/v2")
                .header("Authorization", "Bearer boundary-secret")
                .header("Content-Type", "application/json")
                .header("acp-connection-id", connection)
                .body(body)
                .unwrap()
        };
        let mut bodies = tokio::task::JoinSet::new();
        for other in &other_connections {
            let (ready, polled) = tokio::sync::oneshot::channel();
            let mut ready = Some(ready);
            let body = Body::from_stream(futures_util::stream::poll_fn(move |_| {
                if let Some(ready) = ready.take() {
                    ready.send(()).unwrap();
                }
                Poll::<Option<Result<Bytes, io::Error>>>::Pending
            }));
            bodies.spawn(harness.app.clone().oneshot(request("POST", other, body)));
            // A body is polled only after the SDK holds its 1 MiB reservation.
            tokio::time::timeout(Duration::from_secs(5), polled)
                .await
                .expect("SDK did not poll the reserved body")
                .unwrap();
        }
        let unpollable_body = || {
            Body::from_stream(futures_util::stream::poll_fn(
                |_| -> Poll<Option<Result<Bytes, io::Error>>> {
                    panic!("rejected POST must not poll its body")
                },
            ))
        };
        let response = harness
            .app
            .clone()
            .oneshot(request("POST", &other_connections[0], unpollable_body()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);

        let mut deletion = Box::pin(harness.app.clone().oneshot(request(
            "DELETE",
            &connection,
            Body::empty(),
        )));
        // Poll the real service once: DELETE must seal synchronously, without a
        // body/core reservation, then wait for the blocked adapter to drain.
        std::future::poll_fn(|cx| {
            assert!(deletion.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let response = harness
            .app
            .clone()
            .oneshot(request("POST", &connection, unpollable_body()))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::GONE,
            "sealed admission must precede the exhausted body budget"
        );
        let deletion = if cancel_delete {
            drop(deletion);
            None
        } else {
            Some(deletion)
        };
        release.write_all(b"G").await.unwrap();
        if let Some(deletion) = deletion {
            let deleted = tokio::time::timeout(Duration::from_secs(5), deletion)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(deleted.status(), StatusCode::ACCEPTED);
        }
        // Cancellation of the HTTP request cannot abandon server teardown.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let response = harness
                    .client
                    .get(&harness.url)
                    .bearer_auth("boundary-secret")
                    .header("acp-connection-id", &connection)
                    .header("accept", "text/event-stream")
                    .send()
                    .await
                    .unwrap();
                if response.status() == StatusCode::NOT_FOUND {
                    break;
                }
            }
        })
        .await
        .expect("SDK connection was not removed after drain");
        let attachment = harness
            .call(json!({"op":"attach","session":"resident","replace":true,"replay":true}))
            .await["attachment"]
            .as_str()
            .unwrap()
            .to_owned();
        harness.handshake(&attachment).await;
        harness
            .events(&attachment, |events| {
                events
                    .iter()
                    .any(|message| message["params"]["update"]["id"] == "started")
            })
            .await;
        // The accepted prompt remains under resident ownership after DELETE.
        harness.send(&attachment, json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"resident"}})).await;
        harness
            .events(&attachment, |events| {
                events
                    .iter()
                    .any(|message| message["params"]["update"]["state"] == "idle")
            })
            .await;
        // Keep every body reservation alive through teardown and actor checks.
        bodies.abort_all();
        while let Some(result) = bodies.join_next().await {
            assert!(result.unwrap_err().is_cancelled());
        }
    }
}

pub(super) fn resident_claim(actor: &Actor, replay: bool, id: u64) -> Request {
    Request::Attach {
        session: actor.id.clone(),
        replace: true,
        replay,
        startup: Some(
            json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":actor.id}}),
        ),
    }
}

fn state_update(state: &str) -> Value {
    json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"resident","update":{"sessionUpdate":"state_update","state":state}}})
}

#[test]
fn resident_snapshot_follows_replay_and_precedes_success() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor.output(state_update("running"));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"resident","update":{"sessionUpdate":"agent_message","id":"done","content":[]}}}));
    // Assistant output is not evidence that foreground work stopped.
    actor
        .command(resident_claim(&actor, true, 50), &writes)
        .unwrap();
    let events: Vec<_> = actor
        .attachment
        .as_ref()
        .unwrap()
        .events
        .iter()
        .map(|(_, m, _)| m)
        .collect();
    assert_eq!(events.len(), 5);
    assert_eq!(events[1]["params"]["update"]["id"], "done");
    assert_eq!(
        events[2]["params"]["update"]["sessionUpdate"],
        "config_option_update"
    );
    assert_eq!(events[3]["params"]["update"]["state"], "running");
    assert_eq!(events[4]["id"], 50);
    assert_eq!(
        events[4]["result"]["_meta"]["kit/gateway"],
        json!({"historyAvailable":true,"stateSnapshot":true,"configSnapshot":true,"attachment":actor.attachment.as_ref().unwrap().id})
    );
    // Validate snapshots using the actual ACP v2 SDK, not an invented shape.
    for event in &events[2..4] {
        serde_json::from_value::<agent_client_protocol::v2::schema::UpdateSessionNotification>(
            event["params"].clone(),
        )
        .unwrap();
    }
}

#[test]
fn no_replay_snapshot_retains_running_state_and_current_config_after_eviction() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor.output(state_update("running"));
    let options = json!([{"id":"model","name":"Model","type":"select","currentValue":"new","options":[{"value":"new","name":"New"}]}]);
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"resident","update":{"sessionUpdate":"config_option_update","configOptions":options}}}));
    actor.remember(json!({"payload":"x".repeat(MAX_REPLAY+1)}));
    actor
        .command(resident_claim(&actor, false, 51), &writes)
        .unwrap();
    let owner = actor.attachment.as_ref().unwrap();
    assert_eq!(owner.events.len(), 3);
    assert_eq!(
        owner.events[0].1["params"]["update"]["configOptions"],
        options
    );
    assert_eq!(owner.events[1].1["params"]["update"]["state"], "running");
    assert_eq!(
        owner.events[2].1["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        false
    );
    actor.output(state_update("idle"));
    assert_eq!(
        actor.attachment.as_ref().unwrap().events.back().unwrap().1["params"]["update"]["state"],
        "idle"
    );
}

#[test]
fn replacing_a_controller_withdraws_only_its_explicit_pending_prompt() {
    let mut actor = isolated_actor();
    let (writes, mut received) = mpsc::channel(2);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 60), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    for (id, delivery) in [(1, None), (2, Some("steer"))] {
        actor.command(Request::Send {
            session: "resident".into(),
            attachment: old.clone(),
            message: json!({"jsonrpc":"2.0","id":id,"method":"session/prompt","params":{"sessionId":"resident","delivery":delivery,"prompt":[{"type":"text","text":"work"}]}}),
            charge: None,
        }, &writes).unwrap();
    }
    // Both accepted prompts still occupy the writer when ownership changes.
    actor
        .command(resident_claim(&actor, false, 61), &writes)
        .unwrap();
    assert!(actor.next_withdrawal().is_some());
    let ordinary = received.try_recv().unwrap().message;
    let steer = received.try_recv().unwrap().message;
    actor.flush_withdrawals(&writes);
    assert!(actor.next_withdrawal().is_none());
    let cancel = received.try_recv().unwrap().message;
    assert_eq!(cancel["method"], "$/cancel_request");
    assert_eq!(cancel["params"]["requestId"], steer["id"]);
    assert_ne!(cancel["params"]["requestId"], ordinary["id"]);
    assert!(received.try_recv().is_err());
}

#[test]
fn client_withdrawal_waits_for_writer_capacity_unless_the_prompt_settles() {
    for settles_first in [false, true] {
        let mut actor = isolated_actor();
        let (writes, mut received) = mpsc::channel(1);
        actor.session_result = Some(json!({"configOptions":[]}));
        actor
            .command(resident_claim(&actor, false, 60), &writes)
            .unwrap();
        let attachment = actor.attachment.as_ref().unwrap().id.clone();
        actor.command(Request::Send {
            session: "resident".into(),
            attachment: attachment.clone(),
            message: json!({"jsonrpc":"2.0","id":"held","method":"session/prompt","params":{"sessionId":"resident","delivery":"steer","prompt":[]}}),
            charge: None,
        }, &writes).unwrap();
        assert_eq!(writes.capacity(), 0);
        actor.command(Request::Send {
            session: "resident".into(),
            attachment,
            message: json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"held"}}),
            charge: None,
        }, &writes).unwrap();

        let prompt = received.try_recv().unwrap().message;
        if settles_first {
            actor.output(
                json!({"jsonrpc":"2.0","id":prompt["id"],"result":{"stopReason":"end_turn"}}),
            );
        }
        actor.flush_withdrawals(&writes);
        if !settles_first {
            let cancellation = received.try_recv().unwrap().message;
            assert_eq!(cancellation["method"], "$/cancel_request");
            assert_eq!(cancellation["params"]["requestId"], prompt["id"]);
        }
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(actor.next_withdrawal(), None);
    }
}

#[tokio::test]
async fn stop_uses_one_writer_slot_for_all_pending_withdrawals() {
    use agent_client_protocol::{BoundedChannel, ChannelLimits, TransportFrame};
    use futures_util::StreamExt as _;

    let mut actor = isolated_actor();
    let (writes, mut received) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 60), &writes)
        .unwrap();
    let attachment = actor.attachment.as_ref().unwrap().id.clone();
    let send = |message, charge| Request::Send {
        session: "resident".into(),
        attachment: attachment.clone(),
        message,
        charge,
    };
    let prompt = |id| json!({"jsonrpc":"2.0","id":id,"method":"session/prompt","params":{"sessionId":"resident","delivery":"steer","prompt":[]}});
    let cancel =
        |id| json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":id}});
    let stop = json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"resident"}});
    let mut child_ids = Vec::new();
    for id in 0..128 {
        actor.command(send(prompt(id), None), &writes).unwrap();
        if id < 127 {
            child_ids.push(received.try_recv().unwrap().message["id"].clone());
        }
    }
    // A full pending map must not prevent Stop, which owns no response ID.
    for id in (0..128).rev() {
        actor.command(send(cancel(id), None), &writes).unwrap();
    }
    actor.command(send(cancel(0), None), &writes).unwrap();
    assert!(actor.command(send(stop.clone(), None), &writes).is_err());
    assert!(
        actor
            .pending
            .values()
            .all(|pending| pending.withdrawal_pending)
    );
    child_ids.push(received.try_recv().unwrap().message["id"].clone());

    let (peer, mut channel) = BoundedChannel::duplex(ChannelLimits {
        max_buffered_frames: 1,
        ..ChannelLimits::default()
    })
    .unwrap();
    let stop_frame = || TransportFrame::parse_json(&stop.to_string());
    peer.tx.try_send(stop_frame()).unwrap();
    let charge = Arc::new(channel.rx.next().await.unwrap());
    actor
        .command(send(stop.clone(), Some(charge)), &writes)
        .unwrap();
    assert_eq!(writes.capacity(), 0);
    assert_eq!(actor.next_withdrawal(), None);

    let item = received.try_recv().unwrap();
    assert!(received.try_recv().is_err());
    let mut next = std::pin::pin!(peer.tx.send(stop_frame()));
    assert!(futures_util::poll!(next.as_mut()).is_pending());
    let mut bytes = Vec::new();
    item.write_to(&mut bytes).await.unwrap();
    drop(item);
    assert!(matches!(
        futures_util::poll!(next),
        std::task::Poll::Ready(Ok(()))
    ));
    let messages = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let (last, withdrawals) = messages.split_last().unwrap();
    assert_eq!(last, &stop);
    assert_eq!(withdrawals.len(), child_ids.len());
    for (withdrawal, child_id) in withdrawals.iter().zip(child_ids) {
        assert_eq!(
            withdrawal,
            &json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":child_id}})
        );
    }
}

#[test]
fn overflowing_the_controller_output_withdraws_its_held_prompt() {
    let mut actor = isolated_actor();
    let (writes, mut received) = mpsc::channel(2);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 60), &writes)
        .unwrap();
    let attachment = actor.attachment.as_ref().unwrap().id.clone();
    actor.command(Request::Send {
        session: "resident".into(),
        attachment,
        message: json!({"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"resident","delivery":"queue","prompt":[{"type":"text","text":"work"}]}}),
        charge: None,
    }, &writes).unwrap();
    let prompt = received.try_recv().unwrap().message;
    for _ in 0..=MAX_QUEUE {
        actor.emit(state_update("running"));
    }
    assert!(actor.attachment.is_none());
    actor.flush_withdrawals(&writes);
    let cancel = received.try_recv().unwrap().message;
    assert_eq!(cancel["method"], "$/cancel_request");
    assert_eq!(cancel["params"]["requestId"], prompt["id"]);
}

#[test]
fn failed_resident_snapshot_preserves_owner_and_success_fences_old_generation() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 60), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    // Journal itself is below aggregate limits, but cannot cross HTTP as one frame.
    actor.remember(json!({"payload":"x".repeat(MAX_HTTP_FRAME)}));
    assert!(actor.replay_complete);
    let error = actor
        .command(resident_claim(&actor, true, 61), &writes)
        .unwrap_err();
    assert_eq!(error.2, "replay_unavailable");
    assert_eq!(actor.attachment.as_ref().unwrap().id, old);
    assert_eq!(
        actor.attachment.as_ref().unwrap().events.back().unwrap().1["id"],
        60
    );
    actor.pending.insert(
        9,
        Pending {
            attachment: old.clone(),
            original: json!(99),
            method: "session/prompt".into(),
            explicit_delivery: false,
            withdrawal_pending: false,
            replay: false,
        },
    );
    actor
        .command(resident_claim(&actor, false, 62), &writes)
        .unwrap();
    actor.output(json!({"jsonrpc":"2.0","id":9,"result":{"stopReason":"end_turn"}}));
    let current = actor.attachment.as_ref().unwrap().id.clone();
    assert_ne!(old, current);
    assert_eq!(actor.attachment.as_ref().unwrap().events.len(), 3);
    let error = actor
        .command(
            Request::Detach {
                session: actor.id.clone(),
                attachment: old,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(error.2, "controller_replaced");
    assert_eq!(actor.attachment.as_ref().unwrap().id, current);
}

#[test]
fn automatic_resume_is_conditioned_on_previous_controller_generation() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 70), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    let mut recovery = resident_claim(&actor, false, 72);
    if let Request::Attach {
        startup: Some(message),
        ..
    } = &mut recovery
    {
        message["params"]["_meta"]["kit/gateway"]["previousAttachment"] = old.clone().into();
    }
    // A separate explicit manual claim has replaced the transport being recovered.
    actor
        .command(resident_claim(&actor, false, 71), &writes)
        .unwrap();
    let current = actor.attachment.as_ref().unwrap().id.clone();
    let error = actor.command(recovery, &writes).unwrap_err();
    assert_eq!(error.2, "controller_replaced");
    assert_eq!(actor.attachment.as_ref().unwrap().id, current);
    assert_eq!(
        actor.attachment.as_ref().unwrap().events.back().unwrap().1["id"],
        71
    );
    let mut recovery = resident_claim(&actor, false, 73);
    if let Request::Attach {
        startup: Some(message),
        ..
    } = &mut recovery
    {
        message["params"]["_meta"]["kit/gateway"]["previousAttachment"] = current.clone().into();
    }
    actor.command(recovery, &writes).unwrap();
    assert_ne!(actor.attachment.as_ref().unwrap().id, current);
    assert_eq!(
        actor.attachment.as_ref().unwrap().events.back().unwrap().1["result"]["_meta"]["kit/gateway"]
            ["attachment"],
        actor.attachment.as_ref().unwrap().id
    );
    let newest = actor.attachment.as_ref().unwrap().id.clone();
    actor
        .command(
            Request::Detach {
                session: actor.id.clone(),
                attachment: newest.clone(),
            },
            &writes,
        )
        .unwrap();
    let mut recovery = resident_claim(&actor, false, 74);
    if let Request::Attach {
        startup: Some(message),
        ..
    } = &mut recovery
    {
        message["params"]["_meta"]["kit/gateway"]["previousAttachment"] = newest.into();
    }
    actor.command(recovery, &writes).unwrap();
}

#[test]
fn recovery_sequence_retries_own_unconfirmed_claim_but_not_manual_replacement() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 80), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    let recovery = |actor: &Actor, id| {
        let mut request = resident_claim(actor, false, id);
        if let Request::Attach {
            startup: Some(message),
            ..
        } = &mut request
        {
            message["params"]["_meta"]["kit/gateway"] = json!({"previousAttachment":old,"recoveryId":"random-per-outage","recoveryAttempt":id});
        }
        request
    };
    actor.command(recovery(&actor, 81), &writes).unwrap();
    let unconfirmed = actor.attachment.as_ref().unwrap().id.clone();
    // The previous result was lost; reuse the same outage ID and old confirmed token.
    actor.command(recovery(&actor, 82), &writes).unwrap();
    assert_ne!(actor.attachment.as_ref().unwrap().id, unconfirmed);
    actor
        .command(resident_claim(&actor, false, 83), &writes)
        .unwrap();
    let manual = actor.attachment.as_ref().unwrap().id.clone();
    assert_eq!(
        actor.command(recovery(&actor, 84), &writes).unwrap_err().2,
        "controller_replaced"
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, manual);
    // Invalid recovery capabilities cannot mutate ownership either.
    for metadata in [
        json!({"recoveryId":"orphan"}),
        json!({"previousAttachment":manual,"recoveryId":""}),
        json!({"previousAttachment":manual,"recoveryId":"x".repeat(129)}),
    ] {
        let mut request = resident_claim(&actor, false, 85);
        if let Request::Attach {
            startup: Some(message),
            ..
        } = &mut request
        {
            message["params"]["_meta"]["kit/gateway"] = metadata;
        }
        assert_eq!(actor.command(request, &writes).unwrap_err().2, "protocol");
        assert_eq!(actor.attachment.as_ref().unwrap().id, manual);
    }
}

#[test]
fn stale_config_response_refreshes_snapshot_without_cross_generation_response() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 90), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    actor.pending.insert(
        1,
        Pending {
            attachment: old,
            original: json!(900),
            method: "session/set_config_option".into(),
            explicit_delivery: false,
            withdrawal_pending: false,
            replay: false,
        },
    );
    actor
        .command(resident_claim(&actor, false, 91), &writes)
        .unwrap();
    let options = json!([{"id":"model","name":"Model","type":"select","currentValue":"updated","options":[{"value":"updated","name":"Updated"}]}]);
    actor.output(json!({"jsonrpc":"2.0","id":1,"result":{"configOptions":options}}));
    assert_eq!(actor.attachment.as_ref().unwrap().events.len(), 3);
    actor
        .command(resident_claim(&actor, false, 92), &writes)
        .unwrap();
    assert_eq!(
        actor.attachment.as_ref().unwrap().events[0].1["params"]["update"]["configOptions"],
        options
    );
}

#[test]
fn aggregate_snapshot_overflow_preserves_prior_controller() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 93), &writes)
        .unwrap();
    let old = actor.attachment.as_ref().unwrap().id.clone();
    // Every frame fits, and the journal alone fits, but trailing snapshots do not.
    let frame = json!({"payload":"x".repeat(MAX_HTTP_FRAME / 2 - 100)});
    for _ in 0..16 {
        actor.remember(frame.clone());
    }
    let remaining = MAX_REPLAY - actor.journal_bytes;
    actor.remember(json!({"payload":"x".repeat(remaining - 14)}));
    assert!(actor.replay_complete);
    assert!(actor.journal_bytes <= MAX_REPLAY);
    assert_eq!(
        actor
            .command(resident_claim(&actor, true, 94), &writes)
            .unwrap_err()
            .2,
        "replay_unavailable"
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, old);
}

#[test]
fn recovery_attempt_high_water_mark_fences_delayed_and_duplicate_claims() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 100), &writes)
        .unwrap();
    let original = actor.attachment.as_ref().unwrap().id.clone();
    let recovery = |actor: &Actor, previous: &str, attempt: u64| {
        let mut request = resident_claim(actor, false, 100 + attempt);
        if let Request::Attach {
            startup: Some(message),
            ..
        } = &mut request
        {
            message["params"]["_meta"]["kit/gateway"] = json!({
                "previousAttachment":previous,"recoveryId":"ordered-outage","recoveryAttempt":attempt
            });
        }
        request
    };
    // Attempt 1 was delayed before mailbox admission; attempt 2 commits first.
    let late = recovery(&actor, &original, 1);
    actor
        .command(recovery(&actor, &original, 2), &writes)
        .unwrap();
    let second = actor.attachment.as_ref().unwrap().id.clone();
    let queued = actor.attachment.as_ref().unwrap().events.clone();
    assert_eq!(
        actor.command(late, &writes).unwrap_err().2,
        "stale_recovery"
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, second);
    assert_eq!(actor.attachment.as_ref().unwrap().events, queued);
    // Even the current attachment ID must not bypass duplicate/older fencing.
    for attempt in [1, 2] {
        let error = actor
            .command(recovery(&actor, &second, attempt), &writes)
            .unwrap_err();
        assert_eq!(
            error.data(),
            json!({"reason":"stale_recovery","terminal":true})
        );
        assert_eq!(actor.attachment.as_ref().unwrap().events, queued);
    }
    actor
        .command(recovery(&actor, &original, 3), &writes)
        .unwrap();
    assert_ne!(actor.attachment.as_ref().unwrap().id, second);
    assert_eq!(
        actor.committed_owner.as_ref().unwrap().recovery_attempt,
        Some(3)
    );
    actor
        .command(resident_claim(&actor, false, 104), &writes)
        .unwrap();
    let manual = actor.attachment.as_ref().unwrap().id.clone();
    assert!(
        actor
            .committed_owner
            .as_ref()
            .unwrap()
            .recovery_id
            .is_none()
    );
    assert!(
        actor
            .committed_owner
            .as_ref()
            .unwrap()
            .recovery_attempt
            .is_none()
    );
    assert_eq!(
        actor
            .command(recovery(&actor, &original, 4), &writes)
            .unwrap_err()
            .2,
        "controller_replaced"
    );
    assert_eq!(actor.attachment.as_ref().unwrap().id, manual);
}

#[test]
fn recovery_attempt_metadata_is_paired_positive_and_bounded() {
    let mut actor = isolated_actor();
    let (writes, _receiver) = mpsc::channel(1);
    actor.session_result = Some(json!({"configOptions":[]}));
    actor
        .command(resident_claim(&actor, false, 110), &writes)
        .unwrap();
    let owner = actor.attachment.as_ref().unwrap().id.clone();
    let mut invalid = vec![
        json!({"previousAttachment":owner,"recoveryId":"missing-attempt"}),
        json!({"previousAttachment":owner,"recoveryAttempt":1}),
        json!({"recoveryId":"missing-predecessor","recoveryAttempt":1}),
    ];
    for attempt in [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("1"),
        Value::Null,
        json!(18446744073709551616_f64),
    ] {
        invalid.push(json!({"previousAttachment":owner,"recoveryId":"invalid-attempt","recoveryAttempt":attempt}));
    }
    for metadata in invalid {
        let mut request = resident_claim(&actor, false, 111);
        if let Request::Attach {
            startup: Some(message),
            ..
        } = &mut request
        {
            message["params"]["_meta"]["kit/gateway"] = metadata;
        }
        assert_eq!(actor.command(request, &writes).unwrap_err().2, "protocol");
        assert_eq!(actor.attachment.as_ref().unwrap().id, owner);
        assert!(
            actor
                .committed_owner
                .as_ref()
                .unwrap()
                .recovery_attempt
                .is_none()
        );
    }
}

fn recovery_claim(actor: &Actor, previous: &str, outage: &str, attempt: u64) -> Request {
    let mut request = resident_claim(actor, false, 200 + attempt);
    if let Request::Attach {
        startup: Some(message),
        ..
    } = &mut request
    {
        message["params"]["_meta"]["kit/gateway"] = json!({
            "previousAttachment": previous, "recoveryId": outage, "recoveryAttempt": attempt
        });
    }
    request
}

#[test]
fn detached_owner_fences_replaced_controller_and_preserves_recovery_high_water_mark() {
    for overflow in [false, true] {
        let mut actor = isolated_actor();
        let (writes, _receiver) = mpsc::channel(1);
        actor.session_result = Some(json!({"configOptions":[]}));
        actor
            .command(resident_claim(&actor, false, 200), &writes)
            .unwrap();
        let a = actor.attachment.as_ref().unwrap().id.clone();
        actor
            .command(resident_claim(&actor, false, 201), &writes)
            .unwrap();
        let b = actor.attachment.as_ref().unwrap().id.clone();
        if overflow {
            actor.emit(json!({"payload":"x".repeat(MAX_REPLAY)}));
        } else {
            actor
                .command(
                    Request::Detach {
                        session: actor.id.clone(),
                        attachment: b.clone(),
                    },
                    &writes,
                )
                .unwrap();
        }
        assert!(actor.attachment.is_none());
        assert_eq!(
            actor
                .command(recovery_claim(&actor, &a, "a-outage", 1), &writes)
                .unwrap_err()
                .2,
            "controller_replaced"
        );
        assert!(actor.attachment.is_none());

        // Failed preparation of a manual replacement must not erase B's fence.
        let mut invalid = resident_claim(&actor, false, 202);
        if let Request::Attach {
            startup: Some(message),
            ..
        } = &mut invalid
        {
            message.as_object_mut().unwrap().remove("id");
        }
        assert!(actor.command(invalid, &writes).is_err());
        assert_eq!(actor.committed_owner.as_ref().unwrap().id, b);
        assert_eq!(
            actor
                .command(recovery_claim(&actor, &a, "a-outage", 2), &writes)
                .unwrap_err()
                .2,
            "controller_replaced"
        );
        actor
            .command(recovery_claim(&actor, &b, "b-outage", 2), &writes)
            .unwrap();
        let recovered = actor.attachment.as_ref().unwrap().id.clone();
        actor
            .command(
                Request::Detach {
                    session: actor.id.clone(),
                    attachment: recovered,
                },
                &writes,
            )
            .unwrap();
        for attempt in [1, 2] {
            assert_eq!(
                actor
                    .command(recovery_claim(&actor, &b, "b-outage", attempt), &writes)
                    .unwrap_err()
                    .2,
                "stale_recovery"
            );
            assert!(actor.attachment.is_none());
        }
        // Lost recovery result: original B token is still valid for the same outage.
        actor
            .command(recovery_claim(&actor, &b, "b-outage", 3), &writes)
            .unwrap();
        assert_eq!(
            actor.committed_owner.as_ref().unwrap().recovery_attempt,
            Some(3)
        );
    }
}

#[tokio::test]
async fn cancelled_detach_reply_keeps_committed_generation_fence() {
    let harness = Harness::new().await;
    harness.child().await;
    let a = harness.attach().await;
    harness.handshake(&a).await;
    let b = harness
        .call(json!({"op":"attach","session":"resident","replace":true,"replay":false}))
        .await["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let entry = harness.gateway.sessions.lock().await["resident"].clone();
    let (reply, accepted) = oneshot::channel();
    entry
        .sender
        .send(Envelope {
            request: Request::Detach {
                session: "resident".into(),
                attachment: b.clone(),
            },
            reply,
        })
        .await
        .unwrap();
    drop(accepted);
    // FIFO mailbox order makes cancellation deterministic, without sleeps.
    for (previous, expected) in [(&a, StatusCode::CONFLICT), (&b, StatusCode::OK)] {
        let (status, _) = harness.raw(json!({"op":"attach","session":"resident","replace":true,"replay":false,
            "startup":{"jsonrpc":"2.0","id":205,"method":"session/resume","params":{"sessionId":"resident","_meta":{"kit/gateway":{"previousAttachment":previous,"recoveryId":"cancelled-detach","recoveryAttempt":1}}}}
        })).await;
        assert_eq!(status, expected);
    }
}

#[test]
fn resident_startup_omitted_or_empty_mcp_retains_overlay() {
    for via_attach in [false, true] {
        for method in ["session/new", "session/resume"] {
            for servers in [None, Some(json!([]))] {
                let mut actor = isolated_actor();
                actor.session_result = Some(json!({"sessionId":"resident","configOptions":[]}));
                actor.output(state_update("running"));
                let (writes, mut receiver) = mpsc::channel(4);
                let mut startup = json!({"jsonrpc":"2.0","id":71,"method":method,"params":{"sessionId":"resident"}});
                if let Some(servers) = &servers {
                    startup["params"]["mcpServers"] = servers.clone();
                }
                let attached = actor
                    .command(
                        Request::Attach {
                            session: actor.id.clone(),
                            replace: true,
                            replay: false,
                            startup: if via_attach {
                                Some(startup.clone())
                            } else {
                                None
                            },
                        },
                        &writes,
                    )
                    .unwrap();
                if !via_attach {
                    actor
                        .command(
                            Request::Send {
                                session: actor.id.clone(),
                                attachment: attached["attachment"].as_str().unwrap().into(),
                                message: startup,
                                charge: None,
                            },
                            &writes,
                        )
                        .unwrap();
                }
                // No child request means the resident overlay is left untouched.
                assert!(actor.pending.is_empty());
                assert!(receiver.try_recv().is_err());
                let attachment = actor.attachment.as_ref().unwrap();
                assert!(attachment.live);
                let response = &attachment.events.back().unwrap().1;
                assert_eq!(response["id"], 71);
                assert_eq!(response["result"]["sessionId"], "resident");
                assert!(
                    attachment
                        .events
                        .iter()
                        .any(|(_, message, _)| message["params"]["update"]["state"]
                            == actor.state["state"])
                );
            }
        }
    }
}

#[test]
fn initial_startup_preserves_mcp_servers() {
    for restore in [false, true] {
        let mut actor = isolated_actor();
        actor.restore = restore;
        let (writes, mut receiver) = mpsc::channel(4);
        let attached = actor
            .command(
                Request::Attach {
                    session: actor.id.clone(),
                    replace: false,
                    replay: false,
                    startup: None,
                },
                &writes,
            )
            .unwrap();
        let servers =
            json!([{"name":"remote","type":"http","url":"https://example.com/mcp","headers":[]}]);
        actor.command(Request::Send {
        session: actor.id.clone(),
        attachment: attached["attachment"].as_str().unwrap().into(),
        message: json!({"jsonrpc":"2.0","id":74,"method":"session/new","params":{"mcpServers":servers}}),
        charge: None,
    }, &writes).unwrap();
        let startup = receiver.try_recv().unwrap().message;
        assert_eq!(
            startup["method"],
            if restore {
                "session/resume"
            } else {
                "session/new"
            }
        );
        assert_eq!(startup["params"]["mcpServers"], servers);
    }
}

#[test]
fn resident_nonempty_mcp_rejected_without_replacing_controller() {
    for via_attach in [false, true] {
        for method in ["session/new", "session/resume"] {
            let mut actor = isolated_actor();
            actor.session_result = Some(json!({"sessionId":"resident","configOptions":[]}));
            let (writes, mut receiver) = mpsc::channel(4);
            actor
                .command(
                    if via_attach {
                        resident_claim(&actor, false, 75)
                    } else {
                        Request::Attach {
                            session: actor.id.clone(),
                            replace: true,
                            replay: false,
                            startup: None,
                        }
                    },
                    &writes,
                )
                .unwrap();
            let owner = actor.attachment.as_ref().unwrap().id.clone();
            let events = actor.attachment.as_ref().unwrap().events.clone();
            let startup = json!({"jsonrpc":"2.0","id":76,"method":method,"params":{
                "sessionId":"resident",
                "mcpServers":[{"name":"remote","type":"http","url":"https://example.com/mcp","headers":[]}]
            }});
            let request = if via_attach {
                Request::Attach {
                    session: actor.id.clone(),
                    replace: true,
                    replay: false,
                    startup: Some(startup),
                }
            } else {
                Request::Send {
                    session: actor.id.clone(),
                    attachment: owner.clone(),
                    message: startup,
                    charge: None,
                }
            };
            let error = actor.command(request, &writes).unwrap_err();
            assert_eq!(error.0, StatusCode::CONFLICT);
            assert!(error.1.contains("_kit/session/update_mcp"));
            let attachment = actor.attachment.as_ref().unwrap();
            assert_eq!(attachment.id, owner);
            assert_eq!(attachment.live, via_attach);
            assert_eq!(attachment.events, events);
            assert_eq!(actor.committed_owner.as_ref().unwrap().id, owner);
            assert!(actor.pending.is_empty());
            assert!(receiver.try_recv().is_err());
        }
    }
}

#[test]
fn direct_mcp_update_keeps_owner_and_returns_extension_response() {
    let mut actor = isolated_actor();
    actor.session_result = Some(json!({"sessionId":"resident","configOptions":[]}));
    let (writes, mut receiver) = mpsc::channel(4);
    let attached = actor
        .command(resident_claim(&actor, false, 80), &writes)
        .unwrap();
    let owner = attached["attachment"].as_str().unwrap().to_owned();
    for (id, session) in [
        (81, Value::Null),
        (82, json!("wrong")),
        (83, json!("resident")),
        (84, json!("resident")),
    ] {
        let result = actor.command(Request::Send {
            session: actor.id.clone(), attachment: owner.clone(), charge: None,
            message: json!({"jsonrpc":"2.0","id":id,"method":"_kit/session/update_mcp","params":{"sessionId":session,"mcpServers":[]}}),
        }, &writes);
        if id < 83 {
            assert!(result.is_err());
            assert!(receiver.try_recv().is_err());
        } else {
            result.unwrap();
            let update = receiver.try_recv().unwrap().message;
            assert_eq!(update["method"], "_kit/session/update_mcp");
            assert_eq!(update["params"]["mcpServers"], json!([]));
            let response = if id == 83 {
                json!({"jsonrpc":"2.0","id":update["id"],"error":{"code":-32602,"message":"invalid MCP configuration"}})
            } else {
                json!({"jsonrpc":"2.0","id":update["id"],"result":{}})
            };
            actor.output(response);
            let attachment = actor.attachment.as_ref().unwrap();
            assert_eq!(attachment.id, owner);
            assert!(attachment.live);
            let response = &attachment.events.back().unwrap().1;
            assert_eq!(response["id"], id);
            if id == 83 {
                assert_eq!(response["error"]["code"], -32602);
            } else {
                assert_eq!(response["result"], json!({}));
            }
            assert_eq!(
                actor.session_result.as_ref().unwrap()["sessionId"],
                "resident"
            );
        }
    }
}

#[tokio::test]
async fn close_cleans_child_before_response_and_reclaims_actor() {
    let harness = Harness::new().await;
    let cleaned = harness._directory.path().join("cleaned");
    let source = r#"
import sys,json
pending=None
for line in sys.stdin:
 req=json.loads(line)
 if req['method']=='session/prompt':
  pending=req
  continue
 if req['method']=='session/close' and pending:
  print(json.dumps({'jsonrpc':'2.0','id':pending['id'],'result':{'stopReason':'cancelled'}}),flush=True)
 print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{}}),flush=True)
open(sys.argv[1],'w').write('cleaned')
"#;
    harness
        .child_source(
            "resident",
            source,
            &[cleaned.to_string_lossy().into_owned()],
        )
        .await;
    let attachment = harness.attach().await;
    harness.handshake(&attachment).await;
    harness.send(&attachment, json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"resident"}})).await;
    harness.send(&attachment, json!({"jsonrpc":"2.0","id":4,"method":"session/close","params":{"sessionId":"resident"}})).await;
    let events = harness
        .events(&attachment, |events| events.iter().any(|e| e["id"] == 4))
        .await;
    assert!(
        events
            .iter()
            .any(|e| e["id"] == 3 && e["result"]["stopReason"] == "cancelled")
    );
    assert_eq!(std::fs::read_to_string(cleaned).unwrap(), "cleaned");
    let (status, _) = harness.raw(json!({"op":"send","session":"resident","attachment":attachment,"message":{"id":5,"method":"session/prompt","params":{}}})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let mut entry = harness.gateway.sessions.lock().await["resident"].clone();
    harness
        .call(json!({"op":"detach","session":"resident","attachment":attachment}))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), entry.stopped.changed())
            .await
            .unwrap()
            .is_err()
    );
    harness.gateway.reclaim_exited().await;
    assert!(
        !harness
            .gateway
            .sessions
            .lock()
            .await
            .contains_key("resident")
    );
}

#[tokio::test]
async fn withdrawal_racing_close_keeps_another_session_connected() {
    use agent_client_protocol::{ConnectTo, TransportFrame};
    use futures_util::StreamExt as _;
    use tokio::io::AsyncWriteExt as _;

    let harness = Harness::new().await;
    harness.child().await;
    let closing = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    harness.child_source("closing", r#"
import sys,json,socket
held=None
def result(req,value):
 print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':value}),flush=True)
for line in sys.stdin:
 req=json.loads(line); method=req['method']
 if method=='initialize': result(req,{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}})
 elif method in ('session/new','session/resume'): result(req,{'sessionId':'closing','configOptions':[]})
 elif method=='session/prompt': held=req
 elif method=='session/close':
  assert held is not None
  with socket.create_connection(('127.0.0.1',int(sys.argv[1]))) as gate:
   assert gate.recv(1)==b'G'
  result(held,{'stopReason':'cancelled'})
  result(req,{})
 else: raise AssertionError(method)
"#, &[closing.local_addr().unwrap().port().to_string()]).await;

    let http = reqwest::Client::builder()
        .default_headers(reqwest::header::HeaderMap::from_iter([(
            reqwest::header::AUTHORIZATION,
            "Bearer boundary-secret".parse().unwrap(),
        )]))
        .build()
        .unwrap();
    let transport =
        agent_client_protocol_http::HttpClient::from_http_client(&harness.url, http).unwrap();
    let (mut channel, drive) = transport.into_channel_and_future();
    let transport = tokio::spawn(drive.unwrap());
    let send = |message| {
        channel
            .tx
            .unbounded_send(TransportFrame::Single(
                serde_json::from_value(message).unwrap(),
            ))
            .unwrap()
    };
    let mut responses = Vec::new();
    let mut receive = async |id: u64| {
        while !responses.iter().any(|message: &Value| message["id"] == id) {
            let frame = channel
                .rx
                .next()
                .await
                .expect("SDK transport closed before response");
            let TransportFrame::Single(message) = frame else {
                panic!("unexpected frame")
            };
            responses.push(serde_json::to_value(message).unwrap());
        }
        let message = responses
            .iter()
            .find(|message| message["id"] == id)
            .unwrap();
        assert!(message.get("result").is_some(), "{message}");
        message["result"].clone()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        send(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"close-race","version":"1"},"capabilities":{}}}));
        receive(1).await;
        for (id, session) in [(2, "closing"), (3, "resident")] {
            send(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":session,"cwd":harness.gateway.roots[0]}}));
            receive(id).await;
        }
        send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"closing","delivery":"steer","prompt":[]}}));
        send(json!({"jsonrpc":"2.0","id":5,"method":"session/close","params":{"sessionId":"closing"}}));
        let (mut gate, _) = closing.accept().await.unwrap();
        send(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":4}}));
        send(json!({"jsonrpc":"2.0","id":6,"method":"kit/session/status","params":{"sessionId":"resident"}}));
        receive(6).await;
        gate.write_all(b"G").await.unwrap();
        assert_eq!(receive(4).await["stopReason"], "cancelled");
        receive(5).await;
        send(json!({"jsonrpc":"2.0","id":7,"method":"kit/session/status","params":{"sessionId":"resident"}}));
        receive(7).await;
    }).await.unwrap();
    transport.abort();
}

#[tokio::test]
async fn failed_close_reports_error_without_reopening_partially_closed_child() {
    let harness = Harness::new().await;
    let source = r#"
import sys,json
for line in sys.stdin:
 req=json.loads(line)
 response={'jsonrpc':'2.0','id':req['id']}
 if req['method']=='session/close': response['error']={'code':-32603,'message':'close failed'}
 else: response['result']={}
 print(json.dumps(response),flush=True)
"#;
    harness.child_source("resident", source, &[]).await;
    let attachment = harness.attach().await;
    harness.handshake(&attachment).await;
    harness.send(&attachment, json!({"jsonrpc":"2.0","id":3,"method":"session/close","params":{"sessionId":"resident"}})).await;
    let events = harness
        .events(&attachment, |events| events.iter().any(|e| e["id"] == 3))
        .await;
    assert!(
        events
            .iter()
            .any(|e| e["id"] == 3 && e.get("error").is_some())
    );
    let (status, _) = harness.raw(json!({"op":"send","session":"resident","attachment":attachment,"message":{"id":4,"method":"session/prompt","params":{}}})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    harness
        .call(json!({"op":"detach","session":"resident","attachment":attachment}))
        .await;
}

#[tokio::test]
async fn closing_child_keeps_polling_responsive_until_cleanup_finishes() {
    for shutdown in [false, true] {
        let harness = Harness::new().await;
        let ready = harness._directory.path().join("ready");
        let release = harness._directory.path().join("release");
        let source = r#"
import sys,json,os,time
for line in sys.stdin:
 req=json.loads(line)
 print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{}}),flush=True)
open(sys.argv[1],'w').close()
while not os.path.exists(sys.argv[2]): time.sleep(.01)
"#;
        harness
            .child_source(
                "resident",
                source,
                &[
                    ready.to_string_lossy().into_owned(),
                    release.to_string_lossy().into_owned(),
                ],
            )
            .await;
        let attachment = harness.attach().await;
        harness.handshake(&attachment).await;
        harness.send(&attachment, json!({"jsonrpc":"2.0","id":3,"method":"session/close","params":{"sessionId":"resident"}})).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let polled = tokio::time::timeout(
            Duration::from_secs(5),
            harness
                .call(json!({"op":"poll","session":"resident","attachment":attachment,"cursor":0})),
        )
        .await
        .unwrap();
        assert_eq!(polled["events"], json!([]));
        assert_eq!(polled["closed"], false);
        let mut entry = harness.gateway.sessions.lock().await["resident"].clone();
        if shutdown {
            let (reply, acknowledged) = oneshot::channel();
            entry
                .sender
                .send(Envelope {
                    request: Request::Shutdown,
                    reply,
                })
                .await
                .unwrap();
            acknowledged.await.unwrap().unwrap();
        }
        std::fs::write(release, "release").unwrap();
        if shutdown {
            assert!(
                tokio::time::timeout(Duration::from_secs(5), entry.stopped.changed())
                    .await
                    .unwrap()
                    .is_err()
            );
        } else {
            harness
                .events(&attachment, |events| events.iter().any(|e| e["id"] == 3))
                .await;
            harness
                .call(json!({"op":"detach","session":"resident","attachment":attachment}))
                .await;
        }
    }
}

#[test]
fn polling_backlog_does_not_retrigger_activity_watch() {
    let (writes, _child_writes) = mpsc::channel(4);
    let mut actor = isolated_actor();
    let mut activity = actor.activity.subscribe();
    let attached = actor
        .command(
            Request::Attach {
                session: actor.id.clone(),
                replace: false,
                replay: false,
                startup: None,
            },
            &writes,
        )
        .unwrap();
    let attachment = attached["attachment"].as_str().unwrap().to_owned();
    for i in 0..130 {
        actor.emit(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"i": i}}));
    }
    let _ = activity.borrow_and_update();
    let polled = actor
        .command(
            Request::Poll {
                session: actor.id.clone(),
                attachment,
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(polled["events"].as_array().unwrap().len(), 128);
    assert!(
        !activity.has_changed().unwrap(),
        "poll itself must not bump activity so teardown suppression cannot busy-loop"
    );
}

#[tokio::test]
async fn restore_checks_coalesce_concurrent_lookups_and_clean_up_on_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let session_id = crate::session::new_id();
    let opened = crate::session::open(
        &root,
        &session_id,
        false,
        false,
        vec![agentkit_core::Item::text(
            agentkit_core::ItemKind::User,
            "hello",
        )],
    )
    .unwrap();
    drop(opened);

    let checks = Arc::new(RestoreChecks::default());
    // Hold all permits so concurrent callers queue on the same coalesced entry.
    let held = Arc::clone(&checks.permits)
        .acquire_many_owned(MAX_CONCURRENT_RESTORE_CHECKS as u32)
        .await
        .unwrap();

    let c1 = Arc::clone(&checks);
    let r1 = root.clone();
    let s1 = session_id.clone();
    let first = tokio::spawn(async move { c1.belongs_to_workspace(r1, s1).await });

    let c2 = Arc::clone(&checks);
    let r2 = root.clone();
    let s2 = session_id.clone();
    let second = tokio::spawn(async move { c2.belongs_to_workspace(r2, s2).await });

    // Wait until the single coalesced entry is registered.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if checks.in_flight.lock().unwrap().len() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(checks.in_flight.lock().unwrap().len(), 1);

    drop(held);
    assert!(first.await.unwrap().unwrap());
    assert!(second.await.unwrap().unwrap());

    // Entry cleans up once the coalesced task drops its guard.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if checks.in_flight.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Cancelled caller queued behind exhausted permits must also leave the map empty.
    let held = Arc::clone(&checks.permits)
        .acquire_many_owned(MAX_CONCURRENT_RESTORE_CHECKS as u32)
        .await
        .unwrap();
    let c3 = Arc::clone(&checks);
    let r3 = root.clone();
    let s3 = session_id.clone();
    let cancelled = tokio::spawn(async move { c3.belongs_to_workspace(r3, s3).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if checks.in_flight.lock().unwrap().len() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    cancelled.abort();
    let _ = cancelled.await;
    drop(held);
    // An immediate retry racing the exiting zero-waiter worker must succeed
    // rather than joining a sender that exits without publishing a result.
    assert!(
        checks
            .belongs_to_workspace(root.clone(), session_id.clone())
            .await
            .unwrap()
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if checks.in_flight.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn gateway_journal_and_attachment_share_arc_payloads_across_live_and_replay() {
    let (activity_tx, _activity) = watch::channel(0u64);
    let mut actor = Actor {
        id: "shared-sess".into(),
        root: PathBuf::from("/tmp/shared"),
        restore: false,
        closed: false,
        attachment: Some(Attachment {
            id: "att-1".into(),
            touched: Instant::now(),
            next: 0,
            events: VecDeque::new(),
            bytes: 0,
            live: true,
        }),
        committed_owner: None,
        serial: 0,
        pending: HashMap::new(),
        initialized: None,
        session_result: Some(json!({"sessionId": "shared-sess", "configOptions": []})),
        session_info: None,
        state: json!({"sessionUpdate": "state_update", "state": "running"}),
        journal: VecDeque::new(),
        journal_bytes: 0,
        replay_complete: true,
        activity: activity_tx,
    };
    let notif = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "shared-sess",
            "update": {"sessionUpdate": "agent_message", "id": "m1", "content": []}
        }
    });
    let bytes = json_byte_len(&notif);
    assert!(actor.output_sized(notif.clone(), bytes).is_none());
    assert_eq!(actor.journal.len(), 1);
    let att_events = &actor.attachment.as_ref().unwrap().events;
    assert_eq!(att_events.len(), 1);
    assert!(
        Arc::ptr_eq(&actor.journal[0].0, &att_events[0].1),
        "live fan-out should share one Arc<Value> between journal and attachment"
    );

    let replayed = actor
        .startup_messages(
            json!({"sessionId": "shared-sess", "configOptions": []}),
            json!(9),
            true,
            "att-2",
        )
        .unwrap();
    assert!(
        Arc::ptr_eq(&actor.journal[0].0, &replayed[0].0),
        "replay startup should share journal Arc<Value> entries without deep cloning"
    );
    assert_eq!(*replayed[0].0, notif);
}

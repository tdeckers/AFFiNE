#![cfg(not(target_family = "wasm"))]

#[path = "live_http_contract.rs"]
mod live_http_contract;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use affine_client::{
    EditorDocMode, HostKind, MemoryHostBridge, SqliteWorkspaceStore, WorkspaceSession, WsHandle,
    auth::{AuthCoordinator, ConnectionAuth},
    remote::{
        AuthorizedBlobSource, BlobPort, DocumentPeer, PeerInput, PeerTransportAction, PushUpdate,
        RemoteError, RemoteFuture,
    },
};
use affine_compat_v027::{
    CompatV027Adapter,
    api_client::ApiHttpMethod,
    http::{
        CredentialsMode, HttpClient, NativeClient, NativePlatform, RawHttpRequest, RawHttpResponse,
        RawHttpTransport,
    },
    peer::{LegacyDocumentPeer, SyncProtocol},
};
use affine_store::{
    AccountScope, DocAddress, DocRoute, IdConverter, LocalSeq, PeerSyncEvent, PushIntent,
    SpaceKind, WorkspaceResource,
    blob::compute_blob_key,
    sqlite::{Sha256HmacCipher, SqliteDocStorage, naive_utc_to_millis},
    workspace_db::{PageIdSource, WorkspaceDb, WorkspaceRootDoc},
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use blocksuite_playground_doc::{
    schema::{BlockSpec, ParagraphType},
    session::PageDocSession,
};
use serde_json::{Value, json};

const WS: &str = "workspace";
const OTHER_WS: &str = "other-workspace";
const SERVER: &str = "fixture";
const PROTOCOLS: [(SyncProtocol, u8); 2] = [(SyncProtocol::V1, 1), (SyncProtocol::V2, 2)];
const ENGINE_OPEN: &str =
    r#"0{"sid":"engine","upgrades":[],"pingInterval":25000,"pingTimeout":20000}"#;
const SOCKET_OPEN: &str = r#"40{"sid":"socket"}"#;

fn scope(user: &str) -> AccountScope {
    AccountScope {
        origin: "https://sync.example.com".parse().unwrap(),
        user_id: user.into(),
    }
}

fn address(workspace: &str, resource: WorkspaceResource) -> DocAddress {
    DocAddress {
        scope: scope("alice"),
        route: DocRoute::Workspace {
            id: workspace.into(),
            resource,
        },
    }
}

fn page(workspace: &str, id: &str) -> DocAddress {
    address(workspace, WorkspaceResource::Page(id.into()))
}

fn peer(workspace: &str, protocol: SyncProtocol) -> LegacyDocumentPeer {
    LegacyDocumentPeer::with_protocol(
        scope("alice"),
        SpaceKind::Workspace(workspace.into()),
        IdConverter::new(workspace),
        protocol,
    )
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(test: &str, version: u8) -> Self {
        let path = std::env::temp_dir().join(format!(
            "affine-cross-device-{}-{test}-{version}",
            std::process::id()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    async fn store(&self) -> SqliteWorkspaceStore {
        SqliteWorkspaceStore::open(&self.0, "native", SERVER, WS)
            .await
            .unwrap()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Server {
    spaces: BTreeMap<&'static str, SqliteDocStorage>,
    version: u8,
    denied: Option<&'static str>,
    batches: Vec<Vec<String>>,
    loads: Vec<String>,
    now: i64,
}

impl Server {
    async fn new(version: u8) -> Self {
        let spaces = BTreeMap::from([
            (WS, SqliteDocStorage::new(":memory:")),
            (OTHER_WS, SqliteDocStorage::new(":memory:")),
        ]);
        for storage in spaces.values() {
            storage.connect().await.unwrap();
        }
        Self {
            spaces,
            version,
            denied: None,
            batches: Vec::new(),
            loads: Vec::new(),
            now: 10_000,
        }
    }

    async fn reply(&mut self, frame: &str) -> Option<String> {
        let frame = frame.strip_prefix("42")?;
        let (ack, body) = frame.split_at(frame.find('[').unwrap());
        let request: Value = serde_json::from_str(body).unwrap();
        let body = &request[1];
        let event = request[0].as_str().unwrap();
        self.now += 1;
        let denied = self.denied.is_some_and(|ws| {
            body["spaceId"] == ws
                || body["spaces"]
                    .as_array()
                    .is_some_and(|entries| entries.iter().any(|entry| entry["spaceId"] == ws))
        });
        let response = if denied {
            json!({"error":{"status":403,"code":"ACCESS_DENIED","name":"ACCESS_DENIED","message":"Access denied"}})
        } else {
            match event {
                "space:join-batch" => {
                    assert_eq!(body["protocolVersion"], self.version);
                    let entries = body["spaces"].as_array().unwrap();
                    assert!(entries.len() <= 100);
                    let ids: Vec<_> = entries
                        .iter()
                        .filter_map(|entry| entry["docId"].as_str().map(str::to_owned))
                        .collect();
                    if !ids.is_empty() {
                        self.batches.push(ids);
                    }
                    json!({"data":{"clientId":"fixture","protocolVersion":self.version,"success":true}})
                }
                "space:leave-batch" => json!({"data":{"success":true}}),
                "space:load-doc" => {
                    let id = body["docId"].as_str().unwrap();
                    self.loads.push(id.into());
                    let db = &self.spaces[body["spaceId"].as_str().unwrap()];
                    let state = body["stateVector"]
                        .as_str()
                        .map(|state| BASE64.decode(state).unwrap());
                    if let Some(diff) = db.get_doc_diff(id, state.as_deref()).await.unwrap() {
                        json!({"data":{"missing":BASE64.encode(diff.missing),"state":BASE64.encode(diff.state),"timestamp":naive_utc_to_millis(diff.timestamp)}})
                    } else {
                        json!({"error":{"status":404,"code":"DOC_NOT_FOUND","name":"DOC_NOT_FOUND","message":"Document absent"}})
                    }
                }
                "space:load-doc-timestamps" => {
                    let db = &self.spaces[body["spaceId"].as_str().unwrap()];
                    let clocks: BTreeMap<_, _> = db
                        .get_doc_clocks(None)
                        .await
                        .unwrap()
                        .into_iter()
                        .map(|row| (row.doc_id, naive_utc_to_millis(row.timestamp)))
                        .collect();
                    json!({"data":clocks})
                }
                "space:push-doc-update" => {
                    let db = &self.spaces[body["spaceId"].as_str().unwrap()];
                    let id = body["docId"].as_str().unwrap();
                    let bytes = BASE64.decode(body["update"].as_str().unwrap()).unwrap();
                    db.push_update(id, bytes, self.now).await.unwrap();
                    json!({"data":{"accepted":true,"timestamp":self.now}})
                }
                _ => panic!("Unexpected socket event {event}"),
            }
        };
        Some(format!("43{ack}[{response}]"))
    }

    async fn drain_peer(&mut self, peer: &mut LegacyDocumentPeer) -> Vec<PeerSyncEvent> {
        while let Some(action) = peer.next_transport_action() {
            if let PeerTransportAction::SendText(frame) = action
                && let Some(reply) = self.reply(&frame).await
            {
                peer.on_input(PeerInput::Text(&reply), self.now).unwrap();
            }
        }
        peer.drain_events()
    }

    async fn connect_peer(&mut self, peer: &mut LegacyDocumentPeer) -> Vec<PeerSyncEvent> {
        for input in [
            PeerInput::Connect(ConnectionAuth::Browser),
            PeerInput::Opened,
            PeerInput::Text(ENGINE_OPEN),
            PeerInput::Text(SOCKET_OPEN),
        ] {
            peer.on_input(input, self.now).unwrap();
        }
        self.drain_peer(peer).await
    }
}

async fn native_session(
    store: &SqliteWorkspaceStore,
    protocol: SyncProtocol,
    client: u64,
    user: &str,
) -> WorkspaceSession {
    let account = scope(user);
    let mut session = store
        .load_workspace_session(
            user,
            client,
            HostKind::Native,
            SERVER,
            account.origin.as_str(),
            1_000,
        )
        .await
        .unwrap();
    session
        .bind_document_peer(Box::new(LegacyDocumentPeer::with_protocol(
            account,
            SpaceKind::Workspace(WS.into()),
            IdConverter::new(WS),
            protocol,
        )))
        .unwrap();
    session
}

struct NativeLink {
    transport: MemoryHostBridge,
    url: String,
    consumed: usize,
}

impl NativeLink {
    fn new() -> Self {
        Self {
            transport: MemoryHostBridge::new(HostKind::Native, "native"),
            url: "wss://sync.example.com/socket.io/".into(),
            consumed: 0,
        }
    }

    async fn connect(&mut self, session: &mut WorkspaceSession, server: &mut Server) {
        session
            .connect_sync(&mut self.transport, &self.url, server.now)
            .unwrap();
        session
            .on_ws_open(&mut self.transport, &self.url, server.now)
            .unwrap();
        for frame in [ENGINE_OPEN, SOCKET_OPEN] {
            session
                .on_ws_text(&mut self.transport, &self.url, frame, server.now)
                .unwrap();
        }
        assert!(
            self.drain(session, server)
                .await
                .iter()
                .any(|event| matches!(event, PeerSyncEvent::Ready))
        );
    }

    async fn drain(
        &mut self,
        session: &mut WorkspaceSession,
        server: &mut Server,
    ) -> Vec<PeerSyncEvent> {
        let mut events = Vec::new();
        for _ in 0..100 {
            events.extend(
                session
                    .on_tick(&mut self.transport, &self.url, server.now)
                    .unwrap(),
            );
            let frames: Vec<_> = (0..16)
                .filter_map(|id| self.transport.ws_sent(WsHandle(id)))
                .flatten()
                .skip(self.consumed)
                .cloned()
                .collect();
            if frames.is_empty() {
                return events;
            }
            self.consumed += frames.len();
            for frame in frames {
                if let Some(reply) = server.reply(&frame).await {
                    events.extend(
                        session
                            .on_ws_text(&mut self.transport, &self.url, &reply, server.now)
                            .unwrap(),
                    );
                }
            }
        }
        panic!("Socket requests did not settle");
    }
}

fn add_edit(id: &str, client: u64, baseline: &[u8], edit: &str) -> (Vec<u8>, Vec<u8>) {
    let mut editor = PageDocSession::new(id, client).unwrap();
    editor.apply_remote_update_v1(baseline).unwrap();
    let vector = editor.encode_state_vector_v1().unwrap();
    editor
        .add_block(
            edit,
            BlockSpec::Paragraph {
                text: edit.into(),
                paragraph_type: ParagraphType::Text,
            },
            Some("note-1"),
            None,
            1_100,
        )
        .unwrap();
    (
        editor.encode_update_v1().unwrap(),
        editor.encode_diff_v1(&vector).unwrap(),
    )
}

#[tokio::test]
async fn offline_web_and_sqlite_edits_merge_after_reopen_with_contiguous_receipts() {
    for (protocol, version) in PROTOCOLS {
        let dir = TestDir::new("offline", version);
        let mut server = Server::new(version).await;
        let store = dir.store().await;
        let mut native = native_session(&store, protocol, 101, "alice").await;
        let (summary, pending) = native
            .create_document(
                "Shared page",
                EditorDocMode::Page,
                Some("create-page"),
                1_001,
            )
            .unwrap();
        let id = summary.id.as_str();
        store
            .persist_pending_updates(&pending, None, 1_001)
            .await
            .unwrap();
        let baseline = native.doc_update_v1(id).unwrap();
        let root = native
            .directory()
            .lock_directory()
            .db()
            .root()
            .encode_update_v1()
            .unwrap();
        server.spaces[WS]
            .push_update(WS, root, 1_001)
            .await
            .unwrap();
        let mut link = NativeLink::new();
        link.connect(&mut native, &mut server).await;
        link.drain(&mut native, &mut server).await;
        store
            .flush_session_mutations(&mut native, None, server.now)
            .await
            .unwrap();
        let account = scope("alice");
        let prefix = store
            .storage()
            .get_contiguous_seq_watermark(&account, id)
            .await
            .unwrap()
            .unwrap()
            .contiguous_acked_seq
            .unwrap();

        // Persist each device's offline edit with the other device absent.
        native
            .on_ws_error(&mut link.transport, &link.url, "Offline", server.now)
            .unwrap();
        let (_, native_delta) = add_edit(id, 102, &baseline, "native-offline");
        assert!(
            native
                .merge_local_doc_update(id, &native_delta, server.now + 1)
                .unwrap()
        );
        store
            .flush_session_mutations(&mut native, None, server.now + 1)
            .await
            .unwrap();
        let offline = store
            .storage()
            .get_contiguous_seq_watermark(&account, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(offline.contiguous_acked_seq, Some(prefix));
        assert_eq!(
            offline.pending_commits.keys().copied().collect::<Vec<_>>(),
            [prefix + 1]
        );
        drop(native);
        store.close().await;
        let (_, web_delta) = add_edit(id, 103, &baseline, "web-offline");
        let mut indexed_db = BTreeMap::from([(id, web_delta)]);

        let mut web = peer(WS, protocol);
        server.connect_peer(&mut web).await;
        web.push(
            PushUpdate {
                address: page(WS, id),
                update_v1: indexed_db[id].clone(),
                seq: LocalSeq(1),
                intent: PushIntent::Update,
            },
            server.now,
        )
        .unwrap();
        let events = server.drain_peer(&mut web).await;
        assert!(events.iter().any(|event| matches!(event, PeerSyncEvent::Committed { receipt, .. } if receipt.seq == LocalSeq(1))));
        assert!(indexed_db.remove(id).is_some());

        let store = dir.store().await;
        let mut native = native_session(&store, protocol, 104, "alice").await;
        assert!(native.has_pending_push(id));
        let mut link = NativeLink::new();
        link.connect(&mut native, &mut server).await;
        let _ = store
            .open_or_hydrate_document(&mut native, id, server.now)
            .await;
        link.drain(&mut native, &mut server).await;
        store
            .flush_session_mutations(&mut native, None, server.now)
            .await
            .unwrap();
        let settled = store
            .storage()
            .get_contiguous_seq_watermark(&account, id)
            .await
            .unwrap()
            .unwrap();
        // The reconcile push takes the next sequence and covers the saved offline edit.
        assert_eq!(settled.contiguous_acked_seq, Some(prefix + 2));
        assert!(settled.pending_commits.is_empty());
        assert!(!native.has_pending_push(id));
        let snapshot = native.doc_snapshot(id).unwrap();
        assert!(snapshot.block("native-offline").is_some());
        assert!(snapshot.block("web-offline").is_some());

        web.load(page(WS, id), server.now).unwrap();
        let events = server.drain_peer(&mut web).await;
        let update = events
            .into_iter()
            .find_map(|event| match event {
                PeerSyncEvent::Loaded { diff, .. } => Some(diff.update_v1),
                _ => None,
            })
            .unwrap();
        let mut web_page = PageDocSession::new(id, 105).unwrap();
        web_page.apply_remote_update_v1(&update).unwrap();
        let snapshot = web_page.read_page_snapshot().unwrap();
        assert!(snapshot.block("native-offline").is_some());
        assert!(snapshot.block("web-offline").is_some());
        let root = server.spaces[WS]
            .get_doc_readonly(WS)
            .await
            .unwrap()
            .unwrap();
        let root = WorkspaceRootDoc::from_update_v1(WS, 106, &root.bin).unwrap();
        let pages = root.list_pages().unwrap();
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, id);
        store.close().await;
    }
}

#[tokio::test]
async fn thousand_page_inventory_loads_on_demand_and_subscribes_in_ten_batches() {
    for (protocol, version) in PROTOCOLS {
        let dir = TestDir::new("inventory", version);
        let mut server = Server::new(version).await;
        let store = dir.store().await;
        let mut root = WorkspaceRootDoc::new(WS, 201);
        root.initialize_meta().unwrap();
        let ids: Vec<_> = (0..1000).map(|index| format!("page-{index:04}")).collect();
        for id in &ids {
            root.create_page(PageIdSource::Explicit(id), id, 1_000)
                .unwrap();
        }
        let root_update = root.encode_update_v1().unwrap();
        server.spaces[WS]
            .push_update(WS, &root_update, 1_001)
            .await
            .unwrap();
        store
            .storage()
            .push_update(WS, root_update, 1_001)
            .await
            .unwrap();
        let mut native = native_session(&store, protocol, 202, "alice").await;
        assert_eq!(native.loaded_doc_count(), 0);
        assert_eq!(
            native
                .directory()
                .lock_directory()
                .db()
                .root()
                .list_pages()
                .unwrap()
                .len(),
            1000
        );

        let mut web = peer(WS, protocol);
        server.connect_peer(&mut web).await;
        assert!(server.loads.is_empty());
        let first_page_batch = server.batches.len();
        let addresses: Vec<_> = ids.iter().map(|id| page(WS, id)).collect();
        web.subscribe(&addresses, server.now).unwrap();
        let events = server.drain_peer(&mut web).await;
        let joined: Vec<_> = events
            .into_iter()
            .filter_map(|event| match event {
                PeerSyncEvent::Subscribed { addresses } => Some(addresses),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(joined.len(), ids.len());
        let joined_ids: BTreeSet<_> = joined
            .iter()
            .map(|address| address.workspace_storage_key(&scope("alice"), WS).unwrap())
            .collect();
        assert_eq!(joined_ids, ids.iter().cloned().collect());
        assert_eq!(
            server.batches[first_page_batch..]
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![100; 10]
        );
        assert!(server.loads.is_empty());

        let mut template = PageDocSession::new("template", 203).unwrap();
        template
            .add_block(
                "root",
                BlockSpec::Page {
                    title: "Page body".into(),
                },
                None,
                None,
                1_002,
            )
            .unwrap();
        let update = template.encode_update_v1().unwrap();
        for id in &ids {
            server.spaces[WS]
                .push_update(id, &update, 1_002)
                .await
                .unwrap();
        }
        let mut native_link = NativeLink::new();
        native_link.connect(&mut native, &mut server).await;
        assert!(server.loads.iter().all(|id| !id.starts_with("page-")));
        assert_eq!(native.loaded_doc_count(), 0);
        let last = ids.last().unwrap();
        let result = store
            .open_or_hydrate_document(&mut native, last, server.now)
            .await;
        assert!(
            matches!(result, Err(affine_client::ClientError::DocumentLoading(id)) if &id == last)
        );
        native_link.drain(&mut native, &mut server).await;
        assert!(native.doc_snapshot(last).unwrap().block("root").is_some());
        assert_eq!(native.loaded_doc_count(), 1);
        assert_eq!(
            server
                .loads
                .iter()
                .filter(|id| id.starts_with("page-"))
                .collect::<Vec<_>>(),
            [last]
        );
        store.close().await;
    }
}

#[derive(Clone, Default)]
struct BlobTransport(Arc<Mutex<BTreeMap<(String, String), Vec<u8>>>>);

impl RawHttpTransport for BlobTransport {
    fn send(&mut self, request: RawHttpRequest) -> RemoteFuture<'_, RawHttpResponse> {
        Box::pin(async move {
            let url = url::Url::parse(&request.url).unwrap();
            let mut blobs = self.0.lock().unwrap();
            let (status, body) = match request.method {
                ApiHttpMethod::Post => {
                    assert_eq!(url.path(), "/graphql");
                    assert_eq!(request.credentials_mode, CredentialsMode::SameOrigin);
                    let content_type = request
                        .headers
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
                        .unwrap();
                    let boundary = content_type.1.split("boundary=").nth(1).unwrap();
                    let body = request.body.unwrap();
                    let delimiter = format!("\r\n--{boundary}");
                    let positions: Vec<_> = body
                        .windows(delimiter.len())
                        .enumerate()
                        .filter_map(|(at, bytes)| (bytes == delimiter.as_bytes()).then_some(at))
                        .collect();
                    let operations = &body[..positions[0]];
                    let separator = |part: &[u8]| {
                        part.windows(4)
                            .position(|bytes| bytes == b"\r\n\r\n")
                            .unwrap()
                            + 4
                    };
                    let operations: Value =
                        serde_json::from_slice(&operations[separator(operations)..]).unwrap();
                    assert_eq!(operations["operationName"], "setBlob");
                    let workspace = operations["variables"]["workspaceId"].as_str().unwrap();
                    let file_part = &body[positions[1] + delimiter.len()..positions[2]];
                    let bytes = file_part[separator(file_part)..].to_vec();
                    let key = compute_blob_key(&bytes);
                    blobs.insert((workspace.into(), key.clone()), bytes);
                    (
                        200,
                        serde_json::to_vec(&json!({"data":{"setBlob":key}})).unwrap(),
                    )
                }
                ApiHttpMethod::Get => {
                    assert_eq!(request.credentials_mode, CredentialsMode::Omit);
                    assert!(
                        request
                            .headers
                            .iter()
                            .any(|(name, value)| name.eq_ignore_ascii_case("authorization")
                                && value == "Bearer native-fixture")
                    );
                    let parts: Vec<_> = url.path_segments().unwrap().collect();
                    let key = (parts[2].into(), parts.last().unwrap().to_string());
                    blobs
                        .get(&key)
                        .map_or((404, Vec::new()), |bytes| (200, bytes.clone()))
                }
                method => panic!("Unexpected HTTP method {method:?}"),
            };
            Ok(RawHttpResponse {
                status,
                body,
                headers: Vec::new(),
            })
        })
    }
}

const PNG: [u8; 70] = [
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 6, 0,
    0, 0, 31, 21, 196, 137, 0, 0, 0, 13, 73, 68, 65, 84, 120, 156, 99, 16, 49, 10, 248, 15, 0, 2,
    138, 1, 150, 109, 220, 0, 128, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];

#[tokio::test]
async fn web_uploads_png_and_pdf_and_native_verifies_original_bytes() {
    let transport = BlobTransport::default();
    let account = scope("alice");
    let mut web = CompatV027Adapter::new(
        transport.clone(),
        HttpClient::Web {
            origin: account.origin.clone(),
        },
        1_000,
    );
    web.bind_cookie(Some(account.clone()));
    let mut native = CompatV027Adapter::new(
        transport,
        HttpClient::Native(NativeClient {
            installation_id: "fixture".into(),
            platform: NativePlatform::Ios,
            device_name: None,
        }),
        1_000,
    );
    native.bind_bearer(Some((account.clone(), "native-fixture".into())));
    for (mime, bytes) in [
        ("image/png", PNG.as_slice()),
        (
            "application/pdf",
            b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n".as_slice(),
        ),
    ] {
        let key = compute_blob_key(bytes);
        let receipt = web
            .upload(&account, WS, &key, mime, bytes.to_vec())
            .await
            .unwrap();
        assert_eq!(receipt.key, key);
        let download = native
            .download(&AuthorizedBlobSource::Current(page(WS, "page")), &key)
            .await
            .unwrap();
        assert_eq!(download, bytes);
        assert_eq!(compute_blob_key(&download), key);
        assert!(
            native
                .get_blob(&AuthorizedBlobSource::Current(page(OTHER_WS, "page")), &key)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn web_and_native_share_favorites_only_in_the_same_workspace() {
    for (protocol, version) in PROTOCOLS {
        let dir = TestDir::new("favorites", version);
        let mut server = Server::new(version).await;
        let store = dir.store().await;
        let mut native = native_session(&store, protocol, 301, "alice").await;
        assert!(
            native
                .set_doc_favorite("shared-page-id", true, 1_001)
                .unwrap()
        );
        store
            .flush_session_mutations(&mut native, None, 1_002)
            .await
            .unwrap();
        let mut link = NativeLink::new();
        link.connect(&mut native, &mut server).await;
        link.drain(&mut native, &mut server).await;
        let wire_id = format!("userdata$alice${WS}$favorite");
        assert!(
            server.spaces[WS]
                .get_doc_readonly(&wire_id)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            server.spaces[OTHER_WS]
                .get_doc_readonly(&wire_id)
                .await
                .unwrap()
                .is_none()
        );

        let mut web = peer(WS, protocol);
        server.connect_peer(&mut web).await;
        let favorite = address(WS, WorkspaceResource::UserFavorite);
        web.load(favorite.clone(), server.now).unwrap();
        let events = server.drain_peer(&mut web).await;
        let update = events
            .into_iter()
            .find_map(|event| match event {
                PeerSyncEvent::Loaded { address, diff, .. } if address == favorite => {
                    Some(diff.update_v1)
                }
                _ => None,
            })
            .unwrap();
        let mut web_db = WorkspaceDb::new(WS, "alice", 302);
        web_db.merge_remote_favorites(&update).unwrap();
        let favorites = web_db.favorites();
        assert_eq!(favorites.len(), 1);
        assert_eq!(favorites[0].target.id, "shared-page-id");
        let mut other = peer(OTHER_WS, protocol);
        server.connect_peer(&mut other).await;
        assert_eq!(
            other.load(favorite, server.now),
            Err(RemoteError::PermissionRevoked)
        );
        other
            .load(
                address(OTHER_WS, WorkspaceResource::UserFavorite),
                server.now,
            )
            .unwrap();
        assert!(
            server
                .drain_peer(&mut other)
                .await
                .iter()
                .any(|event| matches!(event, PeerSyncEvent::Missing { .. }))
        );
        store.close().await;
    }
}

#[tokio::test]
async fn revoked_member_updates_stay_sealed_across_reopen_until_access_is_restored() {
    for (protocol, version) in PROTOCOLS {
        let mut server = Server::new(version).await;
        let dir = TestDir::new("revoked", version);
        let store = dir.store().await;
        let alice = scope("alice");
        let bob = scope("bob");
        let mut native = native_session(&store, protocol, 401, "alice").await;
        let (summary, pending) = native
            .create_document(
                "Offline draft",
                EditorDocMode::Page,
                Some("private-draft"),
                1_001,
            )
            .unwrap();
        let id = summary.id.as_str();
        store
            .persist_pending_updates(&pending, None, 1_001)
            .await
            .unwrap();
        store
            .flush_session_mutations(&mut native, None, 1_002)
            .await
            .unwrap();

        server.denied = Some(WS);
        let mut member = peer(WS, protocol);
        let revoked = server.connect_peer(&mut member).await;
        assert!(
            revoked
                .iter()
                .any(|event| matches!(event, PeerSyncEvent::PermissionRevoked { address: None }))
        );
        let mut auth = AuthCoordinator::new();
        auth.on_permission_revoked(&alice, Some(WS));
        assert_eq!(
            auth.workspace_access(&alice, WS),
            affine_client::AccountAccess::Sealed
        );
        assert_ne!(
            auth.workspace_access(&alice, OTHER_WS),
            affine_client::AccountAccess::Sealed
        );
        let cipher = Sha256HmacCipher::new([7; 32]);
        let sealed = store
            .quarantine_revoked_session_updates(&mut native, &cipher, [5; 24], 1_003)
            .await
            .unwrap();
        assert!(sealed.quarantined_doc_ids.iter().any(|doc| doc == id));
        drop(native);
        store.close().await;

        let store = dir.store().await;
        assert_eq!(
            store
                .storage()
                .list_quarantined_docs_for_scope(&alice)
                .await
                .unwrap()
                .len(),
            sealed.quarantined_doc_ids.len()
        );
        assert!(
            store
                .storage()
                .list_quarantined_docs_for_scope(&bob)
                .await
                .unwrap()
                .is_empty()
        );
        for (client, user) in [(402, "alice"), (403, "bob")] {
            let mut reopened = native_session(&store, protocol, client, user).await;
            assert!(!reopened.has_pending_push(id), "{user}");
            assert!(
                store
                    .open_or_hydrate_document(&mut reopened, id, 1_004)
                    .await
                    .is_err(),
                "{user}"
            );
            assert!(reopened.doc_snapshot(id).is_none(), "{user}");
        }
        let wrong_account = store
            .restore_quarantined_session_updates(&bob, &cipher, 1_005)
            .await
            .unwrap();
        assert!(wrong_account.restored_doc_ids.is_empty());
        server.denied = None;
        let mut member = peer(WS, protocol);
        assert!(
            server
                .connect_peer(&mut member)
                .await
                .iter()
                .any(|event| matches!(event, PeerSyncEvent::Ready))
        );
        auth.restore_access(&alice, Some(WS));
        let restored = store
            .restore_quarantined_session_updates(&alice, &cipher, 1_006)
            .await
            .unwrap();
        assert_eq!(restored.restored_doc_ids, sealed.quarantined_doc_ids);
        let mut reopened = native_session(&store, protocol, 404, "alice").await;
        store
            .open_or_hydrate_document(&mut reopened, id, 1_007)
            .await
            .unwrap();
        assert!(reopened.doc_snapshot(id).is_some());
        store.close().await;
    }
}

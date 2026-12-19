import CryptoKit
import Darwin
import Foundation

struct ACPLaunchOptions {
    let root: String
    let sessionID: String
    let resume: Bool
    let provider: String?
    let model: String?
    let reasoningEffort: String?
    var additionalDirectories: [String] = []
    var force = false
}

struct ACPSessionInfo: Equatable {
    let sessionID: String
    let title: String?
    let updatedAt: Date?
    var isSubagent = false
}

struct PromptAudioAttachment {
    let file: Attachment
    let fingerprint: SHA256.Digest
}

struct PromptReceipt {
    let messageId: String
    let audio: [PromptAudioAttachment]
}

final class ACPClient {
    typealias Dictionary = [String: Any]
    static let protocolVersion = 2
    private static let activeTurnCancelGrace: TimeInterval = 1
    private static let closeRequestTimeout: TimeInterval = 2
    private static let terminationGrace: TimeInterval = 1
    private static let inheritedPipeDrainTimeout: TimeInterval = 2

    struct LaunchOverride {
        let executable: URL
        var prefixArguments: [String] = []
        var environment: [String: String] = [:]
    }

    let childSessions = DesktopChildSessions()
    var onChildUpdate: (() -> Void)?
    var onUpdate: ((DesktopUpdate) -> Void)?
    var onRuntimeEvent: ((Dictionary) -> Void)?
    var onDiagnostic: ((String) -> Void)?
    var onExit: ((Int32) -> Void)?

    private struct Pending {
        let method: String
        let completion: (Result<Dictionary, Error>) -> Void
        let timeout: DispatchWorkItem
    }

    private let queue = DispatchQueue(label: "dev.kit.desktop.acp-transport", qos: .userInitiated)
    private let inputPipe = Pipe()
    private let outputPipe = Pipe()
    private let errorPipe = Pipe()
    private let launchOverride: LaunchOverride?
    private let requestTimeout: TimeInterval
    private let promptTimeout: TimeInterval
    private var stdoutParser = JSONLineParser()
    private var stderrParser = JSONLineParser(maximumLineBytes: 1024 * 1024)
    private var nextID = 1
    private var pending: [Int: Pending] = [:]
    private var sessionID: String?
    private var closing = false
    private var exited = false
    private var processPID: pid_t?
    private var processGroup: pid_t?
    private var exitSource: DispatchSourceProcess?
    private var exitStatus: Int32?
    private var stdoutClosed = false
    private var stderrClosed = false
    private var sessionMessages = DesktopSessionMessages()
    private var pendingChunk: DesktopUpdate?
    private var closeCompletions: [() -> Void] = []
    private var chunkFlush: DispatchWorkItem?
    private var supportsAdditionalDirectories = false
    private var promptCapabilities: ACPPromptCapabilities?
    private(set) var supportsSteering = false

    init(launchOverride: LaunchOverride? = nil, requestTimeout: TimeInterval = 30, promptTimeout: TimeInterval = 6 * 60 * 60) {
        self.launchOverride = launchOverride
        self.requestTimeout = requestTimeout
        self.promptTimeout = promptTimeout
    }

    func start(options: ACPLaunchOptions, loading: Bool, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        queue.async { self.startLocked(options: options, loading: loading, completion: completion) }
    }

    func listSessions(root: String, completion: @escaping (Result<[ACPSessionInfo], Error>) -> Void) {
        queue.async { self.startListingLocked(root: root, completion: completion) }
    }

    func replacement() -> ACPClient {
        ACPClient(launchOverride: launchOverride, requestTimeout: requestTimeout, promptTimeout: promptTimeout)
    }

    func prompt(
        text: String, attachments: [Attachment], delivery: ACPPromptDelivery? = nil,
        onSent: ((Int) -> Void)? = nil, completion: @escaping (Result<PromptReceipt, Error>) -> Void
    ) {
        queue.async {
            guard let sessionID = self.sessionID else {
                DispatchQueue.main.async { completion(.failure(ACPClientError.protocolError("ACP session is not ready"))) }
                return
            }
            do {
                let (blocks, audio) = try self.promptBlocks(text: text, attachments: attachments)
                let request = ACPPromptRequest(sessionId: sessionID, prompt: blocks, delivery: delivery)
                self.requestLocked(method: "session/prompt", params: try Self.dictionary(request),
                                   timeout: self.promptTimeout, onSent: onSent) { result in
                    completion(result.flatMap { payload in
                        do {
                            let response = try Self.decode(ACPPromptResponse.self, from: payload)
                            return .success(PromptReceipt(messageId: response.messageId, audio: audio))
                        } catch {
                            return .failure(ACPClientError.protocolError("Malformed session/prompt response: " + error.localizedDescription))
                        }
                    })
                }
            } catch { DispatchQueue.main.async { completion(.failure(error)) } }
        }
    }

    func withdrawPrompt(requestID: Int) {
        queue.async {
            guard self.pending[requestID]?.method == "session/prompt" else { return }
            // Leave the request pending until the agent confirms cancellation or insertion.
            self.notifyLocked(method: "$/cancel_request", params: ["requestId": requestID])
        }
    }

    func setConfig(id: String, value: ACPSessionConfigValue, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        queue.async {
            guard let sessionID = self.sessionID else { return }
            do {
                let request = ACPSetSessionConfigOptionRequest(sessionId: sessionID, configId: id, value: value)
                self.requestLocked(method: "session/set_config_option", params: try Self.dictionary(request), completion: completion)
            } catch { self.complete(completion, with: .failure(error)) }
        }
    }

    func steerSubagent(id: String, generation: UInt64, prompt: String,
                       completion: @escaping (Result<Dictionary, Error>) -> Void) {
        subagentRequest(method: "kit/subagent/steer", id: id, generation: generation,
                        fields: ["prompt": prompt], completion: completion)
    }

    private func subagentRequest(method: String, id: String, generation: UInt64, fields: Dictionary,
                                 completion: @escaping (Result<Dictionary, Error>) -> Void) {
        queue.async {
            guard let sessionID = self.sessionID, !self.closing, !self.exited else {
                self.complete(completion, with: .failure(ACPClientError.protocolError("ACP session is not ready")))
                return
            }
            var params = fields
            params["session_id"] = sessionID
            params["id"] = id
            params["generation"] = generation
            self.requestLocked(method: method, params: params, completion: completion)
        }
    }

    func detachCompose(callID: String, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        privateRequest(method: "kit/compose/detach", callID: callID, completion: completion)
    }

    func cancelBackground(callID: String, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        privateRequest(method: "kit/background/cancel", callID: callID, completion: completion)
    }

    func cancel() {
        queue.async {
            guard let sessionID = self.sessionID else { return }
            self.notifyLocked(method: "session/cancel", params: ["sessionId": sessionID])
        }
    }

    func close(activeTurn: Bool, completion: (() -> Void)? = nil) {
        queue.async {
            if self.exited { if let completion { DispatchQueue.main.async(execute: completion) }; return }
            if let completion { self.closeCompletions.append(completion) }
            if self.processPID == nil {
                self.exited = true
                let completions = self.closeCompletions
                self.closeCompletions.removeAll()
                DispatchQueue.main.async { for completion in completions { completion() } }
                return
            }
            guard !self.closing else { return }
            self.closing = true
            if activeTurn, let sessionID = self.sessionID {
                self.notifyLocked(method: "session/cancel", params: ["sessionId": sessionID])
                self.queue.asyncAfter(deadline: .now() + Self.activeTurnCancelGrace) { self.closeSessionLocked() }
            } else { self.closeSessionLocked() }
        }
    }

    private func startLocked(options: ACPLaunchOptions, loading: Bool, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        do {
            let launch = try launchOverride ?? Self.resolveLaunch()
            try launchLocked(
                executable: launch.executable.path,
                arguments: Self.commandArguments(prefix: launch.prefixArguments, options: options),
                environmentOverrides: launch.environment,
                root: options.root
            )
        } catch {
            exited = true
        sessionMessages = DesktopSessionMessages()
        DispatchQueue.main.async { self.childSessions.reset(); self.onChildUpdate?() }
            complete(completion, with: .failure(error))
            return
        }

        initializeLocked { result in
            switch result {
            case .failure(let error):
                self.close(activeTurn: false)
                self.complete(completion, with: .failure(error))
            case .success:
                let method = loading ? "session/resume" : "session/new"
                if loading { self.sessionID = options.sessionID }
                self.queue.async {
                    do {
                        guard options.additionalDirectories.isEmpty || self.supportsAdditionalDirectories else {
                            throw ACPClientError.protocolError("This Kit helper does not support additional project directories.")
                        }
                        let params: Dictionary
                        if loading {
                            params = try Self.dictionary(ACPResumeSessionRequest(
                                sessionId: options.sessionID, cwd: options.root, additionalDirectories: options.additionalDirectories, replayFrom: ACPReplayFrom()
                            ))
                        } else {
                            params = try Self.dictionary(ACPNewSessionRequest(cwd: options.root, additionalDirectories: options.additionalDirectories))
                        }
                        self.requestLocked(method: method, params: params) { result in
                            self.queue.async {
                                if case .success(let payload) = result { self.sessionID = payload["sessionId"] as? String ?? options.sessionID }
                                else { self.closeSessionLocked() }
                                self.complete(completion, with: result)
                            }
                        }
                    } catch {
                        self.closeSessionLocked()
                        self.complete(completion, with: .failure(error))
                    }
                }
            }
        }
    }

    private func startListingLocked(root: String, completion: @escaping (Result<[ACPSessionInfo], Error>) -> Void) {
        do {
            let launch = try launchOverride ?? Self.resolveLaunch()
            try launchLocked(
                executable: launch.executable.path,
                arguments: Self.catalogCommandArguments(prefix: launch.prefixArguments, root: root),
                environmentOverrides: launch.environment,
                root: root
            )
        } catch {
            DispatchQueue.main.async { completion(.failure(error)) }
            return
        }
        initializeLocked { result in
            switch result {
            case .failure(let error):
                self.close(activeTurn: false) { completion(.failure(error)) }
            case .success:
                self.queue.async {
                    self.listSessionPageLocked(
                        root: root, cursor: nil, seenCursors: [], sessions: [], completion: completion
                    )
                }
            }
        }
    }

    private func listSessionPageLocked(
        root: String, cursor: String?, seenCursors: Set<String>, sessions: [ACPSessionInfo],
        completion: @escaping (Result<[ACPSessionInfo], Error>) -> Void
    ) {
        let params: Dictionary
        do { params = try Self.dictionary(ACPListSessionsRequest(cwd: root, cursor: cursor)) }
        catch { finishListing(.failure(error), completion: completion); return }
        requestLocked(method: "session/list", params: params) { result in
            self.queue.async {
                switch result {
                case .failure(let error): self.finishListing(.failure(error), completion: completion)
                case .success(let payload):
                    do {
                        let page = try Self.parseSessionPage(payload)
                        var all = sessions
                        var known = Set(all.map(\.sessionID))
                        for session in page.sessions where known.insert(session.sessionID).inserted {
                            all.append(session)
                        }
                        guard let next = page.nextCursor, !next.isEmpty else {
                            self.finishListing(.success(all), completion: completion)
                            return
                        }
                        guard !seenCursors.contains(next) else {
                            throw ACPClientError.protocolError("ACP session/list repeated cursor \(next)")
                        }
                        self.listSessionPageLocked(
                            root: root, cursor: next, seenCursors: seenCursors.union([next]),
                            sessions: all, completion: completion
                        )
                    } catch { self.finishListing(.failure(error), completion: completion) }
                }
            }
        }
    }

    private func finishListing(
        _ result: Result<[ACPSessionInfo], Error>,
        completion: @escaping (Result<[ACPSessionInfo], Error>) -> Void
    ) {
        close(activeTurn: false) { completion(result) }
    }

    static func parseSessionPage(_ payload: Dictionary) throws -> (sessions: [ACPSessionInfo], nextCursor: String?) {
        guard let raw = payload["sessions"] as? [Dictionary] else {
            throw ACPClientError.protocolError("ACP session/list response omitted sessions")
        }
        let sessions = try raw.map { item -> ACPSessionInfo in
            guard let sessionID = item["sessionId"] as? String, !sessionID.isEmpty else {
                throw ACPClientError.protocolError("ACP session/list returned an invalid sessionId")
            }
            let updatedAt = (item["updatedAt"] as? String).flatMap(Self.parseTimestamp)
            let isSubagent = (item["_meta"] as? Dictionary)?["dev.kit.subagent"] as? Bool ?? false
            return ACPSessionInfo(
                sessionID: sessionID, title: item["title"] as? String,
                updatedAt: updatedAt, isSubagent: isSubagent
            )
        }
        return (sessions, payload["nextCursor"] as? String)
    }

    private static func parseTimestamp(_ value: String) -> Date? {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return formatter.date(from: value) ?? ISO8601DateFormatter().date(from: value)
    }

    private func initializeLocked(completion: @escaping (Result<Dictionary, Error>) -> Void) {
        do {
            let request = ACPInitializeRequest(
                protocolVersion: Self.protocolVersion,
                info: ACPImplementation(name: "kit-desktop", title: "Kit Desktop", version: Self.clientVersion),
                capabilities: ACPClientCapabilities(auth: nil, elicitation: nil)
            )
            requestLocked(method: "initialize", params: try Self.dictionary(request)) { result in
                switch result {
                case .failure: completion(result)
                case .success(let payload):
                    do {
                        let response = try Self.decode(ACPInitializeResponse.self, from: payload)
                        guard response.protocolVersion == Self.protocolVersion else {
                            throw ACPClientError.protocolError("Kit negotiated a non-v2 ACP connection")
                        }
                        self.supportsAdditionalDirectories = response.capabilities?.session?.additionalDirectories != nil
                        self.promptCapabilities = response.capabilities?.session?.prompt
                        self.supportsSteering = self.promptCapabilities?.delivery?.steer != nil
                        completion(result)
                    } catch {
                        completion(.failure(ACPClientError.protocolError("Malformed ACP v2 initialize response: " + error.localizedDescription)))
                    }
                }
            }
        } catch { completion(.failure(error)) }
    }

    private func launchLocked(
        executable: String, arguments: [String], environmentOverrides: [String: String], root: String
    ) throws {
        var environment = ShellPreferences.environment(
            inheriting: ProcessInfo.processInfo.environment
        )
        for (key, value) in environmentOverrides { environment[key] = value }
        installReaders()
        let pid = try spawn(executable: executable, arguments: arguments, environment: environment, workingDirectory: root)
        processPID = pid
        processGroup = pid
        let source = DispatchSource.makeProcessSource(identifier: pid, eventMask: .exit, queue: queue)
        source.setEventHandler { [weak self] in self?.reapProcessLocked(pid) }
        exitSource = source
        source.resume()
    }

    private static var clientVersion: String {
        Bundle.main.object(forInfoDictionaryKey: "CFBundleShortVersionString") as? String ?? "development"
    }

    static func commandArguments(prefix: [String] = [], options: ACPLaunchOptions) -> [String] {
        var arguments = prefix + ["serve", "--stdio-protocol-version", "2", "--root", options.root]
        if let model = options.model { arguments += ["--model", model] }
        if let provider = options.provider { arguments += ["--provider", provider] }
        if let effort = options.reasoningEffort { arguments += ["--reasoning-effort", effort] }
        arguments += ["--session-id", options.sessionID]
        if options.resume { arguments.append("--resume") }
        if options.resume && options.force { arguments.append("--force") }
        return arguments
    }

    static func catalogCommandArguments(prefix: [String] = [], root: String) -> [String] {
        prefix + ["serve", "--stdio-protocol-version", "2", "--root", root]
    }

    private var isProcessRunning: Bool { processPID != nil && exitStatus == nil && !exited }

    private func installReaders() {
        outputPipe.fileHandleForReading.readabilityHandler = { [weak self] handle in
            let data = handle.availableData
            if data.isEmpty { handle.readabilityHandler = nil }
            self?.queue.async {
                guard let self else { return }
                if data.isEmpty { self.stdoutEOFLocked() } else { self.consumeStdoutLocked(data) }
            }
        }
        errorPipe.fileHandleForReading.readabilityHandler = { [weak self] handle in
            let data = handle.availableData
            if data.isEmpty { handle.readabilityHandler = nil }
            self?.queue.async {
                guard let self else { return }
                if data.isEmpty { self.stderrEOFLocked() } else { self.consumeStderrLocked(data) }
            }
        }
    }

    private func consumeStdoutLocked(_ data: Data) {
        do {
            for line in try stdoutParser.append(data) {
                for message in try RPCEnvelope.parseMany(line) { handleLocked(message) }
            }
        } catch { failTransportLocked(error) }
    }

    private func consumeStderrLocked(_ data: Data) {
        do {
            for line in try stderrParser.append(data) { emitStderrLineLocked(line) }
        } catch { DispatchQueue.main.async { self.onDiagnostic?(error.localizedDescription) } }
    }

    private func emitStderrLineLocked(_ data: Data) {
        guard let line = String(data: data, encoding: .utf8) else { return }
        let capped = String(line.prefix(4096))
        DispatchQueue.main.async { self.onDiagnostic?(capped) }
    }

    /// Roster observations Kit attaches to a subagent association, most
    /// authoritative first: lifecycle, then the subtree a removal takes with it.
    static func runtimeEvents(root: String, session: String, update: Dictionary) -> [Dictionary] {
        guard let id = update["sessionId"] as? String, let meta = update["_meta"] as? Dictionary else { return [] }
        var events: [Dictionary] = []
        if let runtime = meta["kit/subagent/runtime"] as? Dictionary,
           let lifecycle = runtime["lifecycle"] as? Dictionary, let status = lifecycle["status"] as? String {
            var event: Dictionary = [
                "event": "subagent_state_changed", "id": id, "status": status,
                "name": update["title"] as? String ?? id, "task": update["description"] as? String ?? "",
            ]
            if session != root { event["parent_id"] = session }
            for (key, source) in [("outcome", "outcome"), ("generation", "generation")] { event[key] = lifecycle[source] }
            for (key, source) in [
                ("harness", "harness"), ("model", "model"), ("created_at_unix_ms", "createdAtUnixMs"),
                ("generation_started_at_unix_ms", "generationStartedAtUnixMs"),
                ("generation_finished_at_unix_ms", "generationFinishedAtUnixMs"),
            ] { event[key] = runtime[source] }
            events.append(event)
            if status == "removed" { events.append(["event": "subagent_descendants_removed", "ancestor_id": id]) }
        }
        if var usage = meta["kit/subagent/usage"] as? Dictionary {
            usage["event"] = "subagent_usage"
            usage["id"] = id
            events.append(usage)
        }
        return events
    }

    static func compactionEvent(_ update: Dictionary) -> Dictionary? {
        guard update["sessionUpdate"] as? String == "compaction_update", let status = update["status"] as? String else { return nil }
        if status == "in_progress" { return ["event": "compaction_started"] }
        return ["event": "compaction_finished", "ok": status == "completed"]
    }

    private func handleLocked(_ message: RPCEnvelope) {
        if let method = message.method {
            if method == "session/update", let params = message.params, let update = params["update"] as? Dictionary {
                guard let routed = params["sessionId"] as? String, let root = sessionID else { return }
                if routed != root || update["sessionUpdate"] as? String == "subagent_update" {
                    DispatchQueue.main.async {
                        guard self.childSessions.receive(root: root, session: routed, update: update) else { return }
                        self.onChildUpdate?()
                        guard update["sessionUpdate"] as? String == "subagent_update" else { return }
                        for event in Self.runtimeEvents(root: root, session: routed, update: update) {
                            self.onRuntimeEvent?(event)
                        }
                    }
                    return
                }
                if let event = Self.compactionEvent(update) {
                    DispatchQueue.main.async { self.onRuntimeEvent?(event) }
                    return
                }
                do {
                    let data = try JSONSerialization.data(withJSONObject: update)
                    if ["session_message", "session_message_chunk"].contains(update["sessionUpdate"] as? String ?? ""),
                       data.count > 64 * 1024 { return }
                    let wire = try JSONDecoder().decode(JSONValue.self, from: data)
                    let decoded: DesktopUpdate
                    if let message = sessionMessages.apply(wire, session: routed) { decoded = .sessionMessage(message) }
                    else { decoded = try DesktopUpdate(wire: wire) }
                    if case .unknown(let kind) = decoded {
                        DispatchQueue.main.async { self.onDiagnostic?("Ignored unsupported desktop update: \(kind)") }
                    } else { enqueueUpdateLocked(decoded) }
                } catch {
                    DispatchQueue.main.async { self.onDiagnostic?("Ignored malformed desktop update: \(error.localizedDescription)") }
                }
            } else if method == "session/request_permission", let id = message.id {
                // Desktop has no permission UI yet; cancellation is deterministic and safe.
                do {
                    sendLocked([
                        "jsonrpc": "2.0", "id": id.jsonValue,
                        "result": try Self.dictionary(ACPRequestPermissionResponse()),
                    ])
                } catch { failTransportLocked(error) }
            } else if method == "$/cancel_request" || method == "$/cancelRequest" {
                // A cancellation notification may race the response above.
            } else if method == "kit/turn/state", let params = message.params {
                if let routed = (params["sessionId"] ?? params["session_id"]) as? String, routed != sessionID { return }
                flushChunkLocked()
                let turn = (params["turn_id"] as? NSNumber)?.intValue ?? -1
                emitUpdateLocked(.turnState(DesktopTurnState(turnId: turn, active: params["active"] as? Bool ?? false, error: params["error"] as? String)))
            } else if let id = message.id {
                sendLocked(["jsonrpc": "2.0", "id": id.jsonValue, "error": ["code": -32601, "message": "Client method not supported"]])
            }
            return
        }
        if case .integer(let id) = message.id, let request = pending.removeValue(forKey: id) {
            flushChunkLocked()
            request.timeout.cancel()
            if request.method == "session/new", let routed = message.result?["sessionId"] as? String { sessionID = routed }
            if let error = message.error { complete(request.completion, with: .failure(ACPClientError.remote(error.code, error.message))) }
            else { complete(request.completion, with: .success(message.result ?? [:])) }
        }
    }

    private func enqueueUpdateLocked(_ update: DesktopUpdate) {
        if let key = update.coalescingKey, let text = update.textChunk {
            if let pendingChunk, pendingChunk.coalescingKey == key, let previous = pendingChunk.textChunk {
                self.pendingChunk = pendingChunk.replacingText(previous + text)
            } else {
                flushChunkLocked()
                pendingChunk = update
            }
            if chunkFlush == nil {
                let item = DispatchWorkItem { [weak self] in self?.flushChunkLocked() }
                chunkFlush = item
                queue.asyncAfter(deadline: .now() + 0.033, execute: item)
            }
        } else {
            flushChunkLocked()
            emitUpdateLocked(update)
        }
    }

    private func flushChunkLocked() {
        chunkFlush?.cancel(); chunkFlush = nil
        guard let update = pendingChunk else { return }
        pendingChunk = nil
        emitUpdateLocked(update)
    }

    private func emitUpdateLocked(_ update: DesktopUpdate) {
        let limited = update.limited()
        DispatchQueue.main.async { self.onUpdate?(limited) }
    }

    static func capLargeFields(_ update: Dictionary) -> Dictionary {
        var result = update
        for key in ["rawInput", "rawOutput", "content"] {
            guard let value = result[key], JSONSerialization.isValidJSONObject(value), let data = try? JSONSerialization.data(withJSONObject: value), data.count > 256 * 1024 else { continue }
            if key == "content", update["sessionUpdate"] as? String == "user_message_chunk",
               let content = value as? Dictionary, let type = content["type"] as? String,
               ["image", "audio"].contains(type), data.count <= 14 * 1024 * 1024 {
                continue
            }
            let preview = String(decoding: data.prefix(16 * 1024), as: UTF8.self)
            result[key] = ["truncated": true, "bytes": data.count, "preview": preview]
        }
        return result
    }

    private func privateRequest(method: String, callID: String, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        queue.async {
            guard let sessionID = self.sessionID else { return }
            self.requestLocked(method: method, params: ["session_id": sessionID, "call_id": callID], completion: completion)
        }
    }

    private func requestLocked(method: String, params: Dictionary, timeout: TimeInterval? = nil, onSent: ((Int) -> Void)? = nil, completion: @escaping (Result<Dictionary, Error>) -> Void) {
        guard isProcessRunning, !exited else { complete(completion, with: .failure(ACPClientError.process("Kit process is not running"))); return }
        let id = nextID; nextID += 1
        let work = DispatchWorkItem { [weak self] in
            guard let self, let request = self.pending.removeValue(forKey: id) else { return }
            self.complete(request.completion, with: .failure(ACPClientError.timeout(method)))
        }
        pending[id] = Pending(method: method, completion: completion, timeout: work)
        do { try writeLocked(["jsonrpc": "2.0", "id": id, "method": method, "params": params]) }
        catch {
            pending.removeValue(forKey: id)?.timeout.cancel()
            complete(completion, with: .failure(error))
            return
        }
        if let onSent { DispatchQueue.main.async { onSent(id) } }
        queue.asyncAfter(deadline: .now() + (timeout ?? requestTimeout), execute: work)
    }

    private func notifyLocked(method: String, params: Dictionary) { sendLocked(["jsonrpc": "2.0", "method": method, "params": params]) }

    private func sendLocked(_ object: Dictionary) {
        do { try writeLocked(object) } catch { failTransportLocked(error) }
    }

    private func writeLocked(_ object: Dictionary) throws {
        guard isProcessRunning else { throw ACPClientError.process("Kit process is not running") }
        var data = try JSONSerialization.data(withJSONObject: object)
        data.append(0x0A)
        try inputPipe.fileHandleForWriting.write(contentsOf: data)
    }

    private func closeSessionLocked() {
        guard isProcessRunning else { if let exitStatus { processDidExitLocked(exitStatus) }; return }
        guard let sessionID else { terminateLocked(); return }
        requestLocked(method: "session/close", params: ["sessionId": sessionID], timeout: Self.closeRequestTimeout) { _ in
            self.queue.async { self.terminateLocked() }
        }
        // Request completions are delivered on the main queue. Keep the hard stop on
        // the transport queue so a busy UI cannot push process teardown past app exit.
        queue.asyncAfter(deadline: .now() + Self.closeRequestTimeout) {
            guard self.closing, !self.exited else { return }
            self.terminateLocked()
        }
    }

    private func terminateLocked() {
        try? inputPipe.fileHandleForWriting.close()
        if let group = processGroup { _ = Darwin.kill(-group, SIGTERM) }
        else if let pid = processPID, isProcessRunning { _ = Darwin.kill(pid, SIGTERM) }
        queue.asyncAfter(deadline: .now() + Self.terminationGrace) {
            if let group = self.processGroup {
                if Darwin.kill(-group, 0) == 0 { _ = Darwin.kill(-group, SIGKILL) }
            } else if self.isProcessRunning, let pid = self.processPID { _ = Darwin.kill(pid, SIGKILL) }
        }
    }

    private func stdoutEOFLocked() {
        guard !stdoutClosed else { return }
        stdoutClosed = true
        finishStdoutLocked()
        try? outputPipe.fileHandleForReading.close()
        if let status = exitStatus { finalizeExitLocked(status) }
        else { queue.asyncAfter(deadline: .now() + 1) { if self.stdoutClosed && self.exitStatus == nil { self.failPendingLocked(ACPClientError.process("Kit closed ACP stdout")); self.terminateLocked() } } }
    }

    private func stderrEOFLocked() {
        guard !stderrClosed else { return }
        stderrClosed = true
        do { if let tail = try stderrParser.finish() { emitStderrLineLocked(tail) } }
        catch { DispatchQueue.main.async { self.onDiagnostic?(error.localizedDescription) } }
        try? errorPipe.fileHandleForReading.close()
        if let status = exitStatus { finalizeExitLocked(status) }
    }

    private func finishStdoutLocked() {
        do {
            if let tail = try stdoutParser.finish() { for message in try RPCEnvelope.parseMany(tail) { handleLocked(message) } }
        } catch { failPendingLocked(error) }
    }

    private func reapProcessLocked(_ pid: pid_t) {
        var rawStatus: Int32 = 0
        guard waitpid(pid, &rawStatus, 0) == pid else { return }
        let status = (rawStatus & 0x7f) == 0 ? (rawStatus >> 8) & 0xff : 128 + (rawStatus & 0x7f)
        processDidExitLocked(status)
    }

    private func processDidExitLocked(_ status: Int32) {
        guard exitStatus == nil else { return }
        exitStatus = status
        // The process leader can crash while descendants keep inherited stdio pipes open.
        // Signal the whole group even after the leader has been reaped so those descendants
        // cannot keep shutdown or transport completion alive indefinitely.
        terminateLocked()
        if stdoutClosed && stderrClosed { finalizeExitLocked(status); return }
        queue.asyncAfter(deadline: .now() + Self.inheritedPipeDrainTimeout) {
            guard !self.exited, self.exitStatus != nil else { return }
            self.outputPipe.fileHandleForReading.readabilityHandler = nil
            self.errorPipe.fileHandleForReading.readabilityHandler = nil
            if !self.stdoutClosed { self.stdoutEOFLocked() }
            if !self.stderrClosed { self.stderrEOFLocked() }
        }
    }

    private func finalizeExitLocked(_ status: Int32) {
        guard !exited, stdoutClosed, stderrClosed else { return }
        exited = true
        DispatchQueue.main.async { self.childSessions.reset(); self.onChildUpdate?() }
        exitSource?.cancel(); exitSource = nil
        flushChunkLocked()
        failPendingLocked(ACPClientError.process("Kit exited with status \(status)"))
        let completions = closeCompletions; closeCompletions.removeAll()
        DispatchQueue.main.async {
            self.onExit?(status)
            for completion in completions { completion() }
        }
    }

    private func failTransportLocked(_ error: Error) {
        failPendingLocked(error)
        terminateLocked()
    }

    private func failPendingLocked(_ error: Error) {
        let requests = Array(pending.values); pending.removeAll()
        for request in requests { request.timeout.cancel(); complete(request.completion, with: .failure(error)) }
    }

    private func complete(_ completion: @escaping (Result<Dictionary, Error>) -> Void, with result: Result<Dictionary, Error>) {
        DispatchQueue.main.async { completion(result) }
    }

    private func promptBlocks(text: String, attachments: [Attachment]) throws -> ([JSONValue], [PromptAudioAttachment]) {
        guard attachments.count <= 8 else { throw ACPClientError.attachment("At most 8 attachments can be pending") }
        var total: Int64 = 0
        var blocks: [JSONValue] = [.object(["type": .string("text"), "text": .string(text)])]
        var audio: [PromptAudioAttachment] = []
        for attachment in attachments {
            let supported = switch attachment.kind {
            case .image: promptCapabilities?.image != nil
            case .audio: promptCapabilities?.audio != nil
            }
            guard supported else {
                throw ACPClientError.attachment("The connected agent does not support \(attachment.kind.rawValue) prompts")
            }
            let data = try Data(contentsOf: attachment.url, options: .mappedIfSafe)
            guard data.count <= 10 * 1024 * 1024 else { throw ACPClientError.attachment("\(attachment.url.lastPathComponent) exceeds the 10 MiB limit") }
            total += Int64(data.count)
            guard total <= 20 * 1024 * 1024 else { throw ACPClientError.attachment("Attachments exceed the 20 MiB total limit") }
            let base64 = data.base64EncodedString()
            var block: [String: JSONValue] = [
                "type": .string(attachment.kind.rawValue), "data": .string(base64),
                "mimeType": .string(attachment.mimeType),
            ]
            if attachment.kind == .image {
                block["uri"] = .string(attachment.url.absoluteString)
            } else {
                audio.append(PromptAudioAttachment(file: attachment, fingerprint: DesktopContentBlock.audioFingerprint(base64)))
            }
            blocks.append(.object(block))
        }
        return (blocks, audio)
    }

    private static func dictionary<T: Encodable>(_ value: T) throws -> Dictionary {
        let data = try JSONEncoder().encode(value)
        guard let object = try JSONSerialization.jsonObject(with: data) as? Dictionary else {
            throw ACPClientError.protocolError("Unable to encode ACP wire object")
        }
        return object
    }

    private static func decode<T: Decodable>(_ type: T.Type, from object: Dictionary) throws -> T {
        try JSONDecoder().decode(type, from: JSONSerialization.data(withJSONObject: object))
    }

    private func spawn(executable: String, arguments: [String], environment: [String: String], workingDirectory: String) throws -> pid_t {
        var actions: posix_spawn_file_actions_t?
        var attributes: posix_spawnattr_t?
        guard posix_spawn_file_actions_init(&actions) == 0, posix_spawnattr_init(&attributes) == 0 else {
            throw ACPClientError.process("Unable to initialize process launcher")
        }
        defer { posix_spawn_file_actions_destroy(&actions); posix_spawnattr_destroy(&attributes) }

        let stdinRead = inputPipe.fileHandleForReading.fileDescriptor
        let stdinWrite = inputPipe.fileHandleForWriting.fileDescriptor
        let stdoutRead = outputPipe.fileHandleForReading.fileDescriptor
        let stdoutWrite = outputPipe.fileHandleForWriting.fileDescriptor
        let stderrRead = errorPipe.fileHandleForReading.fileDescriptor
        let stderrWrite = errorPipe.fileHandleForWriting.fileDescriptor
        let actionResults = [
            posix_spawn_file_actions_adddup2(&actions, stdinRead, STDIN_FILENO),
            posix_spawn_file_actions_adddup2(&actions, stdoutWrite, STDOUT_FILENO),
            posix_spawn_file_actions_adddup2(&actions, stderrWrite, STDERR_FILENO),
            posix_spawn_file_actions_addclose(&actions, stdinRead),
            posix_spawn_file_actions_addclose(&actions, stdinWrite),
            posix_spawn_file_actions_addclose(&actions, stdoutRead),
            posix_spawn_file_actions_addclose(&actions, stdoutWrite),
            posix_spawn_file_actions_addclose(&actions, stderrRead),
            posix_spawn_file_actions_addclose(&actions, stderrWrite),
        ]
        guard actionResults.allSatisfy({ $0 == 0 }) else { throw ACPClientError.process("Unable to configure process pipes") }
        // Use the extension declared by every SDK supported by CI and our macOS 14 deployment target.
        // macOS 26 retains this symbol even though its SDK renames it to the standardized spelling.
        let chdirResult = workingDirectory.withCString { directory in
            posix_spawn_file_actions_addchdir_np(&actions, directory)
        }
        // Dispatch worker threads block SIGCHLD. Do not pass that mask to Kit:
        // Tokio needs child-exit signals to complete shell subprocess waits.
        var signalMask = sigset_t()
        guard sigemptyset(&signalMask) == 0,
              chdirResult == 0,
              posix_spawnattr_setsigmask(&attributes, &signalMask) == 0,
              posix_spawnattr_setflags(&attributes, Int16(POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGMASK)) == 0,
              posix_spawnattr_setpgroup(&attributes, 0) == 0 else {
            throw ACPClientError.process("Unable to configure process group")
        }

        var argv = ([executable] + arguments).map { strdup($0) } + [nil]
        var envp = environment.map { strdup("\($0.key)=\($0.value)") } + [nil]
        defer { argv.dropLast().forEach { free($0) }; envp.dropLast().forEach { free($0) } }
        var pid: pid_t = 0
        let result = posix_spawn(&pid, executable, &actions, &attributes, &argv, &envp)
        guard result == 0 else { throw ACPClientError.process("Unable to launch Kit: \(String(cString: strerror(result)))") }
        try? inputPipe.fileHandleForReading.close()
        try? outputPipe.fileHandleForWriting.close()
        try? errorPipe.fileHandleForWriting.close()
        return pid
    }

    static func resolveLaunch(allowLoginShell: Bool = true) throws -> LaunchOverride {
        let fileManager = FileManager.default
        let bundled = Bundle.main.bundleURL.appendingPathComponent("Contents/Helpers/kit")
        if fileManager.isExecutableFile(atPath: bundled.path) {
            return LaunchOverride(executable: bundled)
        }

        let environment = ProcessInfo.processInfo.environment
        if let override = environment["KIT_BINARY"], fileManager.isExecutableFile(atPath: override) {
            return LaunchOverride(executable: URL(fileURLWithPath: override))
        }

        #if DEBUG
        let source = URL(fileURLWithPath: #filePath).deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent().appendingPathComponent("target/debug/kit")
        if fileManager.isExecutableFile(atPath: source.path) { return LaunchOverride(executable: source) }
        #endif

        if let executable = installedExecutable(environment: environment, fileManager: fileManager) {
            return LaunchOverride(executable: executable)
        }

        // Finder-launched apps receive a minimal PATH. Ask the user's login shell for
        // the same command lookup they get in Terminal, then launch the resolved file
        // directly so every conversation uses an identical executable.
        if allowLoginShell, let executable = resolveFromLoginShell(environment: environment) {
            return LaunchOverride(executable: executable)
        }
        throw ACPClientError.missingBinary
    }

    static func installedExecutable(
        environment: [String: String], fileManager: FileManager = .default
    ) -> URL? {
        var searchDirectories = environment["PATH"]?.split(separator: ":").map(String.init) ?? []
        if let home = environment["HOME"] { searchDirectories.append(home + "/.cargo/bin") }
        searchDirectories += ["/opt/homebrew/bin", "/usr/local/bin"]
        for directory in searchDirectories {
            let candidate = URL(fileURLWithPath: directory, isDirectory: true).appendingPathComponent("kit")
            if fileManager.isExecutableFile(atPath: candidate.path) { return candidate }
        }
        return nil
    }

    private static func resolveFromLoginShell(environment: [String: String]) -> URL? {
        let shell = environment["SHELL"] ?? "/bin/zsh"
        guard FileManager.default.isExecutableFile(atPath: shell) else { return nil }
        let process = Process()
        let output = Pipe()
        process.executableURL = URL(fileURLWithPath: shell)
        process.arguments = ["-lic", "command -v kit"]
        process.environment = environment
        process.standardOutput = output
        process.standardError = FileHandle.nullDevice
        do {
            try process.run()
            process.waitUntilExit()
            guard process.terminationStatus == 0 else { return nil }
            let data = output.fileHandleForReading.readDataToEndOfFile()
            let lines = String(decoding: data, as: UTF8.self).split(whereSeparator: \.isNewline)
            for line in lines.reversed() {
                let path = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                if path.hasPrefix("/"), FileManager.default.isExecutableFile(atPath: path) {
                    return URL(fileURLWithPath: path)
                }
            }
        } catch {}
        return nil
    }
}

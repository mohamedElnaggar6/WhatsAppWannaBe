const homeView = document.getElementById("home-view");
const chatView = document.getElementById("chat-view");
const profileView = document.getElementById("profile-view");

chatView.classList.add("hidden");
profileView.classList.add("hidden");

const openChat = document.getElementById("open-chat");
const createChat = document.getElementById("create-chat");
const openGroupBtn = document.getElementById("open-group") || document.getElementById("group-chat");
const registerBtn = document.getElementById("register-btn");
const editProfile = document.getElementById("edit-profile");
const cupWireCall = document.getElementById("cup-wire-call");
const backBtn = document.getElementById("backBtn");
const submitBtn = document.getElementById("submitBtn");
const backBttn = document.getElementById("backBttn");
const maleBtn = document.getElementById("male-btn");
const femaleBtn = document.getElementById("female-btn");
const saveProfileBtn = document.getElementById("save-profile");
const chatInput = document.querySelector("#chat-view .text-input");
const chalkIndicator = document.querySelector("#chat-view .chalk-typing");
const callStatus = document.getElementById("call-status");

// Dynamically target the host serving the page (works on laptop & phones over Wi-Fi/hotspot)
const WS_PROTOCOL = window.location.protocol === "https:" ? "wss:" : "ws:";
const WS_URL = `${WS_PROTOCOL}//${window.location.host}/ws`;

const RECONNECT_INTERVAL_MS = 1500;

let socket = null;
let currentUser = "";
let currentPassword = null;
let currentRecipient = "";
let currentGroup = "";
let chatMode = "dm"; // "dm" | "group"
let selectedProto = "json";
let selectedGender = "Unspecified";
let isOnWireCall = false;
let reconnectTimer = null;
let manualClose = false;
let tcpBackendOnline = false;
let reconnectNoticeShown = false;

// Separate chat storage so group messages never leak into 1-to-1 inmate logs
const conversations = {}; // { [peerName]: Array<{ id: string|null, text: string, outgoing: boolean }> }
const groupConversations = {}; // { [groupId]: Array<{ id: string|null, text: string, outgoing: boolean }> }
const seenIncomingIds = new Set();
const pendingOutbox = [];

function normalizeUser(name) {
    return (name || "").trim().toLowerCase();
}

function normalizeGroup(name) {
    return (name || "").trim().toLowerCase();
}

function generateMsgId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
        return window.crypto.randomUUID();
    }
    return `msg-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
}

function hasMessageId(list, msgId) {
    if (!msgId) return false;
    return list.some((entry) => entry && entry.id === msgId);
}

function getConversationList(peerName) {
    const key = normalizeUser(peerName);
    if (!key) return [];
    if (!conversations[key]) {
        conversations[key] = [];
    }
    return conversations[key];
}

function getGroupConversationList(groupId) {
    const key = normalizeGroup(groupId);
    if (!key) return [];
    if (!groupConversations[key]) {
        groupConversations[key] = [];
    }
    return groupConversations[key];
}

function renderMessageCards(items, emptyText) {
    const messageBox = document.getElementById("message-list");
    if (!messageBox) return;

    messageBox.innerHTML = "";
    if (!items || items.length === 0) {
        const placeholder = document.createElement("div");
        placeholder.classList.add("playing-card");
        placeholder.textContent = emptyText;
        messageBox.appendChild(placeholder);
        return;
    }

    for (const item of items) {
        const card = document.createElement("div");
        card.classList.add("playing-card");
        card.textContent = item.text;
        messageBox.appendChild(card);
    }
    messageBox.scrollTop = messageBox.scrollHeight;
}

function setChatHeaderRecipient(recipientName) {
    const clean = normalizeUser(recipientName);
    if (!clean) return;
    chatMode = "dm";
    currentRecipient = clean;

    const chatHeader = document.querySelector("#chat-view h2.chat-header");
    if (chatHeader) {
        chatHeader.textContent = `Inmate Name: ${currentRecipient}`;
    }
    renderConversation(currentRecipient);
}

function renderConversation(peerName) {
    const key = normalizeUser(peerName);
    if (!key) {
        renderMessageCards([], "Select or create an inmate chat to begin.");
        return;
    }
    renderMessageCards(getConversationList(key), `No 1-to-1 messages with ${key} yet.`);
}

function sendGroupJoin(groupId) {
    const gid = normalizeGroup(groupId);
    if (!gid) return;
    getGroupConversationList(gid);

    if (currentUser && socket && socket.readyState === WebSocket.OPEN) {
        socket.send(
            JSON.stringify({
                type: "join",
                from: currentUser,
                group: gid,
                proto: selectedProto,
            }) + "\n"
        );
    }
}

function setChatHeaderGroup(groupId) {
    const clean = normalizeGroup(groupId);
    if (!clean) return;
    chatMode = "group";
    currentGroup = clean;

    const chatHeader = document.querySelector("#chat-view h2.chat-header");
    if (chatHeader) {
        chatHeader.textContent = `Group: ${currentGroup}`;
    }
    sendGroupJoin(currentGroup);
    renderGroupConversation(currentGroup);
}

function renderGroupConversation(groupId) {
    const key = normalizeGroup(groupId);
    if (!key) {
        renderMessageCards([], "Join or select a group to begin.");
        return;
    }
    renderMessageCards(getGroupConversationList(key), `No messages in group '${key}' yet.`);
}

function appendSystemNotice(noticeText) {
    const messageBox = document.getElementById("message-list");
    if (!messageBox) return;
    const card = document.createElement("div");
    card.classList.add("playing-card");
    card.textContent = `[System] ${noticeText}`;
    messageBox.appendChild(card);
    messageBox.scrollTop = messageBox.scrollHeight;
}

function recordAndDisplayMessage(
    peerName,
    displayLine,
    outgoing = false,
    shouldRender = true,
    msgId = null
) {
    const key = normalizeUser(peerName);
    if (!key) return;

    const cleanId = msgId ? String(msgId) : null;
    if (cleanId) {
        seenIncomingIds.add(cleanId);
    }

    const list = getConversationList(key);
    if (cleanId && hasMessageId(list, cleanId)) {
        return;
    }
    list.push({ id: cleanId, text: displayLine, outgoing });

    if (
        shouldRender &&
        chatMode === "dm" &&
        normalizeUser(currentRecipient) === key &&
        !chatView.classList.contains("hidden")
    ) {
        renderConversation(key);
    }
}

function recordAndDisplayGroupMessage(
    groupId,
    displayLine,
    outgoing = false,
    shouldRender = true,
    msgId = null
) {
    const key = normalizeGroup(groupId);
    if (!key) return;

    const cleanId = msgId ? String(msgId) : null;
    if (cleanId) {
        seenIncomingIds.add(cleanId);
    }

    const list = getGroupConversationList(key);
    if (cleanId && hasMessageId(list, cleanId)) {
        return;
    }
    list.push({ id: cleanId, text: displayLine, outgoing });

    if (
        shouldRender &&
        chatMode === "group" &&
        normalizeGroup(currentGroup) === key &&
        !chatView.classList.contains("hidden")
    ) {
        renderGroupConversation(key);
    }
}

function clearReconnectTimer() {
    if (reconnectTimer !== null) {
        clearInterval(reconnectTimer);
        reconnectTimer = null;
    }
}

function sendLoginFrame() {
    if (!currentUser || !socket || socket.readyState !== WebSocket.OPEN) {
        return;
    }
    const payload = {
        type: "login",
        from: currentUser,
        proto: selectedProto,
    };
    if (currentPassword !== null) {
        payload.password = currentPassword;
    }
    socket.send(JSON.stringify(payload) + "\n");
    for (const gid of Object.keys(groupConversations)) {
        sendGroupJoin(gid);
    }
}

function sendRegisterFrame(username, password) {
    const cleanName = normalizeUser(username);
    if (!cleanName || !password) {
        appendSystemNotice("Usage: /register <username> <password>");
        return;
    }

    currentUser = cleanName;
    currentPassword = password;
    manualClose = false;

    const sendNow = () => {
        if (!socket || socket.readyState !== WebSocket.OPEN) return;
        socket.send(
            JSON.stringify({
                type: "register",
                from: cleanName,
                password: password,
                proto: selectedProto,
            }) + "\n"
        );
    };

    if (socket && socket.readyState === WebSocket.OPEN) {
        sendNow();
    } else {
        tcpBackendOnline = false;
        openWebSocket(() => sendNow());
        scheduleReconnect();
    }
}

function flushOutbox() {
    if (!socket || socket.readyState !== WebSocket.OPEN || !currentUser || !tcpBackendOnline) {
        return;
    }
    while (pendingOutbox.length > 0) {
        const packet = pendingOutbox[0];
        packet.from = currentUser;
        packet.proto = selectedProto;
        socket.send(JSON.stringify(packet) + "\n");
        pendingOutbox.shift();
    }
}

function scheduleReconnect() {
    if (manualClose || reconnectTimer !== null) {
        return;
    }
    reconnectTimer = window.setInterval(() => {
        if (manualClose || !currentUser) {
            clearReconnectTimer();
            return;
        }
        if (navigator.onLine === false) {
            return;
        }
        if (!socket || socket.readyState === WebSocket.CLOSED) {
            openWebSocket();
        }
    }, RECONNECT_INTERVAL_MS);
}

function applyHistoryItems(items) {
    if (!Array.isArray(items) || items.length === 0) return;

    for (const item of items) {
        if (!item || typeof item.text !== "string") continue;
        const msgId = item.id ? String(item.id) : "";
        if (msgId && seenIncomingIds.has(msgId)) {
            continue;
        }

        const sender = normalizeUser(item.from || "inmate");
        if (item.type === "grp_msg" && item.group) {
            const gid = normalizeGroup(item.group);
            const label =
                sender === currentUser
                    ? `You [${gid}]: ${item.text}`
                    : `${sender} [${gid}]: ${item.text}`;
            recordAndDisplayGroupMessage(gid, label, sender === currentUser, false, msgId || null);
        } else {
            const recip = normalizeUser(item.to || "");
            const peer = sender === currentUser ? recip : sender;
            if (peer) {
                const label =
                    sender === currentUser
                        ? `You -> ${peer}: ${item.text}`
                        : `${sender}: ${item.text}`;
                recordAndDisplayMessage(peer, label, sender === currentUser, false, msgId || null);
            }
        }
    }

    if (!chatView.classList.contains("hidden")) {
        if (chatMode === "group" && currentGroup) {
            renderGroupConversation(currentGroup);
        } else if (chatMode === "dm" && currentRecipient) {
            renderConversation(currentRecipient);
        }
    }
}

function openWebSocket(onOpenCallback = null) {
    if (!currentUser || manualClose) return;

    if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) {
        if (typeof onOpenCallback === "function" && socket.readyState === WebSocket.OPEN) {
            onOpenCallback();
        }
        return;
    }

    const ws = new WebSocket(WS_URL);
    socket = ws;

    ws.addEventListener("open", () => {
        if (socket !== ws) return;
        clearReconnectTimer();
        sendLoginFrame();
        if (typeof onOpenCallback === "function") {
            onOpenCallback();
        }
    });

    ws.addEventListener("message", (event) => {
        if (socket !== ws) return;
        const rawLine = String(event.data).trim();
        if (!rawLine) return;

        try {
            const parsed = JSON.parse(rawLine);

            if (parsed.type === "auth") {
                if (parsed.ok) {
                    const verb = parsed.action === "register" ? "Registered & logged in" : "Logged in";
                    appendSystemNotice(`${verb} as '${parsed.user || currentUser}'.`);
                } else {
                    appendSystemNotice(
                        `Auth failed (${parsed.action || "auth"}): ${parsed.error || "invalid credentials"}`
                    );
                }
                return;
            }

            if (parsed.type === "history") {
                applyHistoryItems(parsed.items);
                return;
            }

            if (parsed.type === "status") {
                const wasOnline = tcpBackendOnline;
                tcpBackendOnline = Boolean(parsed.online);
                if (tcpBackendOnline) {
                    if (reconnectNoticeShown || !wasOnline) {
                        appendSystemNotice(`Connected (${selectedProto.toUpperCase()}).`);
                    }
                    reconnectNoticeShown = false;
                    flushOutbox();
                } else if (typeof parsed.message === "string" && !reconnectNoticeShown) {
                    reconnectNoticeShown = true;
                    appendSystemNotice(parsed.message);
                }
                return;
            }

            if (parsed.type === "grp_msg" && typeof parsed.text === "string") {
                const msgId = parsed.id ? String(parsed.id) : "";
                if (msgId && seenIncomingIds.has(msgId)) {
                    return;
                }

                const sender = normalizeUser(parsed.from || "inmate");
                const gid = normalizeGroup(parsed.group || "");
                if (gid && sender && sender !== currentUser) {
                    getGroupConversationList(gid);
                    recordAndDisplayGroupMessage(
                        gid,
                        `${sender} [${gid}]: ${parsed.text}`,
                        false,
                        true,
                        msgId || null
                    );
                }
                return;
            }

            if (parsed.type === "msg" && typeof parsed.text === "string") {
                const msgId = parsed.id ? String(parsed.id) : "";
                if (msgId && seenIncomingIds.has(msgId)) {
                    return;
                }

                const sender = normalizeUser(parsed.from || "inmate");
                if (chatMode === "dm" && !currentRecipient && sender && sender !== currentUser) {
                    setChatHeaderRecipient(sender);
                }
                recordAndDisplayMessage(
                    sender,
                    `${sender}: ${parsed.text}`,
                    false,
                    true,
                    msgId || null
                );
                return;
            }
        } catch (_) {
            // Non-JSON payload fallback
        }

        if (chatMode === "group" && currentGroup) {
            recordAndDisplayGroupMessage(currentGroup, rawLine, false);
        } else if (currentRecipient) {
            recordAndDisplayMessage(currentRecipient, rawLine, false);
        } else {
            appendSystemNotice(rawLine);
        }
    });

    ws.addEventListener("close", (event) => {
        if (socket === ws) {
            socket = null;
        }
        tcpBackendOnline = false;
        if (!manualClose) {
            if (!reconnectNoticeShown) {
                reconnectNoticeShown = true;
                const reasonText = event.reason ? ` (${event.reason})` : "";
                appendSystemNotice(
                    `Offline — connection lost (code ${event.code})${reasonText}. Reconnecting automatically...`
                );
            }
            scheduleReconnect();
        }
    });

    ws.addEventListener("error", () => {
        if (!manualClose) {
            scheduleReconnect();
        }
    });
}

function connectAndLogin(username, password = null) {
    const cleanName = normalizeUser(username);
    if (!cleanName) return;

    currentUser = cleanName;
    if (password !== null) {
        currentPassword = password;
    }
    manualClose = false;

    if (socket && socket.readyState === WebSocket.OPEN) {
        sendLoginFrame();
        flushOutbox();
        return;
    }

    tcpBackendOnline = false;
    openWebSocket();
    scheduleReconnect();
}

function enqueueOrSendPacket(packet, offlineLabel) {
    const wsReady = socket && socket.readyState === WebSocket.OPEN;
    if (wsReady && tcpBackendOnline) {
        socket.send(JSON.stringify(packet) + "\n");
    } else {
        pendingOutbox.push(packet);
        const stateLabel = !wsReady ? "WebSocket offline" : "TCP backend connecting";
        appendSystemNotice(`${stateLabel} — ${offlineLabel} queued and will send on reconnect.`);
        if (!wsReady) {
            openWebSocket();
            scheduleReconnect();
        }
    }
}

function sendChatMessage(recipient, text) {
    let cleanRecipient = normalizeUser(recipient || currentRecipient);
    const cleanText = text;
    if (!cleanText.trim()) return;

    if (!cleanRecipient) {
        const entered = window.prompt("Enter recipient inmate name:");
        if (entered && entered.trim()) {
            cleanRecipient = normalizeUser(entered);
            setChatHeaderRecipient(cleanRecipient);
        }
    }

    if (!cleanRecipient) {
        appendSystemNotice("No recipient set — message not sent over network.");
        return;
    }

    const packet = {
        type: "msg",
        id: generateMsgId(),
        from: currentUser || "anonymous",
        to: cleanRecipient,
        text: cleanText,
        proto: selectedProto,
    };

    recordAndDisplayMessage(
        cleanRecipient,
        `You -> ${cleanRecipient}: ${cleanText}`,
        true,
        true,
        packet.id
    );
    enqueueOrSendPacket(packet, "message");
}

function sendGroupChatMessage(groupId, text) {
    let cleanGroup = normalizeGroup(groupId || currentGroup);
    const cleanText = text;
    if (!cleanText.trim()) return;

    if (!cleanGroup) {
        const entered = window.prompt("Enter group name:");
        if (entered && entered.trim()) {
            cleanGroup = normalizeGroup(entered);
            setChatHeaderGroup(cleanGroup);
        }
    }

    if (!cleanGroup) {
        appendSystemNotice("No group selected — group message not sent.");
        return;
    }

    const packet = {
        type: "grp_msg",
        id: generateMsgId(),
        from: currentUser || "anonymous",
        group: cleanGroup,
        text: cleanText,
        proto: selectedProto,
    };

    recordAndDisplayGroupMessage(
        cleanGroup,
        `You [${cleanGroup}]: ${cleanText}`,
        true,
        true,
        packet.id
    );
    enqueueOrSendPacket(packet, "group message");
}

function handleComposerInput(rawText) {
    const trimmed = rawText.trim();
    if (!trimmed) return false;

    const lower = trimmed.toLowerCase();

    if (lower.startsWith("/register ")) {
        const rest = trimmed.slice(10).trim();
        const spaceIdx = rest.indexOf(" ");
        if (spaceIdx <= 0) {
            appendSystemNotice("Usage: /register <username> <password>");
            return true;
        }
        const uname = rest.slice(0, spaceIdx).trim();
        const pwd = rest.slice(spaceIdx + 1);
        sendRegisterFrame(uname, pwd);
        return true;
    }

    if (lower.startsWith("/login ")) {
        const rest = trimmed.slice(7).trim();
        const spaceIdx = rest.indexOf(" ");
        if (spaceIdx === -1) {
            connectAndLogin(rest, null);
        } else {
            const uname = rest.slice(0, spaceIdx).trim();
            const pwd = rest.slice(spaceIdx + 1);
            connectAndLogin(uname, pwd);
        }
        return true;
    }

    ensureLoggedInPrompt();

    if (lower.startsWith("/join ")) {
        const gid = normalizeGroup(trimmed.slice(6));
        if (gid) {
            setChatHeaderGroup(gid);
            appendSystemNotice(`Joined group '${gid}'.`);
        }
        return true;
    }

    if (lower.startsWith("/dm ")) {
        const peer = normalizeUser(trimmed.slice(4));
        if (peer) {
            setChatHeaderRecipient(peer);
        }
        return true;
    }

    if (lower.startsWith("/g ")) {
        const body = rawText.trimStart().slice(3);
        if (body.trim()) {
            sendGroupChatMessage(currentGroup, body);
        }
        return true;
    }

    if (chatMode === "group") {
        sendGroupChatMessage(currentGroup, rawText);
    } else {
        sendChatMessage(currentRecipient, rawText);
    }
    return true;
}

function ensureLoggedInPrompt() {
    if (!currentUser) {
        const entered = window.prompt("Enter your inmate username:") || "inmate1";
        connectAndLogin(entered);
    }
}

openChat.addEventListener("click", function () {
    homeView.classList.add("hidden");
    profileView.classList.add("hidden");
    chatView.classList.remove("hidden");
    ensureLoggedInPrompt();
    if (chatMode === "group" && currentGroup) {
        setChatHeaderGroup(currentGroup);
    } else if (currentRecipient) {
        setChatHeaderRecipient(currentRecipient);
    } else {
        chatMode = "dm";
        renderConversation("");
    }
});

createChat.addEventListener("click", function () {
    homeView.classList.add("hidden");
    profileView.classList.add("hidden");
    chatView.classList.remove("hidden");
    ensureLoggedInPrompt();

    const newInmate = window.prompt("Enter recipient inmate name:");
    if (newInmate && newInmate.trim()) {
        setChatHeaderRecipient(newInmate.trim());
    } else {
        chatMode = "dm";
        renderConversation(currentRecipient);
    }
});

if (openGroupBtn) {
    openGroupBtn.addEventListener("click", function () {
        homeView.classList.add("hidden");
        profileView.classList.add("hidden");
        chatView.classList.remove("hidden");
        ensureLoggedInPrompt();

        const gid = window.prompt("Enter or create group name:", currentGroup || "yard");
        if (gid && gid.trim()) {
            setChatHeaderGroup(gid.trim());
        } else if (currentGroup) {
            setChatHeaderGroup(currentGroup);
        }
    });
}

if (registerBtn) {
    registerBtn.addEventListener("click", function () {
        const uname = window.prompt("Choose a username to register:");
        if (!uname || !uname.trim()) return;
        const pwd = window.prompt("Choose a password:");
        if (!pwd) return;
        sendRegisterFrame(uname.trim(), pwd);
    });
}

editProfile.addEventListener("click", function () {
    homeView.classList.add("hidden");
    chatView.classList.add("hidden");
    profileView.classList.remove("hidden");
});

backBtn.addEventListener("click", function () {
    chatView.classList.add("hidden");
    homeView.classList.remove("hidden");
});

backBttn.addEventListener("click", function () {
    profileView.classList.add("hidden");
    homeView.classList.remove("hidden");
});

function handleSendClick() {
    if (!chatInput) return;
    const text = chatInput.value;
    if (!text.trim()) return;

    handleComposerInput(text);
    chatInput.value = "";
    if (chalkIndicator) {
        chalkIndicator.textContent = "Days inside tally: idle";
    }
}

submitBtn.addEventListener("click", handleSendClick);

if (chatInput) {
    chatInput.addEventListener("keydown", function (event) {
        if (event.key === "Enter") {
            event.preventDefault();
            handleSendClick();
        }
    });

    chatInput.addEventListener("keyup", function () {
        const currentText = chatInput.value.trim();
        if (!chalkIndicator) return;
        if (currentText.length > 0) {
            const tallyMarks = "|".repeat(Math.min(currentText.length, 10));
            chalkIndicator.textContent = `Days inside tally: ${tallyMarks} (carving...)`;
        } else {
            chalkIndicator.textContent = "Days inside tally: idle";
        }
    });
}

maleBtn.addEventListener("click", function () {
    selectedGender = "Male";
});

femaleBtn.addEventListener("click", function () {
    selectedGender = "Female";
});

saveProfileBtn.addEventListener("click", function () {
    const nameInput = document.getElementById("profile-name-input");
    const protoSelect = document.getElementById("proto-select");
    const pwdInput = document.getElementById("profile-password-input");
    if (protoSelect && (protoSelect.value === "pipe" || protoSelect.value === "json")) {
        selectedProto = protoSelect.value;
    }

    const name = nameInput ? nameInput.value.trim() : "";
    if (!name) return;

    const pwd = pwdInput && pwdInput.value ? pwdInput.value : null;

    const placard = document.getElementById("mugshot-placard");
    if (placard) {
        placard.textContent = `Inmate: ${name} | ${selectedGender} (${selectedProto.toUpperCase()})`;
    }
    connectAndLogin(name, pwd);
});

cupWireCall.addEventListener("click", function () {
    isOnWireCall = !isOnWireCall;
    if (isOnWireCall) {
        callStatus.classList.remove("hidden");
        cupWireCall.textContent = "Hang Up Wire";
    } else {
        callStatus.classList.add("hidden");
        cupWireCall.textContent = "Cup & Wire Call";
    }
});

window.addEventListener("offline", function () {
    tcpBackendOnline = false;
    if (!reconnectNoticeShown) {
        reconnectNoticeShown = true;
        appendSystemNotice("Device offline — messages will queue until reconnected.");
    }
});

window.addEventListener("online", function () {
    if (currentUser && !manualClose) {
        openWebSocket();
        scheduleReconnect();
    }
});

// Re-check connection immediately when a browser regains network focus/visibility
document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible" && currentUser && !manualClose) {
        if (!socket || socket.readyState === WebSocket.CLOSED) {
            openWebSocket();
        }
    }
});
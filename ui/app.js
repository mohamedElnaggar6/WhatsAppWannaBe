const homeView = document.getElementById("home-view");
const chatView = document.getElementById("chat-view");
const profileView = document.getElementById("profile-view");

chatView.classList.add("hidden");
profileView.classList.add("hidden");

const openChat = document.getElementById("open-chat");
const createChat = document.getElementById("create-chat");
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
let currentRecipient = "";
let selectedProto = "json";
let selectedGender = "Unspecified";
let isOnWireCall = false;
let reconnectTimer = null;
let manualClose = false;
let tcpBackendOnline = false;

// Per-peer chat storage: { [peerName]: Array<{ text: string, outgoing: boolean }> }
const conversations = {};
const seenIncomingIds = new Set();
const pendingOutbox = [];

function normalizeUser(name) {
    return (name || "").trim().toLowerCase();
}

function generateMsgId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
        return window.crypto.randomUUID();
    }
    return `msg-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
}

function getConversationList(peerName) {
    const key = normalizeUser(peerName);
    if (!key) return [];
    if (!conversations[key]) {
        conversations[key] = [];
    }
    return conversations[key];
}

function setChatHeaderRecipient(recipientName) {
    const clean = normalizeUser(recipientName);
    if (!clean) return;
    currentRecipient = clean;

    const chatHeader = document.querySelector("#chat-view h2.chat-header");
    if (chatHeader) {
        chatHeader.textContent = `Inmate Name: ${currentRecipient}`;
    }
    renderConversation(currentRecipient);
}

function renderConversation(peerName) {
    const messageBox = document.getElementById("message-list");
    if (!messageBox) return;

    messageBox.innerHTML = "";
    const key = normalizeUser(peerName);
    if (!key) {
        const placeholder = document.createElement("div");
        placeholder.classList.add("playing-card");
        placeholder.textContent = "Select or create an inmate chat to begin.";
        messageBox.appendChild(placeholder);
        return;
    }

    const items = getConversationList(key);
    for (const item of items) {
        const card = document.createElement("div");
        card.classList.add("playing-card");
        card.textContent = item.text;
        messageBox.appendChild(card);
    }
    messageBox.scrollTop = messageBox.scrollHeight;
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

function recordAndDisplayMessage(peerName, displayLine, outgoing = false) {
    const key = normalizeUser(peerName);
    if (!key) return;
    const list = getConversationList(key);
    list.push({ text: displayLine, outgoing });

    if (normalizeUser(currentRecipient) === key && !chatView.classList.contains("hidden")) {
        renderConversation(key);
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
    socket.send(
        JSON.stringify({
            type: "login",
            from: currentUser,
            proto: selectedProto,
        }) + "\n"
    );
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
        if (!socket || socket.readyState === WebSocket.CLOSED) {
            openWebSocket();
        }
    }, RECONNECT_INTERVAL_MS);
}

function openWebSocket() {
    if (!currentUser || manualClose) return;

    if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) {
        return;
    }

    const ws = new WebSocket(WS_URL);
    socket = ws;

    ws.addEventListener("open", () => {
        if (socket !== ws) return;
        clearReconnectTimer();
        sendLoginFrame();
    });

    ws.addEventListener("message", (event) => {
        if (socket !== ws) return;
        const rawLine = String(event.data).trim();
        if (!rawLine) return;

        try {
            const parsed = JSON.parse(rawLine);

            if (parsed.type === "status") {
                tcpBackendOnline = Boolean(parsed.online);
                if (tcpBackendOnline) {
                    flushOutbox();
                } else if (typeof parsed.message === "string") {
                    appendSystemNotice(parsed.message);
                }
                return;
            }

            if (parsed.type === "msg" && typeof parsed.text === "string") {
                const msgId = parsed.id ? String(parsed.id) : "";
                if (msgId) {
                    if (seenIncomingIds.has(msgId)) {
                        return;
                    }
                    seenIncomingIds.add(msgId);
                }

                const sender = normalizeUser(parsed.from || "inmate");
                if (!currentRecipient && sender && sender !== currentUser) {
                    setChatHeaderRecipient(sender);
                }
                recordAndDisplayMessage(sender, `${sender}: ${parsed.text}`, false);
                return;
            }
        } catch (_) {
            // Non-JSON payload fallback
        }

        if (currentRecipient) {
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
            const reasonText = event.reason ? ` (${event.reason})` : "";
            appendSystemNotice(
                `WebSocket closed (code ${event.code}, clean=${event.wasClean})${reasonText}. Reconnecting...`
            );
            scheduleReconnect();
        }
    });

    ws.addEventListener("error", () => {
        if (!manualClose) {
            scheduleReconnect();
        }
    });
}

function connectAndLogin(username) {
    const cleanName = normalizeUser(username);
    if (!cleanName) return;

    currentUser = cleanName;
    manualClose = false;
    tcpBackendOnline = false;

    if (socket && socket.readyState !== WebSocket.CLOSED) {
        const oldSocket = socket;
        socket = null;
        oldSocket.close(1000, "Re-logging in");
    }

    openWebSocket();
    scheduleReconnect();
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

    recordAndDisplayMessage(cleanRecipient, `You -> ${cleanRecipient}: ${cleanText}`, true);

    const wsReady = socket && socket.readyState === WebSocket.OPEN;
    if (wsReady && tcpBackendOnline) {
        socket.send(JSON.stringify(packet) + "\n");
    } else {
        pendingOutbox.push(packet);
        const stateLabel = !wsReady ? "WebSocket not open" : "TCP backend connecting";
        appendSystemNotice(`${stateLabel} — message queued and will send on reconnect.`);
        if (!wsReady) {
            openWebSocket();
            scheduleReconnect();
        }
    }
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
    if (currentRecipient) {
        setChatHeaderRecipient(currentRecipient);
    } else {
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
        renderConversation(currentRecipient);
    }
});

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

    sendChatMessage(currentRecipient, text);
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
    if (protoSelect && (protoSelect.value === "pipe" || protoSelect.value === "json")) {
        selectedProto = protoSelect.value;
    }

    const name = nameInput ? nameInput.value.trim() : "";
    if (!name) return;

    const placard = document.getElementById("mugshot-placard");
    if (placard) {
        placard.textContent = `Inmate: ${name} | ${selectedGender} (${selectedProto.toUpperCase()})`;
    }
    connectAndLogin(name);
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

// Re-check connection immediately when a browser regains network focus/visibility
document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible" && currentUser && !manualClose) {
        if (!socket || socket.readyState === WebSocket.CLOSED) {
            openWebSocket();
        }
    }
});
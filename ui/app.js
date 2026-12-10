const homeView = document.getElementById("home-view");
const chatView = document.getElementById("chat-view");
chatView.classList.add("hidden");
const profileView = document.getElementById("profile-view");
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

const WS_URL = "ws://127.0.0.1:8765";
let socket = null;
let currentUser = "";
let currentRecipient = "";

function setChatHeaderRecipient(recipientName) {
    const clean = (recipientName || "").trim();
    if (!clean) return;
    currentRecipient = clean;
    const chatHeader = document.querySelector("#chat-view h2.chat-header");
    if (chatHeader) {
        chatHeader.textContent = "Inmate Name: " + currentRecipient;
    }
}

function appendMessageToUI(text) {
    const messageBox = document.getElementById("message-list");
    if (!messageBox) return;
    const card = document.createElement("div");
    card.classList.add("playing-card");
    card.textContent = text;
    messageBox.appendChild(card);
}

function connectAndLogin(username) {
    const cleanName = username.trim();
    if (!cleanName) return;

    if (socket && socket.readyState !== WebSocket.CLOSED) {
        socket.close();
    }

    currentUser = cleanName;
    socket = new WebSocket(WS_URL);

    socket.addEventListener("open", () => {
        const loginFrame = JSON.stringify({
            type: "login",
            from: currentUser,
        }) + "\n";
        socket.send(loginFrame);
    });

    socket.addEventListener("message", (event) => {
        const rawLine = String(event.data).trim();
        if (!rawLine) return;

        try {
            const parsed = JSON.parse(rawLine);
            if (parsed.type === "msg" && typeof parsed.text === "string") {
                const sender = (parsed.from || "inmate").trim();
                if (!currentRecipient && sender && sender !== currentUser) {
                    setChatHeaderRecipient(sender);
                }
                appendMessageToUI(`${sender}: ${parsed.text}`);
                return;
            }
        } catch (_) {
            // Non-JSON frame; render as-is below
        }

        appendMessageToUI(rawLine);
    });

    socket.addEventListener("close", () => {
        appendMessageToUI("[Disconnected from server]");
    });

    socket.addEventListener("error", () => {
        appendMessageToUI("[WebSocket connection error]");
    });
}

function sendChatMessage(recipient, text) {
    let cleanRecipient = (recipient || currentRecipient).trim();
    const cleanText = text.trim();
    if (!cleanText) return;

    if (!cleanRecipient) {
        const entered = window.prompt("Enter recipient inmate name:");
        if (entered && entered.trim()) {
            cleanRecipient = entered.trim();
            setChatHeaderRecipient(cleanRecipient);
        }
    }

    // Always show the card locally in #message-list
    appendMessageToUI(cleanText);

    if (socket && socket.readyState === WebSocket.OPEN && cleanRecipient) {
        const msgFrame = JSON.stringify({
            type: "msg",
            from: currentUser,
            to: cleanRecipient,
            text: cleanText,
        }) + "\n";
        socket.send(msgFrame);
    } else if (!cleanRecipient) {
        appendMessageToUI("[No recipient set — message not sent over network]");
    }
}

openChat.addEventListener("click", function() {
    homeView.classList.add("hidden");
    chatView.classList.remove("hidden");
    if (!currentUser) {
        const fallbackName = prompt("Enter your inmate name to connect:") || "inmate1";
        connectAndLogin(fallbackName);
    }
    if (currentRecipient) {
        setChatHeaderRecipient(currentRecipient);
    }
});

editProfile.addEventListener("click", function() {
    homeView.classList.add("hidden");
    profileView.classList.remove("hidden");
});

backBtn.addEventListener("click", function() {
    chatView.classList.add("hidden");
    homeView.classList.remove("hidden");
});

backBttn.addEventListener("click", function() {
    profileView.classList.add("hidden");
    homeView.classList.remove("hidden");
});

submitBtn.addEventListener("click", function() {
    const messageInput = document.querySelector("#chat-view .text-input");
    const text = messageInput.value.trim();
    if (!text) return;

    sendChatMessage(currentRecipient, text);
    messageInput.value = "";
    chalkIndicator.textContent = "Days inside tally: idle";
});

let selectedGender = "Unspecified";
maleBtn.addEventListener("click", function() {
    selectedGender = "Male";
});
femaleBtn.addEventListener("click", function() {
    selectedGender = "Female";
});

saveProfileBtn.addEventListener("click", function() {
    const nameInput = document.getElementById("profile-name-input");
    const name = nameInput.value.trim();
    if (!name) return;
    const displayName = name || "Unknown";
    const placard = document.getElementById("mugshot-placard");
    placard.textContent = "Inmate: " + displayName + " | " + selectedGender;
    connectAndLogin(displayName);
});

chatInput.addEventListener("keyup", function() {
    const currentText = chatInput.value.trim();
    if (currentText.length > 0) {
        const tallyMarks = "|".repeat(Math.min(currentText.length, 10));
        chalkIndicator.textContent = "Days inside tally: " + tallyMarks + " (carving...)";
    } else {
        chalkIndicator.textContent = "Days inside tally: idle";
    }
});

const callStatus = document.getElementById("call-status");
let isOnWireCall = false;
cupWireCall.addEventListener("click", function() {
    isOnWireCall = !isOnWireCall;
    if (isOnWireCall) {
        callStatus.classList.remove("hidden");
        cupWireCall.textContent = "Hang Up Wire";
    } else {
        callStatus.classList.add("hidden");
        cupWireCall.textContent = "Cup & Wire Call";
    }
});

createChat.addEventListener("click", function() {
    homeView.classList.add("hidden");
    chatView.classList.remove("hidden");
    if (!currentUser) {
        const fallbackName = prompt("Enter your inmate name to connect:") || "inmate1";
        connectAndLogin(fallbackName);
    }
    const newInmate = window.prompt("Enter inmate name:");
    if (newInmate && newInmate.trim()) {
        setChatHeaderRecipient(newInmate.trim());
    }
});
/* Song ngữ Việt / Anh. Tiếng Việt là ngôn ngữ gốc trong mã; `tr("chuỗi tiếng Việt")` trả về bản dịch khi đang
   ở chế độ tiếng Anh. Câu ghép từ nhiều mảnh ("Đã gửi tới " + n + " người…") được dịch theo từng mảnh, nên
   khoá trong từ điển giữ nguyên cả dấu cách ở đầu / cuối. Phần HTML tĩnh được dịch một lần khi trang tải:
   nội dung chữ và các thuộc tính title / placeholder / aria-label trùng với một khoá trong từ điển. */
"use strict";

const EN = {
  // thời gian, danh sách
  "Hôm nay": "Today", "Hôm qua": "Yesterday", "vừa xong": "just now",
  " phút trước": " min ago", " giờ trước": " h ago", " ngày trước": " d ago",
  "Cả nhóm": "Everyone", "cả nhóm": "everyone", "Nhóm": "Groups", "Danh bạ": "Contacts", "Tin nhắn riêng": "Direct messages",
  "Bạn": "You", "bạn": "you", "chính bạn": "yourself", "Bạn: ": "You: ", "Truy cập ": "Last seen ",
  "Chưa có tin nhắn": "No messages yet", "Nhóm mới, gửi lời chào nhé": "New group, say hi", "Bắt đầu trò chuyện": "Start a conversation",
  "Chưa có ai khác online. Khi có người đăng nhập, họ sẽ hiện ở đây. Bấm biểu tượng ＋ để tạo nhóm.":
    "Nobody else is online yet. People show up here when they sign in. Press ＋ to create a group.",
  "Không tìm thấy “": "Nothing found for “",
  // thông báo lỗi
  "Đã ghi nhớ khoá của server (": "Server key pinned (", "Đã kết nối lại với server.": "Reconnected to the server.",
  "Đăng nhập lại thất bại: ": "Sign-in again failed: ",
  "Khoá của server đã thay đổi (có thể bị tấn công man-in-the-middle). Đã từ chối kết nối.":
    "The server key changed (possible man-in-the-middle attack). Connection refused.",
  "Sai mật khẩu.": "Wrong password.", "Mật khẩu cần ít nhất 4 ký tự.": "The password needs at least 4 characters.",
  "Tên người dùng gồm 2–24 ký tự: chữ, số, _ . -": "Usernames are 2–24 characters: letters, digits, _ . -",
  "Người nhận đang offline.": "The recipient is offline.", "File vượt quá giới hạn của server.": "The file exceeds the server limit.",
  "File bị lỗi hoặc truyền chưa đủ.": "The file is corrupted or incomplete.",
  "Tài khoản này vừa đăng nhập ở nơi khác.": "This account just signed in somewhere else.",
  "Server từ chối file này.": "The server rejected this file.", "Đã dừng gửi.": "Upload stopped.",
  "Khoá của người nhận đã thay đổi. Đã từ chối kết nối P2P.": "The recipient's key changed. Peer-to-peer connection refused.",
  "Không kết nối trực tiếp (P2P) được tới người nhận. Kiểm tra firewall / mạng LAN.":
    "Could not connect directly (P2P) to the recipient. Check the firewall / LAN.",
  "Bạn không còn là thành viên của nhóm này.": "You are no longer a member of this group.",
  "Chỉ trưởng nhóm mới xoá được thành viên.": "Only the group owner can remove members.",
  "Nhóm cần có tên và ít nhất một thành viên khác.": "A group needs a name and at least one other member.",
  "Chỉ thu hồi được tin của chính bạn.": "You can only unsend your own messages.",
  "Chỉ thu hồi được tin gửi trong vòng 24 giờ.": "Messages can only be unsent within 24 hours.",
  "Không tìm thấy tin nhắn (có thể chưa lưu trên server).": "Message not found (it may not be saved on the server yet).",
  "File không còn trên máy này nên không chuyển tiếp được.": "The file is no longer on this computer, so it cannot be forwarded.",
  "Chưa kết nối tới server.": "Not connected to the server.",
  // dòng hệ thống của nhóm, nhắc tên
  " đã nhắc đến bạn trong ": " mentioned you in ", " đã tạo nhóm “": " created the group “", " cùng ": " with ",
  " đã đổi tên nhóm thành “": " renamed the group to “", " đã thêm ": " added ", " vào nhóm": " to the group",
  " đã xoá ": " removed ", " khỏi nhóm": " from the group", " đã rời nhóm": " left the group", " đã cập nhật nhóm": " updated the group",
  "Tin nhắn đã được thu hồi": "Message unsent", "Tệp ": "File ", "đang soạn tin…": "typing…",
  // đầu cuộc trò chuyện, ô soạn tin
  " người đang online": " people online", "Chỉ có bạn đang online": "Only you are online", " thành viên · ": " members · ",
  " đang online": " online", "Đang online · ": "Online · ", "Đang offline": "Offline", "Đang chờ kết nối…": "Waiting for connection…",
  "Nhắn cho ": "Message ", " (nhận khi họ đăng nhập lại)": " (delivered when they sign in)",
  "Nhắn hoặc gửi file cho cả nhóm · @ để nhắc tên": "Message or send a file to everyone · @ to mention",
  "Nhắn tới ": "Message ", " · @ để nhắc tên": " · @ to mention", " đang offline": " is offline", " (truy cập ": " (last seen ",
  ". Tin nhắn và file vẫn được gửi; họ sẽ thấy khi đăng nhập lại.": ". Messages and files are still sent; they will see them when they sign in.",
  // trạng thái tin
  "Đang gửi…": "Sending…", "Chưa gửi được": "Not sent", "Đã gửi": "Sent",
  "Đã lưu · người offline sẽ thấy khi đăng nhập": "Saved · offline people will see it when they sign in",
  "Đã gửi tới ": "Sent to ", "Đã xem": "Seen", "Đã nhận": "Delivered", "Đã xem bởi ": "Seen by ", " và ": " and ",
  " người": " others", " người khác": " others", "Gửi lại": "Retry", "Đã chuyển tiếp": "Forwarded",
  "Trả lời": "Reply", "Thích": "Like", "Thả tim": "Love", "Thêm": "More", "Thêm thao tác": "More actions",
  // thẻ file
  "Không gửi được": "Failed", "Sẽ gửi khi người nhận online": "Will send when the recipient is online",
  "Đang chờ người gửi truyền file": "Waiting for the sender to transfer the file", "Đã gửi vào nhóm ": "Sent to the group · ",
  "Đã gửi ": "Sent · ", "Đã nhận ": "Received · ", "Đang chuẩn bị… ": "Preparing… ", " · còn ": " · ", " phút": " min left",
  " giây": " s left", "Đang gửi ": "Sending ", "Đang nhận ": "Receiving ", "Huỷ gửi": "Cancel upload", "Tải về": "Download", "Tải ": "Download ",
  // khung chat trống, ghim, menu
  "Chưa có tin nhắn nào": "No messages yet", "Chào mừng tới ": "Welcome to ", "Trò chuyện riêng với ": "Private chat with ",
  "Gửi lời chào hoặc thả file vào đây. Người đang offline vẫn nhận được khi đăng nhập lại.":
    "Say hello or drop a file here. Offline people still get it when they sign in.",
  "Chỉ thành viên nhóm mới thấy tin nhắn và file ở đây. Gõ @ để nhắc tên một thành viên.":
    "Only group members see messages and files here. Type @ to mention a member.",
  "Tin nhắn và file ở đây chỉ gửi tới ": "Messages and files here go only to ", ", kể cả khi họ đang offline.": ", even when they are offline.",
  " tin mới": " new", "Không tìm thấy tin nhắn gốc trong cuộc trò chuyện này.": "The original message is not in this conversation.",
  "Tin nhắn đã ghim": "Pinned message", "Xem tất cả tin đã ghim": "Show all pinned messages", "Bỏ ghim": "Unpin", "Thả ": "React ",
  "Chuyển tiếp": "Forward", "Ghim tin nhắn": "Pin message", "Sao chép": "Copy", "Đã sao chép.": "Copied.", "Không sao chép được.": "Could not copy.",
  "Thu hồi": "Unsend", "Xoá ở phía tôi": "Delete for me", "Thu hồi tin nhắn này với mọi người?": "Unsend this message for everyone?",
  "Trả lời ": "Replying to ", " đang soạn tin…": " is typing…", "Không có kết quả": "No results",
  // bảng tệp + đường truyền
  "Tất cả tệp đã chia sẻ": "All shared files", "Tệp trong cuộc trò chuyện": "Files in this conversation",
  "Chưa có tệp nào. Kéo thả file vào khung chat để gửi.": "No files yet. Drag a file into the chat to send it.",
  "nhóm ": "group ", "Bạn gửi ": "You sent to ", " gửi ": " sent to ", " · lỗi": " · failed", " · chờ gửi": " · queued", " · đang truyền": " · in transit",
  "Đã kết nối": "Connected", "Đang kết nối…": "Connecting…", "Đang kết nối lại…": "Reconnecting…", "Chưa kết nối": "Not connected",
  "Kết nối ổn định, đang mã hoá AES-256-GCM.": "Connection stable, encrypted with AES-256-GCM.", "Mất kết nối": "Disconnected",
  ". Đang thử kết nối lại, tin nhắn chưa gửi sẽ không được giữ.": ". Reconnecting; unsent messages will not be kept.",
  "Tin nhắn dài tối đa ": "Messages can be at most ", " ký tự.": " characters.", ": file rỗng.": ": empty file.",
  ": vượt giới hạn ": ": exceeds the ", " của server.": " server limit.", "Mất kết nối tới ứng dụng khách.": "Lost connection to the client app.",
  "Đã huỷ gửi.": "Upload cancelled.", "File quá lớn.": "File too large.", "Gửi file thất bại.": "File upload failed.",
  "Gửi vào chat chung": "Send to everyone", "Gửi vào nhóm ": "Send to group ", "Gửi tới ": "Send to ", "Chuyển tiếp tới…": "Forward to…",
  "Tệp: ": "File: ", "Đã chuyển tiếp tới ": "Forwarded to ",
  // nhóm
  "Thông tin nhóm": "Group info", "Tạo nhóm": "New group", "Thêm thành viên": "Add members", "Chọn thành viên": "Choose members",
  "Lưu": "Save", " thành viên": " members", " (bạn)": " (you)", "Trưởng nhóm": "Owner", "Xoá": "Remove", "Xoá ": "Remove ",
  " khỏi nhóm?": " from the group?", "Không tìm thấy người dùng này.": "No such user.", "Không còn ai để thêm.": "Nobody left to add.",
  "Đang online": "Online", "Hãy đặt tên nhóm.": "Please name the group.", "Chọn ít nhất một thành viên.": "Choose at least one member.",
  "Rời nhóm “": "Leave the group “", "”? Bạn sẽ không còn thấy tin nhắn của nhóm.": "”? You will no longer see its messages.",
  "Bạn không còn ở trong nhóm “": "You are no longer in the group “", " đã ghim một tin nhắn.": " pinned a message.",
  "Bạn đã được thêm vào nhóm “": "You were added to the group “", " vừa gửi file ": " sent the file ", "giao diện": "UI",
  "Đăng nhập": "Sign in", "Đang tìm trong mạng LAN…": "Searching the LAN…", "Không thấy server nào trong LAN.": "No server found on the LAN.",
  // mã hoá đầu cuối
  "Mã hoá đầu cuối": "End-to-end encrypted", "Chưa mã hoá đầu cuối": "Not end-to-end encrypted",
  "Không giải mã được tin nhắn này": "This message could not be decrypted", "Bảo mật cuộc trò chuyện": "Conversation security",
  "Mã bảo mật": "Safety code",
  "Tin nhắn riêng giữa bạn và ": "Messages between you and ",
  " được mã hoá đầu cuối: server chỉ chuyển và lưu bản mã, không đọc được nội dung.":
    " are end-to-end encrypted: the server only relays and stores ciphertext and cannot read them.",
  "Để chắc không ai tráo khoá, hãy so mã dưới đây với người kia (gặp trực tiếp hoặc qua kênh khác). Hai bên phải thấy cùng một dãy số.":
    "To be sure nobody swapped the keys, compare this code with the other person (in person or over another channel). You should both see the same numbers.",
  " chưa có khoá mã hoá đầu cuối (chưa đăng nhập bằng phiên bản mới). Tin nhắn vẫn được mã hoá trên đường truyền nhưng server đọc được.":
    " has no end-to-end key yet (has not signed in with the new version). Messages are still encrypted in transit, but the server can read them.",
  "Chat chung và nhóm được mã hoá trên đường truyền (server đọc được để chuyển cho mọi người). Tên file và nội dung tệp: tệp đi P2P, server không thấy nội dung.":
    "Public and group chats are encrypted in transit (the server reads them to deliver to everyone). Files travel peer-to-peer, so the server never sees their contents, only their names.",
  "Khoá mã hoá đầu cuối của ": "The end-to-end key of ",
  " vừa thay đổi (đổi máy hoặc cài lại). Hãy so lại mã bảo mật.": " just changed (new device or reinstall). Compare the safety code again.",
  "Thông tin cuộc trò chuyện": "Conversation info", "Ngôn ngữ": "Language",
  // HTML tĩnh
  "Chat và gửi file ngay trong mạng nội bộ.": "Chat and send files right on your local network.",
  "Không cần internet, không qua máy chủ bên thứ ba. Mọi gói tin đều được mã hoá.": "No internet, no third-party servers. Every packet is encrypted.",
  "Mỗi tin nhắn đi trên một luồng riêng: một gói chậm không chặn các luồng còn lại.": "Each message travels on its own stream: one slow packet never blocks the others.",
  "Máy chủ": "Server", "Tìm trong LAN": "Find on LAN", "Tên người dùng": "Username", "Mật khẩu": "Password",
  "Tên chưa có sẽ được đăng ký tự động với mật khẩu này.": "New usernames are registered automatically with this password.",
  "Tin mới": "New messages", "Thả file để gửi": "Drop a file to send", "Đường truyền": "Connection", "Độ trễ": "Latency",
  "Cửa sổ gửi": "Send window", "Đang trên đường": "In flight", "Gói bị mất": "Packets lost", "Thuật toán": "Algorithm",
  "Gửi file cho ai?": "Send the file to whom?", "Huỷ": "Cancel", "Tên nhóm": "Group name", "Rời nhóm": "Leave group", "Đóng": "Close",
  "Minh hoạ luồng dữ liệu": "Data stream illustration",
  "Năm luồng song song, một gói chậm không làm các luồng khác dừng lại": "Five parallel streams; one slow packet does not stop the others",
  "Cuộc trò chuyện": "Conversations", "Đổi giao diện sáng/tối": "Toggle light/dark theme", "Tìm bạn bè, nhóm": "Search people, groups",
  "Đăng xuất": "Sign out", "Quay lại danh sách": "Back to list", "Tìm tin nhắn": "Search messages", "Xem chi tiết đường truyền": "Connection details",
  "Đường truyền và tệp": "Connection and files", "Tìm tin nhắn trong cuộc trò chuyện": "Search this conversation",
  "Kết quả trước": "Previous result", "Kết quả sau": "Next result", "Đóng tìm kiếm": "Close search", "Tin nhắn": "Messages",
  "Huỷ trả lời": "Cancel reply", "Nhắc tên": "Mention", "Gửi file": "Send file", "Nhập tin nhắn": "Type a message",
  "Nội dung tin nhắn": "Message text", "Biểu tượng cảm xúc": "Emoji", "Gửi (Enter)": "Send (Enter)", "Gửi": "Send",
  "Chọn biểu tượng": "Pick an emoji", "vd: Nhóm dự án": "e.g. Project team", "Tìm tên…": "Search names…", "Xem ảnh": "Image viewer",
};

let LANG = localStorage.getItem("collabnet-lang") || "vi";
{ // ?lang=en|vi trên địa chỉ trang (demo.py dùng) ghi đè và được nhớ lại
  const q = new URLSearchParams(location.search).get("lang");
  if (q === "en" || q === "vi") { LANG = q; localStorage.setItem("collabnet-lang", q); }
  if (q !== null) history.replaceState(null, "", location.pathname + location.hash);   // để nút đổi ngôn ngữ không bị ?lang ghi đè khi tải lại
}

function tr(s) {
  return LANG === "en" && Object.prototype.hasOwnProperty.call(EN, s) ? EN[s] : s;
}

/* Dịch phần HTML tĩnh: lưu chuỗi gốc tiếng Việt vào thuộc tính data-i18n-* để chuyển qua lại nhiều lần. */
function translateStatic(root) {
  const walker = document.createTreeWalker(root || document.body, NodeFilter.SHOW_TEXT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    const raw = n.__vi || n.nodeValue, key = raw.trim().replace(/\s+/g, " ");
    if (!key || !Object.prototype.hasOwnProperty.call(EN, key)) continue;
    n.__vi = raw;
    n.nodeValue = LANG === "en" ? raw.replace(raw.trim(), EN[key]) : raw;
  }
  for (const attr of ["title", "placeholder", "aria-label"]) {
    for (const e of (root || document).querySelectorAll("[" + attr + "]")) {
      const store = "data-vi-" + attr, raw = e.getAttribute(store) || e.getAttribute(attr);
      if (!Object.prototype.hasOwnProperty.call(EN, raw)) continue;
      e.setAttribute(store, raw);
      e.setAttribute(attr, LANG === "en" ? EN[raw] : raw);
    }
  }
  document.documentElement.lang = LANG;
}

function setLang(lang) {
  LANG = lang === "en" ? "en" : "vi";
  localStorage.setItem("collabnet-lang", LANG);
  translateStatic();
}

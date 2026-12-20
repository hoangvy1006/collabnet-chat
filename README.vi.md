# CollabNet

[![tests](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml/badge.svg)](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

[English](README.md) · **Tiếng Việt**

Ứng dụng chat mã hoá đầu cuối trong mạng LAN, gửi file trực tiếp giữa hai máy (P2P), chạy trên **giao thức truyền tải tin cậy tự viết trên nền UDP**: stream độc lập kiểu QUIC, ACK/SACK, phục hồi mất gói, điều khiển tắc nghẽn CUBIC / BBR. Không cần internet, không qua máy chủ bên thứ ba, không dùng framework: Python `asyncio` thuần ở back-end và JavaScript thuần trên trình duyệt.

![Chat nhóm trên CollabNet: trả lời, thả cảm xúc, tin đã ghim, đã xem](docs/screenshot-dark.jpg)

## Điểm nổi bật

- **Giao thức truyền tải riêng trên UDP.** Mỗi tin nhắn chạy trên một stream riêng, nên một gói bị mất hay một file 500 MB đang gửi không làm nghẽn các tin khác (không bị head-of-line blocking). Gồm định dạng gói, ACK chọn lọc, gửi lại, flow control, keep-alive và hai thuật toán tắc nghẽn CUBIC, BBR.
- **Bảo mật mặc định.** Trao đổi khoá X25519 → HKDF → AES-256-GCM cho mọi gói. Server và client có khoá Ed25519; client ghi nhớ khoá server từ lần đầu (TOFU) để phát hiện tấn công man-in-the-middle. Mật khẩu lưu dạng băm PBKDF2 có muối.
- **File P2P.** Byte của file đi thẳng giữa hai client qua cùng lớp transport đã mã hoá; server chỉ giới thiệu hai bên, không thấy nội dung file. Kiểm tra SHA-256 khi nhận; file gửi cho người offline nằm chờ trong outbox của người gửi.
- **Tính năng như ứng dụng nhắn tin quen thuộc (lấy cảm hứng từ Zalo):** trả lời có trích dẫn, thả cảm xúc, thu hồi trong 24 giờ, ghim tin, chuyển tiếp, "đang soạn tin…", "đã nhận / đã xem", "truy cập X phút trước", nhóm tự tạo có quyền trưởng nhóm, tìm tin nhắn không cần gõ dấu, `@nhắc tên`, xem ảnh phóng to.
- **Giao diện web không phụ thuộc thư viện.** Một HTTP/1.1 server nhỏ viết thẳng trên `asyncio` phục vụ giao diện, API JSON và Server-Sent Events. Có giao diện sáng / tối, dùng được trên điện thoại.
- **Có kiểm thử.** Hơn 70 test tự động, gồm các kịch bản end-to-end trên đường truyền mô phỏng mất gói, chạy CI mỗi lần push.

## Kiến trúc

```
 Trình duyệt ──HTTP + SSE──▶ Client (Python) ──UDP :9000, mã hoá──▶ Server (Python)
 frontend/     127.0.0.1     backend/client        │                  backend/server
                                                   └── UDP P2P, mã hoá ──▶ client khác (file)
```

![Sơ đồ kiến trúc](docs/arch.png)

| Thành phần | Cổng | Vai trò |
|---|---|---|
| Server | TCP + UDP **9000** | Bắt tay TCP `HELLO`, xác thực, presence, định tuyến tin nhắn, lịch sử, nhóm |
| Beacon LAN | UDP **9998** | Quảng bá địa chỉ server mỗi 2 giây để client tự tìm |
| Client ↔ client | UDP, cổng ngẫu nhiên | Truyền file P2P |
| Giao diện web | TCP **8080** (mỗi client một cổng) | HTTP + Server-Sent Events cục bộ, chỉ nghe ở `127.0.0.1` |

Chi tiết: [backend/common/protocol.py](backend/common/protocol.py) mô tả mọi thông điệp tầng ứng dụng; thư mục [docs/](docs/) có sơ đồ tuần tự cho [đăng nhập](docs/seq_login.png), [nhắn tin](docs/seq_msg.png), [gửi file](docs/seq_file.png) và [hướng dẫn Wireshark](docs/wireshark_filters.md) để quan sát giao thức trên đường truyền.

### Điều khiển tắc nghẽn khi mất gói

Thông lượng khi gửi 2 MB trên đường truyền mô phỏng RTT 20 ms (`docs/benchmark.py`). CUBIC (dựa trên mất gói) tụt mạnh khi mất gói ngẫu nhiên tăng, còn BBR (dựa trên mô hình băng thông) giữ được phần lớn tốc độ:

![CUBIC và BBR](docs/bench.png)

| Mất gói | CUBIC | BBR |
|---|---|---|
| 0 % | 40,8 Mbps | 37,5 Mbps |
| 1 % | 5,2 Mbps | 21,0 Mbps |
| 3 % | 2,4 Mbps | 16,0 Mbps |
| 5 % | 1,5 Mbps | 13,4 Mbps |

Số đo trên loopback của một laptop Windows, nên chỉ có ý nghĩa so sánh tương đối. Đo lại bằng `python docs/benchmark.py`, vẽ lại biểu đồ bằng `python docs/benchmark.py --plot`.

> **Một lỗi đáng kể.** Trước đây BBR bị kẹt ở ~0,5 Mbps trên Windows. Timer asyncio ở đó thức dậy trễ tới ~15 ms nhưng bộ pacing chỉ bù 2 ms, nên mỗi nhịp timer chỉ thả ra khoảng một gói; BBR đo được tốc độ thấp giả tạo đó, coi là băng thông nút cổ chai và tự khoá mình lại. Giờ pacing bù tối đa một nhịp timer (`PACING_MAX_CREDIT`), và `test_pacing_with_coarse_timer` giả lập timer kiểu Windows trên mọi hệ điều hành để CI bắt được nếu lỗi quay lại.

## Cấu trúc thư mục

```
collabnet-chat/
├── backend/                 mã Python; mọi lệnh chạy từ thư mục này
│   ├── server/              server trung tâm: xác thực, presence, định tuyến, lịch sử, nhóm, cảm xúc…
│   ├── client/              ứng dụng khách: lõi mạng, P2P, outbox, HTTP gateway cục bộ
│   ├── common/              dùng chung: transport UDP, điều khiển tắc nghẽn, mật mã, định dạng gói, giao thức
│   └── tests/               kiểm thử end-to-end, transport, gateway, tính năng
├── frontend/                giao diện web: index.html, app.js, style.css (không framework, không cần build)
├── docs/                    sơ đồ, benchmark, hướng dẫn Wireshark, ảnh chụp màn hình
├── .github/workflows/       CI
└── requirements.txt         chỉ một thư viện: cryptography
```

## Cài đặt và chạy

Cần **Python 3.10+**.

```bash
pip install -r requirements.txt
cd backend

# 1. chạy server
python -m server.server --port 9000

# 2. mỗi người dùng chạy một client (mỗi client một cổng giao diện)
python -m client.main --ui-port 8080 --server 127.0.0.1:9000 --open
python -m client.main --ui-port 8081 --server 127.0.0.1:9000 --open
```

Mở `http://127.0.0.1:8080`, nhập địa chỉ server (hoặc bấm **Tìm trong LAN**), tên và mật khẩu; tên chưa có sẽ được tự đăng ký. Chạy trên nhiều máy thì dùng IP LAN của máy server và mở cổng 9000 (TCP và UDP) trên tường lửa.

Tuỳ chọn hay dùng:

| Tuỳ chọn | Tác dụng |
|---|---|
| `--cc bbr` | Dùng BBR thay cho CUBIC |
| `--sim-loss 0.05 --sim-delay-ms 20` | Mô phỏng mạng xấu (mất 5 % gói, trễ một chiều 20 ms) |
| `--max-file-mb 512` | Giới hạn dung lượng file phía server |
| `--no-beacon` | Tắt tìm server trong LAN |
| `python -m server.reset --dry-run` | Xem trước việc xoá tài khoản và lịch sử (`-y` để xoá thật) |

Dữ liệu chạy (tài khoản, lịch sử, khoá) nằm trong `backend/server_data/` và `backend/client_state_<cổng>/`, không được đưa lên git.

## Kiểm thử

```bash
cd backend
python -m unittest discover -s tests -t .
```

`tests/test_transport.py` có các bài đo thông lượng trên đường truyền mô phỏng mất gói; trên máy đang bận chúng có thể chạy chậm.

## Giấy phép

[MIT](LICENSE). Font Be Vietnam Pro đi kèm dùng giấy phép [SIL Open Font License](frontend/fonts/OFL-LICENSE.txt).

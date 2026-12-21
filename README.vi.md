# CollabNet

[![tests](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml/badge.svg)](https://github.com/hoangvy1006/collabnet-chat/actions/workflows/tests.yml)
[![release](https://img.shields.io/github/v/release/hoangvy1006/collabnet-chat)](https://github.com/hoangvy1006/collabnet-chat/releases/latest)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

[English](README.md) · **Tiếng Việt**

Ứng dụng chat trong mạng LAN, tin nhắn riêng được mã hoá đầu cuối, gửi file trực tiếp giữa hai máy (P2P), chạy trên **giao thức truyền tải tin cậy tự viết trên nền UDP**: stream độc lập kiểu QUIC, ACK/SACK, phục hồi mất gói, điều khiển tắc nghẽn CUBIC / BBR. Không cần internet, không qua máy chủ bên thứ ba, không dùng framework: Python `asyncio` thuần ở back-end và JavaScript thuần trên trình duyệt.

![CollabNet: chat chung, tin nhắn riêng mã hoá đầu cuối, mã bảo mật và giao diện tiếng Việt](docs/demo.gif)

Chạy thử bằng một lệnh: dựng server cùng ba người dùng đã đăng nhập sẵn (alice, bob, carol) và mở cho mỗi người một tab trình duyệt:

```bash
pip install -r requirements.txt
python demo.py --lang vi
```

## Điểm nổi bật

- **Giao thức truyền tải riêng trên UDP.** Mỗi tin nhắn chạy trên một stream riêng, nên một gói bị mất hay một file 500 MB đang gửi không làm nghẽn các tin khác (không bị head-of-line blocking). Gồm định dạng gói, ACK chọn lọc, gửi lại, flow control, keep-alive và hai thuật toán tắc nghẽn CUBIC, BBR. Phát hiện mất gói tự thích nghi với việc gói đến sai thứ tự: khi ACK cho thấy một gói "đã mất" thật ra chỉ đến muộn, transport nới ngưỡng và hoàn tác phản ứng tắc nghẽn (theo tinh thần RACK).
- **Tin nhắn riêng mã hoá đầu cuối.** Mỗi người dùng có một khoá X25519 cố định; tin nhắn riêng được niêm phong bằng AES-256-GCM với khoá dẫn xuất từ khoá của hai người, nên server chỉ chuyển và lưu bản mã. Khoá của người kia được ghim từ lần đầu, đổi khoá thì có cảnh báo, và hai người có thể so một mã bảo mật 30 chữ số. [Chi tiết và giới hạn ở dưới](#mô-hình-bảo-mật).
- **Mã hoá đường truyền.** Trao đổi khoá X25519 → HKDF → AES-256-GCM cho mọi gói, cùng khoá định danh Ed25519 của server mà client ghi nhớ từ lần đầu (TOFU) để phát hiện tấn công man-in-the-middle. Mật khẩu lưu dạng băm PBKDF2 có muối.
- **File P2P.** Byte của file đi thẳng giữa hai client qua cùng lớp transport đã mã hoá; server chỉ giới thiệu hai bên, không thấy nội dung file. Kiểm tra SHA-256 khi nhận; file gửi cho người offline nằm chờ trong outbox của người gửi.
- **Tính năng như ứng dụng nhắn tin quen thuộc (lấy cảm hứng từ Zalo):** trả lời có trích dẫn, thả cảm xúc, thu hồi trong 24 giờ, ghim tin, chuyển tiếp, "đang soạn tin…", "đã nhận / đã xem", "truy cập X phút trước", nhóm tự tạo có quyền trưởng nhóm, tìm tin nhắn không cần gõ dấu, `@nhắc tên`, xem ảnh phóng to.
- **Giao diện web không phụ thuộc thư viện.** Một HTTP/1.1 server nhỏ viết thẳng trên `asyncio` phục vụ giao diện, API JSON và Server-Sent Events. Có tiếng Việt và tiếng Anh, giao diện sáng / tối, dùng được trên điện thoại.
- **Lịch sử bền vững.** Server lưu lịch sử chat trong SQLite (chế độ WAL) và chỉ phát lại cho mỗi người những gì họ được phép xem; lịch sử JSON cũ được chuyển sang ở lần chạy đầu.
- **Có kiểm thử.** 67 test tự động (kịch bản end-to-end trên đường truyền mô phỏng mất gói, transport, mật mã, lưu trữ) cùng ruff, mypy và coverage (khoảng 82 % số dòng), chạy CI mỗi lần push.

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
| 0 % | 39,5 Mbps | 36,6 Mbps |
| 1 % | 4,6 Mbps | 18,5 Mbps |
| 3 % | 2,2 Mbps | 18,8 Mbps |
| 5 % | 1,3 Mbps | 17,7 Mbps |

Số đo trên loopback của một laptop Windows, nên chỉ có ý nghĩa so sánh tương đối. Đo lại bằng `python docs/benchmark.py`, vẽ lại biểu đồ bằng `python docs/benchmark.py --plot`.

> **Một lỗi đáng kể.** Trước đây BBR bị kẹt ở ~0,5 Mbps trên Windows. Timer asyncio ở đó thức dậy trễ tới ~15 ms nhưng bộ pacing chỉ bù 2 ms, nên mỗi nhịp timer chỉ thả ra khoảng một gói; BBR đo được tốc độ thấp giả tạo đó, coi là băng thông nút cổ chai và tự khoá mình lại. Giờ pacing bù tối đa một nhịp timer (`PACING_MAX_CREDIT`), và `test_pacing_with_coarse_timer` giả lập timer kiểu Windows trên mọi hệ điều hành để CI bắt được nếu lỗi quay lại. Toàn bộ câu chuyện: [BBR không thể chạy nhanh hơn 77 KB/s](docs/blog/bbr-windows-pacing.vi.md).

### Tải trên server

`docs/loadtest.py` chạy một tiến trình server và N client, mỗi client gửi 2 tin vào chat chung mỗi giây trong 10 giây. Mỗi tin chat chung được phát tới mọi client còn lại, và mỗi client còn gửi một tin nhắn riêng mã hoá đầu cuối mỗi giây. Độ trễ đo từ lúc gửi tới lúc nhận:

| Client | Lượt giao / giây | Đã giao | Chat chung p50 / p95 | Tin riêng p50 / p95 | Đăng nhập xong |
|---:|---:|---:|---:|---:|---:|
| 10 | 190 | 1.900 / 1.900 | 15 / 26 ms | 19 / 27 ms | 0,5 s |
| 25 | 1.223 | 12.250 / 12.250 | 58 / 101 ms | 63 / 103 ms | 2,7 s |
| 50 | 4.943 | 49.500 / 49.500 | 216 / 416 ms | 238 / 579 ms | 9,8 s |

Mọi client chạy chung một tiến trình Python trên cùng laptop với server, nên ở 50 client chúng tranh CPU với server; hãy xem các số này là cận dưới. Đăng nhập chậm hơn khi đông vì mật khẩu của mỗi tài khoản mới được băm PBKDF2 trên server.

## Mô hình bảo mật

| | Chống người nghe trên mạng | Chống chính server |
|---|---|---|
| Tin nhắn riêng (chữ, trả lời) | ✅ mã hoá đường truyền | ✅ mã hoá đầu cuối |
| Chat chung và nhóm | ✅ mã hoá đường truyền | ❌ server đọc để chuyển cho mọi người |
| File | ✅ mã hoá, đi P2P | ✅ nội dung không qua server (tên và kích thước file thì có) |
| Siêu dữ liệu (ai nói với ai, lúc nào) | ✅ | ❌ |

Cách mã hoá tin nhắn riêng ([backend/common/e2e.py](backend/common/e2e.py)): mỗi người dùng có một khoá X25519 dài hạn chỉ nằm trên máy họ. Người gửi dẫn xuất khoá bằng X25519 + HKDF từ khoá của hai người rồi niêm phong nội dung bằng AES-256-GCM; id tin, người gửi và người nhận được gắn vào dữ liệu xác thực kèm (AAD), nên server không thể đem bản mã sang cuộc trò chuyện khác. Server phân phối khoá công khai; client ghim khoá từ lần đầu và cảnh báo khi khoá đổi. Mã bảo mật giúp hai người xác nhận trực tiếp rằng không ai tráo khoá.

Giới hạn, nói thẳng: cặp khoá là cố định nên **không có forward secrecy giữa các tin nhắn** (khác với double ratchet của Signal); lịch sử của một người chỉ đọc được trên máy giữ khoá của họ; và tin tưởng-từ-lần-đầu nghĩa là lần trao khoá đầu tiên vẫn dựa vào server nếu hai bên không so mã bảo mật.

## Cấu trúc thư mục

```
collabnet-chat/
├── backend/                 mã Python; mọi lệnh chạy từ thư mục này
│   ├── server/              server trung tâm: xác thực, presence, định tuyến, lịch sử, nhóm, cảm xúc…
│   ├── client/              ứng dụng khách: lõi mạng, P2P, outbox, HTTP gateway cục bộ
│   ├── common/              dùng chung: transport UDP, điều khiển tắc nghẽn, mật mã, định dạng gói, giao thức
│   └── tests/               kiểm thử end-to-end, transport, gateway, tính năng
├── frontend/                giao diện web: index.html, app.js, style.css (không framework, không cần build)
├── docs/                    sơ đồ, benchmark, load test, bài viết, hướng dẫn Wireshark, ảnh chụp màn hình
├── demo.py                  demo một lệnh: server + ba client đã đăng nhập
├── packaging/               đóng gói PyInstaller, smoke test, QUICKSTART kèm bản phát hành
├── site/                    trang giới thiệu (GitHub Pages)
├── Dockerfile               image của server; docker-compose.yml đi kèm
├── .github/workflows/       CI: ruff, mypy, test kèm coverage trên Python 3.10 và 3.12
├── pyproject.toml           cấu hình ruff / mypy / coverage
└── requirements.txt         thư viện duy nhất khi chạy: cryptography
```

## Tải về và triển khai

Trang giới thiệu: **https://hoangvy1006.github.io/collabnet-chat/**

| Cách | Bạn nhận được |
|---|---|
| [Bản phát hành mới nhất](https://github.com/hoangvy1006/collabnet-chat/releases/latest) | `collabnet-server` và `collabnet-client` dạng file chạy độc lập cho Windows, Linux, macOS. Không cần cài Python; nhấp đúp vào client là trình duyệt tự mở. |
| Docker | Server dạng image, `ghcr.io/hoangvy1006/collabnet-server` (amd64 và arm64). |
| Mã nguồn | `python demo.py` để chạy thử trên một máy, hoặc làm theo phần [Cài đặt và chạy](#cài-đặt-và-chạy). |

Cách dùng thường gặp trong mạng LAN: chạy server trên một máy luôn bật, mọi người dùng client.

```bash
# server bằng Docker (dữ liệu giữ lại trong volume collabnet-data khi khởi động lại)
docker run -d --name collabnet --restart unless-stopped \
  -p 9000:9000/tcp -p 9000:9000/udp -v collabnet-data:/data \
  ghcr.io/hoangvy1006/collabnet-server
# hoặc: docker compose up -d   (xem docker-compose.yml; trên Linux dùng network_mode: host để "Tìm trong LAN" hoạt động)
```

Mở cổng 9000 cho cả TCP và UDP trên tường lửa của máy server, rồi client kết nối tới `<IP LAN của server>:9000`. File chạy chưa được ký số nên Windows SmartScreen và macOS Gatekeeper sẽ cảnh báo ở lần mở đầu; `QUICKSTART.txt` trong mỗi file zip hướng dẫn cách cho phép.

Bản phát hành do [.github/workflows/release.yml](.github/workflows/release.yml) tạo mỗi khi đẩy tag `v*`: build file chạy trên cả ba hệ điều hành, chạy [packaging/smoke_test.py](packaging/smoke_test.py) với từng bản (server, hai client, một tin nhắn mã hoá đầu cuối), đẩy image Docker và đăng bản phát hành. Tự build file chạy: `pip install pyinstaller && python packaging/build.py`.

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

Dữ liệu chạy (tài khoản, lịch sử SQLite, khoá) nằm trong `backend/server_data/` và `backend/client_state_<cổng>/`, không được đưa lên git.

Nút ngôn ngữ (EN / VI) ở thanh bên chuyển giữa tiếng Việt và tiếng Anh.

## Kiểm thử

```bash
cd backend
python -m unittest discover -s tests -t .
```

`tests/test_transport.py` có các bài đo thông lượng trên đường truyền mô phỏng mất gói; trên máy đang bận chúng có thể chạy chậm.

Lint, kiểm tra kiểu và coverage giống CI:

```bash
pip install -r requirements-dev.txt
ruff check .
mypy                                   # kiểm tra kiểu backend/common (transport, mật mã, điều khiển tắc nghẽn)
cd backend && coverage run --rcfile=../pyproject.toml -m unittest discover -s tests -t . && coverage report --rcfile=../pyproject.toml
```

## Giấy phép

[MIT](LICENSE). Font Be Vietnam Pro đi kèm dùng giấy phép [SIL Open Font License](frontend/fonts/OFL-LICENSE.txt).

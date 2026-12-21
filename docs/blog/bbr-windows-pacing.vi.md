# BBR không thể chạy nhanh hơn 77 KB/s

*[English](bbr-windows-pacing.md)*

CollabNet có tầng truyền tải tin cậy riêng chạy trên UDP, với hai thuật toán điều khiển tắc nghẽn: CUBIC và
BBR. Trên Windows, BBR chuyển một file 2 MB với tốc độ khoảng **0,5 Mbps** trên đường loopback mà CUBIC chạy
được 40 Mbps. Không lỗi, không mất gói, không test nào đỏ. Chỉ chậm, và lần nào cũng chậm y như nhau.

Bài này giải thích vì sao. Tóm gọn: một hằng số 2 ms gặp một timer 15,6 ms, và BBR tin vào những gì nó đo được.

## Bên gửi dàn đều gói tin như thế nào

BBR không gửi cả cửa sổ tắc nghẽn một lúc. Nó dàn gói ra theo *pacing rate*, xấp xỉ băng thông nút cổ chai
mà nó ước lượng. Sau mỗi gói, bên gửi đẩy "thời điểm được gửi tiếp" lên:

```python
pacing_next = max(pacing_next, now - PACING_MAX_CREDIT) + size / rate
```

Nếu bên gửi rảnh một lúc, `now` vượt qua `pacing_next` và bên gửi được tích "tín dụng": được gửi dồn một
loạt ngắn để bắt kịp. `PACING_MAX_CREDIT` giới hạn loạt đó, để một khoảng rảnh dài không biến thành một đợt
gửi dồn lớn. Mình đặt nó **2 ms**, nghĩ là đã rộng rãi: ở 40 Mbps, 2 ms là mười gói.

Khi có dữ liệu nhưng pacer bảo "chưa tới lúc", bên gửi hẹn một timer asyncio ở `pacing_next` rồi ngủ.

## Windows làm gì với cái timer đó

Trên Linux, `loop.call_at()` thức dậy lệch chưa tới một mili giây. Trên Windows, event loop mặc định thức
theo nhịp timer của hệ thống, mặc định **15,6 ms**. Hẹn "0,3 ms nữa" thì khoảng 15 ms sau mới chạy.

Một vòng diễn ra thế này:

1. Pacer muốn gửi gói tiếp sau 0,3 ms và hẹn timer.
2. Timer chạy sau 15,6 ms. Bên gửi đã trễ lịch 15,3 ms.
3. Nó chỉ được tính 2 ms trong số đó làm tín dụng. Ở tốc độ đang pacing, 2 ms tín dụng là khoảng một gói.
4. Nó gửi đúng một gói rồi hẹn timer tiếp, timer lại chạy sau 15,6 ms.

Một datagram 1.200 byte mỗi nhịp 15,6 ms là **77 KB/s**, bất kể đường truyền thật chở được bao nhiêu.

## Vì sao BBR biến nó thành vĩnh viễn

CUBIC thoát được. Pacing rate của CUBIC lấy từ cửa sổ tắc nghẽn (cwnd / RTT), và cửa sổ cứ lớn dần chừng
nào ACK còn về mà không mất gói. Tốc độ cao hơn thì 2 ms tín dụng ứng với nhiều gói hơn mỗi nhịp, nên CUBIC
tự leo ra khỏi hố. BBR thì dựa trên mô hình. Mỗi ACK cho một *mẫu tốc độ giao hàng*: bên kia nhận bao nhiêu
byte trong bao lâu. Ước lượng băng thông nút cổ chai của BBR là giá trị lớn nhất của các mẫu đó trong
khoảng 10 vòng RTT gần nhất, và pacing rate là bội số của ước lượng đó.

Thế là vòng lặp khép kín:

- timer giới hạn việc gửi ở 77 KB/s,
- nên bên nhận nhận được 77 KB/s,
- BBR đo được 77 KB/s và kết luận nút cổ chai là 77 KB/s,
- rồi đặt pacing rate theo con số đó.

Pha ProbeBW của BBR thỉnh thoảng có pacing ở 1,25 lần ước lượng để dò thêm băng thông. Nhưng 1,25 lần của
"một gói mỗi nhịp" vẫn là một gói mỗi nhịp, vì giới hạn nằm ở timer chứ không ở tốc độ. Lần dò nào cũng
không thấy gì thêm, và ước lượng không bao giờ tăng. Bên gửi không hề bị tắc nghẽn; nó đang đo chính cái
timer của mình.

## Cách sửa

Cho pacer bù trọn một nhịp timer bị trễ:

```python
# Timer asyncio trên Windows chỉ chính xác ~15,6 ms. Nếu chỉ bù 2 ms thì mỗi nhịp timer gửi được ~1 gói
# (~77 KB/s), BBR đo lại chính tốc độ đó và kẹt. 20 ms phủ trọn một nhịp; cwnd vẫn giới hạn lượng byte đang bay.
PACING_MAX_CREDIT = 0.02
```

Giờ khi timer trễ 15 ms, bên gửi được gửi một lượt lượng gói ứng với 15 ms. Tính trung bình trên một nhịp,
tốc độ khớp với pacing rate mong muốn, nên mẫu tốc độ của BBR lại phản ánh đúng đường truyền. Loạt gửi dồn
vẫn bị cửa sổ tắc nghẽn chặn trên, nên 20 ms tín dụng không làm ngập mạng.

Kết quả trên cùng máy Windows, file 2 MB qua đường mô phỏng RTT 20 ms:

| | trước | sau |
|---|---:|---:|
| BBR, không mất gói | 0,56 Mbps | 37,5 Mbps |

## Để CI bắt được lỗi trên Linux

Lỗi chỉ hiện trên Windows, còn CI chạy Ubuntu, nơi timer chính xác. Một test regression mà trên Linux kiểu gì
cũng qua thì chẳng chứng minh được gì. Nên test này bắt timer Linux cư xử như Windows: bọc `call_at` của
event loop để mọi timer trễ thêm 15,6 ms, rồi gửi 500 KB bằng BBR.

```python
async def test_pacing_with_coarse_timer(self):
    loop = asyncio.get_running_loop()
    orig = loop.call_at
    loop.call_at = lambda when, cb, *args, context=None: orig(when + 0.0156, cb, *args, context=context)
    try:
        dt, s = await self._bulk("bbr", 0.0, 0.0, 500_000)
    finally:
        del loop.call_at
    self.assertLess(dt, 12.0)        # code cũ: ~28 s, đã sửa: ~3 s
```

Với `PACING_MAX_CREDIT = 0.002`, test chạy khoảng 28 giây và trượt. Đã sửa thì khoảng 3 giây.

## Rút ra được gì

- **Bộ điều khiển vòng kín có thể "học" luôn lỗi của bạn.** BBR làm đúng thiết kế: đo tốc độ giao hàng và
  tin vào nó. Khi chính bên gửi là nút cổ chai, mô hình học trung thành giới hạn của bên gửi và giữ nguyên.
- **Hằng số "rộng rãi" phụ thuộc nền tảng.** 2 ms là mười gói trên đường nhanh nhưng chưa tới một nhịp timer
  Windows. Tín dụng pacing phải ít nhất bằng độ phân giải của timer.
- **Giả lập nền tảng thay vì chỉ thử trên nó.** Vá `call_at` tốn một dòng, và lần chạy CI nào cũng kiểm tra
  được cách timer trên Windows hoạt động.

## Tái bút: lỗi thứ hai benchmark tìm ra

Khi BBR đã chạy hết tốc độ, benchmark có jitter lộ ra một vấn đề khác. Với jitter 4 ms và không mất gói nào,
khoảng một phần tư số gói bị coi là mất và gửi lại, vì gói nào bị ba gói sau vượt mặt là bị tính mất. Giờ tầng
truyền tải phát hiện các lần mất *giả* này (ACK về cho một gói đã bị coi là mất), nới ngưỡng sai thứ tự, và
hoàn tác phản ứng tắc nghẽn, theo hướng của RACK và các heuristic xử lý sai thứ tự của Linux. Trên một lượt
truyền 1 MB, lượng gửi lại thừa giảm từ 18–27% xuống 5–8%; `test_reordering_is_not_loss` kiểm tra việc này.

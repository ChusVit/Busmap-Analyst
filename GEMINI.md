# GEMINI.md — Luật bắt buộc cho agent viết code trong repo này

Đây là đồ án học thuật (CO5135 Big Data, HCMUT). Kế hoạch tổng nằm ở `PLAN.md`. Đọc `PLAN.md` trước khi làm bất cứ việc gì.

## Luật không được vi phạm

1. **Không bịa số.** Không viết số liệu phân tích (tốc độ, %, MAE, F1, số bản ghi, throughput, thời gian chạy, số cụm…) trực tiếp vào code backend, frontend, report hay slides. Mọi con số phải được một script trong repo tính ra, ghi vào `results/` kèm block `_meta` (xem `PLAN.md` §5).
2. **Không giả lập để lấp chỗ trống.** Step nào không chạy được (thiếu dữ liệu, lỗi Java/Spark, hết RAM…) thì **dừng và báo FAIL kèm log thật**. Không thay bằng dữ liệu random, công thức tay hay "simulation mode".
3. **Dữ liệu tổng hợp (synthetic) chỉ được đặt trong `tests/fixtures/`**, chỉ dùng cho unit test, và phải ghi rõ là synthetic.
4. **Chỉ làm Step đang được giao.** Không thêm tính năng ngoài plan, không refactor phần không liên quan, không "làm luôn" Step sau.
5. **Tham số lấy từ `config/project.yaml`** (ngày train/test, ngày sự kiện, ngưỡng, đường dẫn). Không hardcode trong script.
6. **Chống leakage:** free-flow, historical profile và mọi thống kê dùng làm feature/baseline chỉ được tính trên tập train. Không dùng `lag()`/`lead()` theo thứ tự dòng cho chuỗi thời gian có khoảng trống. Join theo `global_slot ± k`.
7. **Không tuyên bố đã dùng kỹ thuật chưa có code** (K-Means, PageRank, GraphX, thời tiết…) ở bất kỳ đâu: UI, README, report.
8. **Kết thúc mỗi Step bằng STEP REPORT** theo mẫu `PLAN.md` §6: dán lệnh đã chạy và output thật (trích log), không diễn giải lại bằng lời. Nếu gate fail, ghi rõ FAIL.
9. Không commit `data/raw`, `data/lake`, `.env`, model lớn.

## Bài học từ các lần review (đọc trước mỗi Step, reviewer bổ sung sau mỗi lần FAIL)

Mỗi dòng gồm: lỗi đã gặp → cách phát hiện → việc phải làm từ nay.

1. **Số không có nguồn** (Phase 1: "~52 ngày", bbox 107.05/11.20). Phát hiện bằng cách so tự động từng số trong báo cáo với JSON. → Mọi số trong báo cáo phải copy từ output; không có nguồn thì ghi "—".
2. **Khái quát từ mẫu nhỏ** (`.limit(20)` lấy trúng 2 xe, rồi kết luận "toàn bộ ở Lào Cai"). Phát hiện bằng cách quét toàn bộ dữ liệu theo từng xe. → Thống kê trên toàn bộ dữ liệu; nếu phải lấy mẫu thì lấy phân tầng (theo xe, theo ngày).
3. **So sánh số thực sau khi ép kiểu sang chuỗi** (ra "30% xung đột" giả). Phát hiện bằng cách xem vài cặp cụ thể. → Làm tròn trước khi so sánh; luôn in ra vài ví dụ thật cho mỗi bất thường.
4. **Ngưỡng tuyệt đối và làm tròn theo giờ** (`< 1000` sót outage 21/04; mask theo giờ sót các slot biên). Phát hiện bằng cách soi theo phút. → Dùng ngưỡng tương đối so với baseline; xét cả số ping lẫn số xe; mask theo slot phân tích, có đệm guard.
5. **Mẫu số không nhất quán** (polygon tính trên dữ liệu dedup, toàn TP tính trên raw). → Tử số và mẫu số phải cùng một tập dữ liệu và cùng một bộ lọc.
6. **Giải thích nguyên nhân mà không kiểm** ("do shard chồng thời gian" nhưng 94% là cùng shard; "xe có chu kỳ gửi nhanh" nhưng median dt vẫn 10 s). Phát hiện bằng cách tự đo lại đúng giả thuyết đó. → Mọi câu "do X" phải kèm một con số kiểm chứng X; chưa kiểm thì ghi "giả thuyết".
7. **Gate PASS rỗng** (G3 xét 0 ngày mà vẫn trả `True`). → Gate nào có tập xét rỗng thì phải FAIL; luôn in ra số phần tử đã được xét.
8. **Test kiểm bản sao, không kiểm code chạy thật** (R1/R2, cell, slot, dwell viết inline trong batch job). Phát hiện bằng grep xem batch job import hàm nào. → Mỗi quy tắc chỉ có một bản cài đặt trong `pipelines/common/`; batch job và test cùng gọi hàm đó.
9. **Chọn con số đẹp** (chỉ nêu r = 0.9504 trên tập lọc nhiều nhất, bỏ qua r = 0.9298). → Nêu mọi biến thể đã tính, ghi rõ tập dữ liệu của từng con số.
10. **Viết "đã kiểm / giống hệt 100%" khi chưa so sánh thật.** → Chỉ dùng chữ "đã kiểm" khi có output so sánh; còn lại ghi "tương đương về logic".
11. **Runtime bị tính cả thời gian máy sleep.** → Chạy với `caffeinate -i`; chỉ báo runtime của lần chạy không bị ngắt.
12. ✅ **Nên tiếp tục làm:** báo FAIL trung thực kèm trace thật, và dừng lại hỏi khi quy tắc chưa rõ (S1.1b, S2.1). Đây là cách làm đúng.
13. **Tỷ số có hai vế khác mức tổng hợp** (PLAN cũ: `v_ff` từ `v_seg` ~10 s, nhưng `r = v_sm` cell-slot / `v_ff`; % kẹt lệch 11.5% so với 7.5%). Phát hiện bằng cách tính `r` theo cả hai cách rồi so. → Mọi tỷ số/so sánh: tử và mẫu phải cùng đơn vị đo và cùng mức tổng hợp; khi nghi ngờ thì tính cả hai cách và báo chênh lệch.
14. **Trung bình không trọng số dễ bị đọc sai** (`mean v_sm` của các cell-slot là 23.96 km/h, còn tốc độ toàn mạng là 18.38 km/h; trung bình bị các ô ngoại thành ít xe kéo lên). → Khi đưa vào report, nêu rõ là trung bình theo cell-slot hay theo Σdist/Σdt; con số "tốc độ thành phố" phải dùng Σdist/Σdt.
15. ✅ **Nên tiếp tục làm:** chứng minh refactor bằng hồi quy số liệu (S2.3b: diff JSON chỉ khác `_meta`, 0 dòng lệch).
16. **Ngưỡng lọc phụ thuộc vào chính biến cần đo** (lọc `total_dt ≥ 60 s` ưu tiên slot chậm, vì xe chậm ở lâu trong ô hơn; `v_ff` bị kéo xuống 3–9%). Dấu hiệu đã có ngay trong bảng độ nhạy: `v_ff` giảm đơn điệu khi tăng ngưỡng, nhưng không được nêu ra. → Khi kết quả trôi đơn điệu theo ngưỡng, phải nghi ngờ thiên lệch chọn mẫu: so trên **cùng tập đối tượng** và kiểm tỷ lệ giữ lại theo từng dải giá trị của biến cần đo.
17. **Chỉ đếm số ô mà không có trọng số** ("2,532 ô không có v_ff" nghe nghiêm trọng, nhưng các ô có `v_ff` chiếm 96.9% bus-km). → Mỗi số về độ phủ phải đi kèm con số có trọng số (bus-km hoặc số cell-slot).
18. ✅ **Nên tiếp tục làm:** chống leakage đúng cách (lọc partition ngay khi đọc + assert + test chặn ngày ngoài train), và không tự điền median toàn thành phố khi thiếu dữ liệu.
19. **Hai tỷ lệ đặt cạnh nhau nhưng khác miền** (S3.3: tỷ lệ (i) tính trên mọi giờ, mọi ô, gồm cả ngày biên; còn (ii) chỉ tính ô có `v_ff`, giờ phục vụ, ngày đủ. Cùng miền thì (i) là 74.6%, không phải 71.1%). → Tử và mẫu của mọi tỷ lệ cần so sánh phải cùng miền; ghi miền ngay cạnh con số. *(Lặp lại bài học 5.)*
20. **Lặp lại bài học 16 và 6.**
    - Bảng độ nhạy cho thấy % r < 0.4 giảm đều (7.6 → 6.0 → 5.3) khi tăng ngưỡng quãng đường, nhưng báo cáo không nêu. Lý do thật là slot mỏng thiên chậm 14%.
    - Báo cáo ghi "Milestone khác do khác cách làm sạch và tập ô" mà không có số nào kiểm.
    → Trước khi gửi STEP REPORT, rà lại từng bảng độ nhạy và từng câu "do X" theo bài học 6 và 16.

21. **Dẫn số từ "PLAN.md Facts" vào báo cáo** (Phase3-Report dẫn 14% / 26.8% từ Facts, nhưng đó là số reviewer tự tính ngoài repo). → Facts trong PLAN chỉ là định hướng. Số đưa vào báo cáo phải do một script trong repo sinh ra và nằm trong `results/`; chưa có script thì viết script (S3.4) rồi mới dẫn.
22. ✅ **Nên tiếp tục làm:** sửa đủ và đúng từng mục được giao, ghi miền ngay cạnh mỗi tỷ lệ, và ghi rõ "CHƯA KIỂM" cho giả thuyết (S3.3b).
23. **Xếp hạng không có ngưỡng mẫu tối thiểu** (`congestion_by_cell`: 10/20 ô "kẹt nhất" chỉ có 1–3 slot, < 1 bus-km, nên "100% kẹt" là nhiễu). → Mọi bảng top-N phải có ngưỡng mẫu tối thiểu lấy từ config, và in n cạnh mỗi giá trị.
24. **Gate qua sát nút mà vẫn trình bày như kết quả mạnh** (đáy sáng 7h chỉ thấp hơn 9h đúng 0.01 km/h; tính theo từng ngày thì 7h chỉ là đáy ở 18/33 ngày). → Luôn báo khoảng chênh so với phương án đứng thứ hai, và độ vững theo đơn vị độc lập (từng ngày).
25. **Giá trị phi lý lọt qua không ai thấy** (`v_ff` = 2.2 km/h ở ô bến xe). → Với mọi đại lượng mới, in min/max và xem tận mắt các giá trị cực trị, rồi đặt ngưỡng hợp lý (sanity bound) hoặc gắn cờ.
26. ✅ **Nên tiếp tục làm:** S3.4 tái tạo đủ 5 khối bằng chứng với sai lệch ≤ 5.1%; số tham chiếu chỉ dùng trong khối so sánh; `git_sha` được chốt một lần cho mọi file của cùng một lần chạy.
27. **Tự trừ tay các hiệu số trong báo cáo** (Phase4-Report có 7 hiệu số như `+1.2529 km/h`, `+0.4257` điểm % do tự tính; lần này đều đúng). → Hiệu số và tỷ lệ phần trăm thay đổi dùng trong báo cáo phải do script ghi vào JSON (các trường `delta_*`); báo cáo chỉ chép lại.
28. **Ô xếp hạng cao có `v_ff` từ nguồn khác** (top-20 có 10% ô dùng fallback, trong khi toàn bộ ô đủ điều kiện chỉ có 2.1%; đó chính là hạng 1 và hạng 3). → Bảng xếp hạng phải có cột `ff_source`, kèm một bản xếp hạng chỉ dùng ô `free_flow_hours` để kiểm độ vững.

29. **Ngày đối chứng không được kiểm xem có "sạch" không** (RQ4 dùng 20/04 làm đối chứng cho 27/04, và 23/04 cho 30/04. Cả hai đều nằm trong đợt xe buýt tránh polygon cả ngày, kéo dài 18–30/04). Phát hiện bằng test placebo: coi 20/04 là sự kiện giả thì 28 ô polygon "mất lượt". → Trước khi dùng một ngày làm đối chứng, vẽ chuỗi theo ngày của đại lượng ở vùng treatment trên toàn kỳ dữ liệu, và chạy placebo cho từng ngày đối chứng.
30. **CI bootstrap trên 4–5 ngày đối chứng được trình bày như độ bất định thật** (CI rộng ±1 km/h, nhưng DiD placebo của tối thứ Sáu dao động tới ±3 km/h). → Khi có ít ngày đối chứng, báo phân bố placebo và thứ hạng của ngày sự kiện. Ghi rõ CI bootstrap chỉ phản ánh sai số của trung bình nhóm đối chứng.
31. **Nhãn không khớp thành phần dữ liệu** ("lễ 30/04–01/05", nhưng 30/04 chỉ góp 7,599/68,843 cell-slot vì khung cấm và outage; thực chất là 01/05). → Với mọi nhóm nhiều ngày, in số mẫu theo từng ngày, rồi đặt nhãn theo đúng phần đóng góp.
32. **So sánh % tăng trên hai mức nền khác nhau** (hotspot +27.9% so với toàn mạng +18.4%, nhưng tính theo km/h thì hotspot tăng ít hơn: +2.73 so với +3.34). → Báo cả mức tăng tuyệt đối, mức tăng % và phút/km. Không kết luận "tăng nhiều hơn" khi các thước đo cho kết quả ngược nhau.
33. ✅ **Nên tiếp tục làm:** reviewer tính lại bằng duckdb và khớp tuyệt đối toàn bộ RQ3 (13,309,209 lượt; 47,218.09 / 52,664.94 / 57,230.98 bus-h; top-20 trùng 20/20). S4.1c rerun không đổi số cũ nào. Jaccard theo tuần thấp vẫn được báo thẳng. Gate detour tách riêng 3 ngày không lễ. *(Nhắc lại bài học 6: câu "tỷ lệ thổi phồng vẫn đồng nhất (+8.17%)" chưa được kiểm; khi giữ ô terminal, tỷ lệ là 9.4%.)*
34. **Lấy trung bình số đếm trên các ngày có độ phủ khác nhau** (hiệu ứng (a) gộp 21/04 và 24/04, hai ngày chỉ có 23–28/64 slot sạch. Kết quả "vành đai −8.5% lượt" thật ra là +7.9%, vì phần còn lại cũng "giảm" 10.8%). Phát hiện bằng cách nhìn thay đổi của vùng đối chứng (rest) ngay bên cạnh. → Với số đếm (lượt, bus-km, số ô), loại các ngày có outage trong khung xét, hoặc chuẩn hóa theo vùng đối chứng (tỷ số của tỷ số). Luôn in thay đổi của vùng đối chứng cạnh con số chính. *(Lặp lại bài học 5.)*
35. **Phân tách hiệu ứng nhưng các thành phần đo ở khung giờ khác nhau** ((a) đo 05–20h, còn (b) và tổng đo theo khung sự kiện, nên (a) + (b) ≠ tổng). → Mọi thành phần phải đo cùng khung giờ, cùng định nghĩa vùng; in kiểm tra `a + b ≈ tổng`.
36. **Báo "hạng 1/6" mà không nói giới hạn của nó** (với 5 ngày placebo, p nhỏ nhất có thể đạt là 1/6 ≈ 0.17; 18/04 và 25/04 dùng chung một tập placebo nên không độc lập. Với 27/04 (b) chỉ có 2 ngày đối chứng, CI bootstrap không có nghĩa). → Ghi p nhỏ nhất có thể đạt, các sự kiện nào không độc lập, và bỏ CI khi số đối chứng < 4.
37. ✅ **Nên tiếp tục làm:** tự phát hiện đúng chế độ phân luồng 13 ngày; placebo khớp tới 2 chữ số thập phân với bản tính độc lập của reviewer; độ nhạy RQ1/RQ3 có đủ `delta_*`; nhóm ngày lễ in n theo từng ngày và báo cả km/h, % và phút/km. *(Lưu ý nhỏ: ngưỡng phát hiện chế độ lấy median "trước chế độ" theo ngày bắt đầu trong config, nên có tính vòng lặp. Hãy dùng median của toàn kỳ.)*
38. **Chép sai số vào báo cáo** (Phase5-Report ghi `322,300` lượt và `4,234.67` bus-h cho ngày 01/04 gồm ô terminal; JSON ghi `315,439` và `4,168.14`). Phát hiện bằng cách so tự động 509 số trong báo cáo với `results/`. → Sinh các bảng số trong report bằng script đọc thẳng từ JSON, không gõ tay. *(Lặp lại bài học 1.)*
39. **Baseline bị đặt lệch thời điểm** (Historical dùng hist ở slot t để dự báo t+h; đặt đúng ở slot đích thì MAE +30 phút giảm từ 0.1305 xuống 0.1249, và mức GBT hơn Historical tụt từ 7.05% xuống 2.9%). Phát hiện bằng cách tính lại baseline với thông tin tốt nhất hợp lệ. → Mỗi baseline phải là phiên bản mạnh nhất có thể ở thời điểm dự báo. Kiểm điều này trước khi tuyên bố mô hình tốt hơn.
40. **Profile tính từ chính tập train được dùng làm feature cho dòng train** (in-sample: hist sát `r_t` hơn trên train (MAE 0.1051) so với val (0.1159); hist chiếm 55–60% importance). → Với mọi feature kiểu profile hoặc target encoding, dòng train phải dùng bản leave-one-day-out.
41. **Lưới tuning chỉ có 2 điểm, và điểm tốt nhất nằm ở biên** (d6/i40 > d4/i30). → Nếu cấu hình tốt nhất ở biên lưới thì mở rộng thêm một bước; báo cả lưới.
42. ✅ **Nên tiếp tục làm:** chống leakage đúng cách (join theo `global_slot ± k`, split rời nhau, test 4/4); baseline Historical và Persistence tái lập khớp tuyệt đối với bản tính độc lập của reviewer; S5.2c sửa đủ 4 mục; report RQ4 ghi đúng giới hạn của placebo và không kết luận một chiều về hotspot.
43. ✅ **Nên tiếp tục làm:** S6.1b/S6.3b sửa đủ cả 9 mục, và reviewer kiểm độc lập đều khớp: LODO đúng tuyệt đối (lệch 0.0 trên 1,524 dòng mẫu), profile val/test khớp 100%, Historical đặt đúng slot đạt 0.1249/0.1248. Phase6-Report được sinh từ JSON bằng script, và nêu thẳng chỗ baseline đơn giản thắng (onset). *(Lưu ý nhỏ: câu "sai số tăng, đặc biệt trên các ngày cấm" chỉ đúng với vành đai; với polygon thì ngày cấm là 0.1339 và ngày không cấm là 0.1336, gần như bằng nhau. Mọi câu so sánh phải đối chiếu đúng từng dòng của bảng.)*
44. **Lệch múi giờ khi đổi kiểu thời gian giữa các hệ thống** (PySpark trả datetime naive theo giờ máy (ICT), code gắn `tzinfo=UTC`, nên mọi cửa sổ lệch +7 h. Kết quả là S7.3 so stream 07–10h với batch 14–17h). Phát hiện bằng cách nhìn min/max `window_start` trong Postgres: 13:50–16:55, trong khi dữ liệu replay là 07:00–10:00. → Giữa các hệ thống chỉ truyền epoch số nguyên; sau mỗi lần chuyển đổi thời gian, in min/max và assert khớp khoảng của dữ liệu nguồn.
45. **Giải thích kết quả xấu bằng một lý do nghe hợp lý mà không kiểm** (MAE_r 0.18 được giải thích "do khác cách tính tốc độ, theo S2.2"; thực tế giả lập offline đúng logic stream cho 0.109, phần chênh còn lại là do lệch giờ). → Khi hai hệ cùng logic cho kết quả khác nhau, tái lập offline trước rồi mới giải thích. *(Lặp lại bài học 6.)*
46. **Báo % trùng mà không có mốc tầm thường** (trùng nhị phân 74.6%, thấp hơn cả dự đoán "không bao giờ kẹt" là 76.1%). → Luôn báo tỷ lệ nền của cả hai bên, Cohen's kappa, và mức trùng của dự đoán tầm thường.
47. **Số đo bị sai do cách thu thập** (poll `lastProgress` mỗi 2 giây nên sót batch: tổng input 280,063 trong khi producer gửi 301,776 và stream thực tế đã xử lý đủ; latency lấy mốc trước khi ghi PG). → Dùng `recentProgress` hoặc listener, assert tổng input bằng số đã gửi; đo latency sau `commit`.
48. **Hiểu gate theo chữ thay vì theo ý** ("≥ 30 phút replay" được làm thành 30 giây chạy thật ở tốc độ 360x). → Gate về độ ổn định phải đo bằng đồng hồ thật (wall-clock). Khi không chắc ý của một gate, hỏi lại.
49. ✅ **Nên tiếp tục làm:** logic tổng hợp của stream đúng (sau khi lùi 7 h, khớp tuyệt đối bản giả lập offline: 15,682 cặp, MAE_r 0.1091); chọn đúng ngày replay và đúng lớp `pings`; dùng chung `cell_id_expr`; S6.3c đủ (GBT thắng 23/23 ngày).
50. ✅ **Nên tiếp tục làm:** S7.2b/S7.3b sửa đủ cả 8 mục. Reviewer tự tính lại từ Postgres cho 3 lượt chạy và khớp tuyệt đối (n, MAE, độ trùng, kappa, recall); số input bằng đúng số đã gửi ở cả 4/4 lượt; lượt soak 32.8 phút wall-clock có số liệu bộ nhớ state. *(Lưu ý nhỏ: `_meta.runtime_s` của `07_streaming_metrics.json` đang là `None`. Bản stream gồm speed = 0 hơi báo kẹt quá tay (tỷ lệ nền 30.1% so với 23.9% của batch, bias −0.77 km/h). Giả thuyết là các lần đứng lâu kiểu layover có trong stream nhưng bị batch loại; khi viết report phải ghi rõ đây là giả thuyết CHƯA KIỂM.)*

## Môi trường
- Spark chạy **local mode** (`local[8]`, driver memory 10g), JDK 17, Python 3.11 venv.
- Raw data: `data/raw/` · Lake: `data/lake/` · Kết quả nhỏ: `results/` (được commit).
- Commit message: `S<phase>.<step>: <mô tả>`.

### Bảng 7: 5 khối bằng chứng phương pháp luận (S3.4)

> **Nguồn:** `results/03_method_evidence.json` (`git_sha=00a6788`)

| Khối bằng chứng | Chỉ số kiểm chứng chính | Giá trị đo từ `results/03_method_evidence.json` | Ý nghĩa thiết kế phương pháp |
|---|---|---|---|
| 1. Thiên lệch slot mỏng (`thin_slot_bias`) | `< 150 m` vs `>= 150 m` (`% r < 0.4`, cặp cùng ô) | `26.76%` vs `5.97%`; cặp cùng ô chậm hơn `13.83%` (`n=27,124`) | Áp ngưỡng độ tin cậy `total_dist_m >= 150 m` để tránh nhiễu slot mỏng |
| 2. Thiên lệch bộ lọc (`reliability_filter_speed_bias`) | Tỷ lệ giữ lại `< 20` vs `>= 35 km/h` (`dt >= 60s` vs `dist >= 150m`) | `dt >= 60s`: giữ `82.93%` (`<20`) nhưng chỉ `44.65%` (`>=35`); `dist >= 150m`: `87.78%` vs `92.41%` | Chọn lọc theo quãng đường (`dist >= 150 m`) thay vì thời gian (`dt >= 60 s`) |
| 3. Đồng nhất đơn vị `v_ff` (`vff_unit_consistency`) | `v_ff` từ `v_seg` vs từ `v_sm` (`% r < 0.4` ban ngày) | `v_ff_seg` = `32.378` vs `v_ff_sm` = `29.850` km/h (`% r<0.4`: `11.71%` vs `7.55%`) | Cả tử và mẫu của `r = v_sm / v_ff` phải tính cùng mức cell-slot `v_sm` |
| 4. Vị trí layover (`layover_location`) | Tổng giờ layover bật máy & tỷ trọng trong Top-50 ô bến | `49,288.37` bus-h; `92.21%` nằm trong Top-50 ô bến; chỉ `0.76%` ngoài bến giờ cao điểm | Quy tắc layover đánh trúng xe chờ tại bến, không xóa nhầm kẹt xe giờ cao điểm |
| 5. Hướng bản sao luồng phụ (`aux_copy_direction`) | Cặp phân định được (26/03): bản sớm vs bản muộn tốt hơn | `n=83,683` cặp: bản sớm tốt hơn `67.46%`, bản muộn tốt hơn `32.54%` (lệch cả hai chiều) | Quy tắc R1 bỏ cả hai bản sao đang chạy trong cửa sổ 30 s thay vì chọn một chiều |

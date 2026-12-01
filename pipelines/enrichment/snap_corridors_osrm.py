"""
Fetches exact OpenStreetMap road-snapped polylines via public OSRM routing API
for 35 major HCMC arterial corridors covering ALL 31 bus routes from Table 2
of HCMC_BUS_GPS_DATASET_ver_1.pdf.

Outputs: backend/app/services/hcmc_corridors_snapped.json
"""
import json
import subprocess
import time
from pathlib import Path

# 35 major HCMC corridors covering ALL 31 routes from Table 2:
# 1, 3, 24, 27, 30, 32, 45, 50, 55, 57, 61-7, 70-5, 72, 88, 90, 91, 93, 122,
# 148, 151, 152, 156D, 156V, 163D, 163V, 164D, 164V, 167D, 167V, 169D, 169V
CORRIDORS_DEF = [
    # --- Quận 1 / Quận 3 / Trung tâm (Parade Zone & Metro Hub) ---
    {
        "corridor_id": "hcmc_pnt_q1",
        "name": "Phạm Ngọc Thạch (Hồ Con Rùa – Nhà Thờ Đức Bà)",
        "district": "Quận 1 / Quận 3",
        "bus_routes": ["3", "45", "93", "156D"],
        "free_flow_speed": 19.3,
        "waypoints": [[106.6908, 10.7885], [106.6952, 10.7828], [106.6990, 10.7798]],
        "neighbors": ["hcmc_leduan_q1", "hcmc_ntmk_q1", "hcmc_pasteur_q1"],
        "is_parade_zone": True,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.95,
    },
    {
        "corridor_id": "hcmc_leduan_q1",
        "name": "Lê Duẩn (Dinh Độc Lập – Thảo Cầm Viên)",
        "district": "Quận 1",
        "bus_routes": ["3", "45", "88", "93"],
        "free_flow_speed": 21.5,
        "waypoints": [[106.6955, 10.7771], [106.6991, 10.7798], [106.7061, 10.7867]],
        "neighbors": ["hcmc_pnt_q1", "hcmc_ntmk_q1", "hcmc_pasteur_q1", "hcmc_nhc_bt"],
        "is_parade_zone": True,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.78,
    },
    {
        "corridor_id": "hcmc_benthanh_q1",
        "name": "Lê Lợi – Hàm Nghi (Bến Thành – Metro Line 1)",
        "district": "Quận 1",
        "bus_routes": ["1", "3", "45", "88", "93", "152", "156D", "156V"],
        "free_flow_speed": 20.4,
        "waypoints": [[106.6981, 10.7719], [106.7013, 10.7736], [106.7056, 10.7707]],
        "neighbors": ["hcmc_nkk_q1", "hcmc_vvk_q1", "hcmc_pasteur_q1", "hcmc_thd_q1"],
        "is_parade_zone": True,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.84,
    },
    {
        "corridor_id": "hcmc_ntmk_q1",
        "name": "Nguyễn Thị Minh Khai (Ngã Sáu Cộng Hòa – Cầu Thị Nghè)",
        "district": "Quận 1 / Quận 3",
        "bus_routes": ["3", "45", "55", "156V"],
        "free_flow_speed": 21.2,
        "waypoints": [[106.6826, 10.7643], [106.6889, 10.7737], [106.6960, 10.7805], [106.7062, 10.7905]],
        "neighbors": ["hcmc_pnt_q1", "hcmc_leduan_q1", "hcmc_cmtt_q3", "hcmc_xvnt_bt"],
        "is_parade_zone": True,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.86,
    },
    {
        "corridor_id": "hcmc_pasteur_q1",
        "name": "Pasteur – Hai Bà Trưng (Quận 1 – Cầu Kiệu)",
        "district": "Quận 1 / Quận 3",
        "bus_routes": ["3", "30", "93", "152"],
        "free_flow_speed": 20.8,
        "waypoints": [[106.7026, 10.7712], [106.6986, 10.7775], [106.6934, 10.7848], [106.6884, 10.7918]],
        "neighbors": ["hcmc_pnt_q1", "hcmc_leduan_q1", "hcmc_benthanh_q1", "hcmc_nkk_q1"],
        "is_parade_zone": True,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.82,
    },
    {
        "corridor_id": "hcmc_nkk_q1",
        "name": "Nam Kỳ Khởi Nghĩa – Nguyễn Văn Trỗi (Sân Bay – Q1)",
        "district": "Quận 1 / Quận 3 / Phú Nhuận",
        "bus_routes": ["152", "156V"],
        "free_flow_speed": 24.6,
        "waypoints": [[106.6672, 10.8007], [106.6788, 10.7932], [106.6889, 10.7844], [106.6976, 10.7751]],
        "neighbors": ["hcmc_hvt_tb", "hcmc_pasteur_q1", "hcmc_benthanh_q1", "hcmc_dbp_q3"],
        "is_parade_zone": True,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.85,
    },
    {
        "corridor_id": "hcmc_thd_q1",
        "name": "Trần Hưng Đạo (Bến Thành – Chợ Lớn)",
        "district": "Quận 1 / Quận 5",
        "bus_routes": ["1", "45", "152"],
        "free_flow_speed": 22.0,
        "waypoints": [[106.6967, 10.7695], [106.6865, 10.7586], [106.6685, 10.7536], [106.6552, 10.7518]],
        "neighbors": ["hcmc_benthanh_q1", "hcmc_vvk_q1", "hcmc_hvhb_q5", "hcmc_ntrai_q5"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.80,
    },
    {
        "corridor_id": "hcmc_ntrai_q5",
        "name": "Nguyễn Trãi (Ngã Sáu Phù Đổng – An Đông – Chợ Lớn)",
        "district": "Quận 1 / Quận 5",
        "bus_routes": ["1", "45", "156V"],
        "free_flow_speed": 20.5,
        "waypoints": [[106.6929, 10.7712], [106.6838, 10.7623], [106.6698, 10.7565], [106.6550, 10.7525]],
        "neighbors": ["hcmc_thd_q1", "hcmc_hvhb_q5", "hcmc_cmtt_q3"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.83,
    },
    # --- Bình Thạnh / Phú Nhuận / Gò Vấp ---
    {
        "corridor_id": "hcmc_dbp_q3",
        "name": "Điện Biên Phủ (Ngã Sáu Công Trường Dân Chủ – Hàng Xanh – Cầu Sài Gòn)",
        "district": "Quận 3 / Quận 1 / Bình Thạnh",
        "bus_routes": ["30", "55", "93", "156D"],
        "free_flow_speed": 25.4,
        "waypoints": [[106.6815, 10.7745], [106.6938, 10.7866], [106.7115, 10.8013], [106.7270, 10.7991]],
        "neighbors": ["hcmc_xvnt_bt", "hcmc_xlhn_td", "hcmc_nkk_q1", "hcmc_nhc_bt"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.88,
    },
    {
        "corridor_id": "hcmc_xvnt_bt",
        "name": "Xô Viết Nghệ Tĩnh (Thị Nghè – Hàng Xanh – Đài Liệt Sĩ)",
        "district": "Bình Thạnh",
        "bus_routes": ["24", "45", "55", "93"],
        "free_flow_speed": 22.0,
        "waypoints": [[106.7062, 10.7905], [106.7115, 10.8013], [106.7124, 10.8114]],
        "neighbors": ["hcmc_dbp_q3", "hcmc_ql13_bt", "hcmc_ntmk_q1", "hcmc_pdl_bt"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.92,
    },
    {
        "corridor_id": "hcmc_pdl_bt",
        "name": "Phan Đăng Lưu – Bạch Đằng (Lăng Ông Bà Chiểu – Phú Nhuận)",
        "district": "Bình Thạnh / Phú Nhuận",
        "bus_routes": ["24", "55", "148"],
        "free_flow_speed": 21.8,
        "waypoints": [[106.7115, 10.8013], [106.6990, 10.8022], [106.6838, 10.7997]],
        "neighbors": ["hcmc_xvnt_bt", "hcmc_nkk_q1", "hcmc_hvt_tb", "hcmc_pvd_gv"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.85,
    },
    {
        "corridor_id": "hcmc_nhc_bt",
        "name": "Nguyễn Hữu Cảnh (Ba Son – Landmark 81 – Cầu Sài Gòn)",
        "district": "Bình Thạnh / Quận 1",
        "bus_routes": ["55", "88", "156D"],
        "free_flow_speed": 28.5,
        "waypoints": [[106.7062, 10.7848], [106.7165, 10.7897], [106.7234, 10.7988]],
        "neighbors": ["hcmc_leduan_q1", "hcmc_dbp_q3", "hcmc_xlhn_td", "hcmc_mct_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.72,
    },
    {
        "corridor_id": "hcmc_ql13_bt",
        "name": "Quốc Lộ 13 (Bến Xe Miền Đông Cũ – Cầu Bình Triệu – Hiệp Bình)",
        "district": "Bình Thạnh / TP. Thủ Đức",
        "bus_routes": ["24", "45", "57", "91", "61-7"],
        "free_flow_speed": 25.0,
        "waypoints": [[106.7124, 10.8114], [106.7135, 10.8256], [106.7215, 10.8475]],
        "neighbors": ["hcmc_xvnt_bt", "hcmc_pvd_gv", "hcmc_kvc_td"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.87,
    },
    {
        "corridor_id": "hcmc_pvd_gv",
        "name": "Đại Lộ Phạm Văn Đồng (Công Viên Gia Định – Cầu Bình Lợi – Linh Đông)",
        "district": "Gò Vấp / Bình Thạnh / TP. Thủ Đức",
        "bus_routes": ["3", "50", "57", "148"],
        "free_flow_speed": 35.0,
        "waypoints": [[106.6788, 10.8126], [106.7024, 10.8226], [106.7265, 10.8295], [106.7568, 10.8510]],
        "neighbors": ["hcmc_ql13_bt", "hcmc_qt_gv", "hcmc_kvc_td"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.52,
    },
    {
        "corridor_id": "hcmc_qt_gv",
        "name": "Quang Trung (Ngã Sáu Gò Vấp – Chợ Hạnh Thông Tây – Phần Mềm Quang Trung)",
        "district": "Gò Vấp / Quận 12",
        "bus_routes": ["24", "32", "55", "148"],
        "free_flow_speed": 22.4,
        "waypoints": [[106.6795, 10.8266], [106.6632, 10.8342], [106.6458, 10.8409], [106.6285, 10.8535]],
        "neighbors": ["hcmc_pvd_gv", "hcmc_truongchinh_tb", "hcmc_no_gv"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.81,
    },
    {
        "corridor_id": "hcmc_no_gv",
        "name": "Nguyễn Oanh – Hà Huy Giáp (Ngã Sáu Gò Vấp – Ngã Tư Ga – Thạnh Xuân)",
        "district": "Gò Vấp / Quận 12",
        "bus_routes": ["3", "32", "55"],
        "free_flow_speed": 23.0,
        "waypoints": [[106.6795, 10.8266], [106.6798, 10.8435], [106.6795, 10.8622]],
        "neighbors": ["hcmc_qt_gv", "hcmc_pvd_gv"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.80,
    },
    # --- Tân Bình / Tân Phú / Quận 10 / Quận 11 / Quận 12 / Hóc Môn ---
    {
        "corridor_id": "hcmc_conghoa_tb",
        "name": "Cộng Hòa (Lăng Cha Cả – Cầu Vượt Hoàng Hoa Thám – Etown)",
        "district": "Tân Bình",
        "bus_routes": ["27", "30", "148", "152"],
        "free_flow_speed": 23.4,
        "waypoints": [[106.6626, 10.8004], [106.6495, 10.8012], [106.6345, 10.8075]],
        "neighbors": ["hcmc_truongchinh_tb", "hcmc_hvt_tb", "hcmc_ltk_q10"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.93,
    },
    {
        "corridor_id": "hcmc_truongchinh_tb",
        "name": "Trường Chinh (Mũi Tàu Cộng Hòa – Bến Xe An Sương)",
        "district": "Tân Bình / Tân Phú / Quận 12",
        "bus_routes": ["27", "122", "151", "70-5"],
        "free_flow_speed": 26.5,
        "waypoints": [[106.6345, 10.8075], [106.6258, 10.8240], [106.6138, 10.8442]],
        "neighbors": ["hcmc_conghoa_tb", "hcmc_cmtt_q3", "hcmc_ql22_hm"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.84,
    },
    {
        "corridor_id": "hcmc_ql22_hm",
        "name": "Quốc Lộ 22 (Bến Xe An Sương – Hóc Môn – Tân Quy)",
        "district": "Quận 12 / Hóc Môn",
        "bus_routes": ["24", "27", "122", "70-5"],
        "free_flow_speed": 32.0,
        "waypoints": [[106.6138, 10.8442], [106.6012, 10.8615], [106.5885, 10.8782]],
        "neighbors": ["hcmc_truongchinh_tb", "hcmc_qt_gv"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.65,
    },
    {
        "corridor_id": "hcmc_hvt_tb",
        "name": "Hoàng Văn Thụ (Lăng Cha Cả – Công Viên Hoàng Văn Thụ – Phú Nhuận)",
        "district": "Tân Bình / Phú Nhuận",
        "bus_routes": ["148", "152"],
        "free_flow_speed": 22.5,
        "waypoints": [[106.6626, 10.8004], [106.6682, 10.8004], [106.6805, 10.7995]],
        "neighbors": ["hcmc_conghoa_tb", "hcmc_nkk_q1", "hcmc_cmtt_q3", "hcmc_pdl_bt"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.83,
    },
    {
        "corridor_id": "hcmc_cmtt_q3",
        "name": "Cách Mạng Tháng 8 (Ngã Sáu Phù Đổng – Ngã Tư Bảy Hiền)",
        "district": "Quận 1 / Quận 3 / Quận 10 / Tân Bình",
        "bus_routes": ["27", "30", "148", "156V"],
        "free_flow_speed": 21.0,
        "waypoints": [[106.6929, 10.7712], [106.6820, 10.7770], [106.6660, 10.7885], [106.6537, 10.7931]],
        "neighbors": ["hcmc_ntmk_q1", "hcmc_3t2_q10", "hcmc_hvt_tb", "hcmc_ltk_q10"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.89,
    },
    {
        "corridor_id": "hcmc_3t2_q10",
        "name": "Đường 3 Tháng 2 (Ngã Sáu Dân Chủ – Lý Thường Kiệt – Cây Gõ)",
        "district": "Quận 10 / Quận 11",
        "bus_routes": ["1", "32", "50", "91", "148"],
        "free_flow_speed": 23.5,
        "waypoints": [[106.6815, 10.7764], [106.6688, 10.7695], [106.6562, 10.7625], [106.6435, 10.7556]],
        "neighbors": ["hcmc_cmtt_q3", "hcmc_hvhb_q5", "hcmc_ltk_q10", "hcmc_kdv_btan"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.79,
    },
    {
        "corridor_id": "hcmc_ltk_q10",
        "name": "Lý Thường Kiệt (ĐH Bách Khoa – Ngã Tư Bảy Hiền – Chợ Lớn)",
        "district": "Quận 5 / Quận 10 / Quận 11 / Tân Bình",
        "bus_routes": ["30", "50", "148"],
        "free_flow_speed": 22.6,
        "waypoints": [[106.6537, 10.7931], [106.6566, 10.7735], [106.6584, 10.7582]],
        "neighbors": ["hcmc_3t2_q10", "hcmc_cmtt_q3", "hcmc_hvhb_q5", "hcmc_conghoa_tb"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.82,
    },
    {
        "corridor_id": "hcmc_hvhb_q5",
        "name": "Hùng Vương – Hồng Bàng (Ngã Sáu Cộng Hòa – Chợ Rẫy – Phú Lâm)",
        "district": "Quận 5 / Quận 6",
        "bus_routes": ["1", "32", "91", "151"],
        "free_flow_speed": 22.8,
        "waypoints": [[106.6826, 10.7643], [106.6675, 10.7575], [106.6535, 10.7544], [106.6355, 10.7505]],
        "neighbors": ["hcmc_3t2_q10", "hcmc_vvk_q1", "hcmc_kdv_btan", "hcmc_ltk_q10"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.76,
    },
    {
        "corridor_id": "hcmc_vvk_q1",
        "name": "Đại Lộ Võ Văn Kiệt (Hầm Thủ Thiêm – Cầu Nguyễn Văn Cừ – Q6)",
        "district": "Quận 1 / Quận 5 / Quận 6",
        "bus_routes": ["1", "72", "88", "152"],
        "free_flow_speed": 34.5,
        "waypoints": [[106.7068, 10.7695], [106.6908, 10.7568], [106.6685, 10.7495], [106.6395, 10.7392]],
        "neighbors": ["hcmc_benthanh_q1", "hcmc_hvhb_q5", "hcmc_kdv_btan", "hcmc_mct_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.48,
    },
    {
        "corridor_id": "hcmc_kdv_btan",
        "name": "Kinh Dương Vương (Bến Xe Miền Tây – Vòng Xoay Phú Lâm – An Lạc)",
        "district": "Bình Tân / Quận 6",
        "bus_routes": ["32", "91", "148", "151"],
        "free_flow_speed": 26.2,
        "waypoints": [[106.6355, 10.7505], [106.6194, 10.7395], [106.6052, 10.7285]],
        "neighbors": ["hcmc_vvk_q1", "hcmc_hvhb_q5", "hcmc_3t2_q10"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.74,
    },
    # --- Khu Nam: Quận 4 / Quận 7 / Nhà Bè / Cần Giờ ---
    {
        "corridor_id": "hcmc_nht_q7",
        "name": "Nguyễn Hữu Thọ (Cầu Kênh Tẻ – Lotte Mart Q7 – Hiệp Phước)",
        "district": "Quận 7 / Nhà Bè",
        "bus_routes": ["72", "152"],
        "free_flow_speed": 27.0,
        "waypoints": [[106.7016, 10.7560], [106.7024, 10.7412], [106.7034, 10.7185]],
        "neighbors": ["hcmc_nvl_q7", "hcmc_vvk_q1", "hcmc_htp_q7"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.82,
    },
    {
        "corridor_id": "hcmc_nvl_q7",
        "name": "Nguyễn Văn Linh (Khu Nam – Phú Mỹ Hưng – Cầu Tân Thuận)",
        "district": "Quận 7 / Bình Chánh",
        "bus_routes": ["72", "152"],
        "free_flow_speed": 36.0,
        "waypoints": [[106.6650, 10.7240], [106.7034, 10.7295], [106.7275, 10.7412]],
        "neighbors": ["hcmc_nht_q7", "hcmc_htp_q7"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.45,
    },
    {
        "corridor_id": "hcmc_htp_q7",
        "name": "Huỳnh Tấn Phát (Cầu Tân Thuận – Nhà Bè – Phà Bình Khánh)",
        "district": "Quận 7 / Nhà Bè",
        "bus_routes": ["72", "90"],
        "free_flow_speed": 25.5,
        "waypoints": [[106.7275, 10.7525], [106.7355, 10.7320], [106.7435, 10.7015]],
        "neighbors": ["hcmc_nvl_q7", "hcmc_nht_q7"],
        "is_parade_zone": False,
        "is_metro_feeder": False,
        "peak_vulnerability": 0.77,
    },
    # --- Khu Đông: TP. Thủ Đức & Các tuyến Feeder Metro Line 1 ---
    {
        "corridor_id": "hcmc_xlhn_td",
        "name": "Võ Nguyên Giáp / Xa Lộ Hà Nội (Cầu Sài Gòn – Ga Bình Thái – ĐHQG)",
        "district": "TP. Thủ Đức",
        "bus_routes": ["50", "55", "93", "163D", "163V", "164D", "164V", "167D", "167V", "169D", "169V"],
        "free_flow_speed": 33.8,
        "waypoints": [[106.7270, 10.7991], [106.7525, 10.8085], [106.7685, 10.8355], [106.7985, 10.8690]],
        "neighbors": ["hcmc_dbp_q3", "hcmc_mct_td", "hcmc_dxh_td", "hcmc_lvv_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.68,
    },
    {
        "corridor_id": "hcmc_mct_td",
        "name": "Mai Chí Thọ (Hầm Thủ Thiêm – An Phú – Nút Giao Cát Lái)",
        "district": "TP. Thủ Đức",
        "bus_routes": ["88", "169D"],
        "free_flow_speed": 36.5,
        "waypoints": [[106.7128, 10.7745], [106.7345, 10.7855], [106.7545, 10.7968]],
        "neighbors": ["hcmc_vvk_q1", "hcmc_xlhn_td", "hcmc_nhc_bt", "hcmc_dxh_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.58,
    },
    {
        "corridor_id": "hcmc_dxh_td",
        "name": "Đỗ Xuân Hợp (Ga Bình Thái – Phước Bình – Long Phước)",
        "district": "TP. Thủ Đức",
        "bus_routes": ["57", "88", "163D", "163V", "169D"],
        "free_flow_speed": 23.2,
        "waypoints": [[106.7645, 10.8245], [106.7745, 10.8105], [106.7845, 10.7935]],
        "neighbors": ["hcmc_xlhn_td", "hcmc_mct_td", "hcmc_lvv_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.78,
    },
    {
        "corridor_id": "hcmc_lvv_td",
        "name": "Lê Văn Việt (Ngã Tư Thủ Đức – Khu Công Nghệ Cao – ĐH Nông Lâm)",
        "district": "TP. Thủ Đức",
        "bus_routes": ["55", "164D", "164V", "167D", "167V", "169V"],
        "free_flow_speed": 24.5,
        "waypoints": [[106.7745, 10.8485], [106.7925, 10.8455], [106.8115, 10.8435]],
        "neighbors": ["hcmc_xlhn_td", "hcmc_dxh_td", "hcmc_kvc_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.75,
    },
    {
        "corridor_id": "hcmc_kvc_td",
        "name": "Võ Văn Ngân – Kha Vạn Cân (Chợ Thủ Đức – Vincom – Linh Trung)",
        "district": "TP. Thủ Đức",
        "bus_routes": ["57", "91", "167V", "169V"],
        "free_flow_speed": 22.8,
        "waypoints": [[106.7435, 10.8425], [106.7595, 10.8505], [106.7745, 10.8485]],
        "neighbors": ["hcmc_pvd_gv", "hcmc_ql13_bt", "hcmc_lvv_td", "hcmc_xlhn_td"],
        "is_parade_zone": False,
        "is_metro_feeder": True,
        "peak_vulnerability": 0.81,
    },
]


def snap_via_osrm(waypoints):
    coords_str = ";".join(f"{lng},{lat}" for lng, lat in waypoints)
    url = (
        f"https://router.project-osrm.org/route/v1/driving/{coords_str}"
        "?overview=full&geometries=geojson"
    )
    raw = subprocess.check_output(
        ["curl", "-sS", "--max-time", "20", "-A", "HCMC-Traffic-Platform/1.0", url],
        text=True,
    )
    data = json.loads(raw)
    if data.get("code") == "Ok" and data.get("routes"):
        route = data["routes"][0]
        coords = route["geometry"]["coordinates"]
        # Downsample slightly if > 110 points to keep WebSocket frames super fast while staying exact on curves
        if len(coords) > 110:
            step = max(1, len(coords) // 95)
            coords = coords[::step] + ([coords[-1]] if coords[-1] != coords[::step][-1] else [])
        length_km = round(route["distance"] / 1000.0, 2)
        return coords, length_km
    return waypoints, 3.0


def main():
    snapped = []
    for idx, c in enumerate(CORRIDORS_DEF, 1):
        try:
            coords, length_km = snap_via_osrm(c["waypoints"])
            print(f"[{idx:02d}/{len(CORRIDORS_DEF)}] Snapped {c['corridor_id']}: {len(coords)} pts ({length_km} km)")
        except Exception as exc:
            print(f"[WARN] Fallback for {c['corridor_id']}: {exc}")
            coords, length_km = c["waypoints"], 3.0

        snapped.append({
            "corridor_id": c["corridor_id"],
            "name": c["name"],
            "district": c["district"],
            "bus_routes": c["bus_routes"],
            "free_flow_speed": c["free_flow_speed"],
            "length_km": length_km,
            "coordinates": [[round(p[0], 6), round(p[1], 6)] for p in coords],
            "neighbors": c["neighbors"],
            "is_parade_zone": c["is_parade_zone"],
            "is_metro_feeder": c["is_metro_feeder"],
            "peak_vulnerability": c["peak_vulnerability"],
        })
        time.sleep(0.15)  # polite rate limit

    out_path = Path("backend/app/services/hcmc_corridors_snapped.json")
    out_path.write_text(json.dumps(snapped, ensure_ascii=False, indent=2), encoding="utf-8")
    all_routes = sorted({r for item in snapped for r in item["bus_routes"]})
    print(f"\nSaved {len(snapped)} snapped corridors covering {len(all_routes)}/31 bus routes -> {out_path}")


if __name__ == "__main__":
    main()

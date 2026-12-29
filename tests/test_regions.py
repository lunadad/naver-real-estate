"""regions.json 법정동 코드 (2026-11-22 네이버 /api/regions/list 기준)."""

import json
import unittest
from pathlib import Path

REGIONS = json.loads(
    (Path(__file__).resolve().parent.parent / "data" / "regions.json").read_text(encoding="utf-8")
)

# 구가 있는 시는 시 코드로 조회하면 0건이므로 구 코드 전부가 필요하다.
MULTI_CODE = {
    ("경기도", "용인시"): ["41461", "41463", "41465"],
    ("경기도", "안양시"): ["41171", "41173"],
    ("경기도", "화성시"): ["41591", "41593", "41595", "41597"],
    ("경기도", "부천시"): ["41192", "41194", "41196"],
    ("충청북도", "청주시"): ["43111", "43112", "43113", "43114"],
    ("충청남도", "천안시"): ["44131", "44133"],
    ("전북특별자치도", "전주시"): ["52111", "52113"],
    ("경상북도", "포항시"): ["47111", "47113"],
    ("경상남도", "창원시"): ["48121", "48123", "48125", "48127", "48129"],
    # 2026-07 개편: 서구 → 서해구 + 검단구
    ("인천광역시", "서구"): ["28275", "28290"],
}

# 2026-07 전남광주통합특별시 출범으로 29·46 → 12로 바뀐 코드
MERGED = {
    "광주광역시": {"서구": "12240", "남구": "12270", "북구": "12300"},
    "전라남도": {
        "목포시": "12110", "여수시": "12130", "순천시": "12150", "나주시": "12170",
        "광양시": "12190", "담양군": "12710", "곡성군": "12720", "구례군": "12730",
        "고흥군": "12740", "보성군": "12750", "화순군": "12760", "장흥군": "12770",
        "강진군": "12780", "해남군": "12790", "영암군": "12800", "무안군": "12810",
        "함평군": "12820", "영광군": "12830", "장성군": "12840", "완도군": "12850",
        "진도군": "12860", "신안군": "12870",
    },
}


def codes_of(info):
    return info.get("codes") or [info.get("code")]


class RegionCodesTest(unittest.TestCase):
    def test_split_cities_list_every_gu_code(self):
        for (region, name), expected in MULTI_CODE.items():
            with self.subTest(region=region, district=name):
                actual = codes_of(REGIONS[region]["districts"][name])
                self.assertEqual(sorted(actual), [code + "00000" for code in expected])

    def test_merged_gwangju_jeonnam_use_new_codes(self):
        for region, districts in MERGED.items():
            for name, expected in districts.items():
                with self.subTest(region=region, district=name):
                    self.assertEqual(codes_of(REGIONS[region]["districts"][name]), [expected + "00000"])

    def test_no_code_is_assigned_to_two_districts(self):
        codes = [c for r in REGIONS.values() for d in r["districts"].values() for c in codes_of(d)]
        self.assertEqual(len(codes), len(set(codes)))


if __name__ == "__main__":
    unittest.main()

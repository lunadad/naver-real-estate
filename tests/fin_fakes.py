"""fin.land.naver.com API를 흉내 내는 테스트 도구."""


def article(no, desc="급매 남향", trade="A1", kind="E03", deal=500_000_000, warranty=0, rent=0,
            status=0, floor="3/10", age=8, confirmed="2026-12-24"):
    return {
        "articleNumber": str(no), "articleName": f"건물{no}", "tradeType": trade, "realEstateType": kind,
        "spaceInfo": {"landSpace": 614.3, "contractSpace": 249.2, "supplySpaceName": "249B" if kind == "B02" else None},
        "buildingInfo": {"approvalElapsedYear": age},
        "verificationInfo": {"articleConfirmDate": confirmed},
        "articleDetail": {"articleFeatureDescription": desc, "floorInfo": floor,
                          "floorDetailInfo": {"groundTotalFloor": "3", "undergroundTotalFloor": "B1"}},
        "address": {"coordinates": {"xCoordinate": 127.1, "yCoordinate": 37.1}},
        "priceInfo": {"dealPrice": deal, "warrantyPrice": warranty, "rentPrice": rent,
                      "priceChangeStatus": status},
    }


def group(representative, *others):
    return {"representativeArticleInfo": representative,
            "duplicatedArticleInfo": {"articleInfoList": list(others)} if others else None}


def known(no, **fields):
    row = {"article_no": str(no), "region": "서울특별시", "district": "강남구", "property_type": "토지", "raw_property_code": "TJ",
           "trade_type": "매매", "price": "5억", "area": "", "area_m2": 614.0, "floor": "", "building_name": f"건물{no}",
           "description": "급매", "is_urgent": True, "tags": ["급매"], "confirmed_date": "20261220",
           "latitude": 37.1, "longitude": 127.1, "naver_url": "https://new.land.naver.com/x"}
    row.update(fields)
    return row


class FakeFinPage:
    def __init__(self, alive=(), lists=None, verify_status=200, list_status=None):
        self.alive = {a["articleNumber"]: a for a in alive}
        self.lists = lists or {}
        self.verify_status = verify_status
        self.list_status = list_status or {}
        self.batches, self.list_bodies, self.list_calls = [], [], {}

    def set_default_timeout(self, _):
        pass

    def add_init_script(self, _):
        pass

    def goto(self, url, **_):
        pass

    def evaluate(self, _script, args):
        body = args["body"]
        if args["path"].endswith("/summaries"):
            self.batches.append(body["articleNumbers"])
            if self.verify_status != 200:
                return {"ok": False, "status": self.verify_status}
            found = [self.alive[n] for n in body["articleNumbers"] if n in self.alive]
            return {"ok": True, "data": {"isSuccess": True, "result": found}}
        self.list_bodies.append(body)
        code = body["filter"]["legalDivisionNumbers"][0]
        self.list_calls[code] = self.list_calls.get(code, 0) + 1
        status = self.list_status.get(code, 200)
        if isinstance(status, list):  # 호출 순서대로 소비
            status = status.pop(0) if status else 200
        if status != 200:
            return {"ok": False, "status": status}
        index = (body["articlePagingRequest"]["lastInfo"] or [0])[0]
        pages = self.lists.get(code) or [[]]
        return {"ok": True, "data": {"isSuccess": True, "result": {
            "list": pages[index], "hasNextPage": index + 1 < len(pages),
            "lastInfo": [index + 1], "seed": "seed"}}}


class FakePlaywright:
    def __init__(self, page):
        self.page = page
        self.chromium = self

    def launch(self, **_):
        return self

    def new_context(self, **_):
        return self

    def new_page(self):
        return self.page

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

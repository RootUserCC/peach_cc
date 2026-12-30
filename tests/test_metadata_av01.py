import json
import unittest
from unittest.mock import patch

from peach import library_processing, metadata_routes, scraping_access
from peach.http import HttpResponse
from peach.jav_cover_fetch import MetadataEvidence, best_cover
from peach.metadata import extract_peach_fields
from peach.sources import AV01, SITE_SOURCES, Av01Source, FailureReason, Page, Session, SourceFailure


class Av01SourceTests(unittest.TestCase):
    def test_parse_extracts_metadata_tags_and_dmm_content_id(self):
        body = json.dumps({
            "videos": [
                {
                    "id": 42439,
                    "dvd_id": "SSIS-001",
                    "dmm_id": "ssis00001",
                    "title": "一ヶ月間の禁欲の果てに...",
                    "published_time": "2021-02-18T15:00:00Z",
                    "duration": 7200,
                    "maker": "エスワン ナンバーワンスタイル",
                    "director": "紋℃",
                    "actresses": [
                        {"id": 220, "name": "葵つかさ", "name_translations": {"cn": "葵司"}},
                        {"id": 221, "name": "乙白さやか", "name_translations": {"cn": "乙白沙也加"}},
                    ],
                    "tags": [
                        {"id": 4, "name": "3P・4P", "name_translations": {"cn": "3P／4P"}},
                        {"id": 5, "name": "単体作品", "name_translations": {"cn": "单体作品"}},
                    ],
                }
            ],
            "pagination": {"page": 1, "limit": 5, "total": 1},
        }).encode("utf-8")
        page = Page("https://www.av01.media/api/v1/videos/search?lang=zh-CN", body)
        record = Av01Source().parse(page, "SSIS-001")
        payload = record.payload()
        self.assertEqual(record.source, "av01")
        self.assertEqual(record.code, "SSIS-001")
        self.assertEqual(record.source_url, "https://www.av01.media/video/42439/SSIS-001")
        self.assertEqual(record.release_date, "2021-02-19")
        self.assertEqual(record.runtime, 120.0)
        self.assertEqual(payload["content_id"], "ssis00001")
        self.assertEqual(payload["maker"], "エスワン ナンバーワンスタイル")
        self.assertEqual([item["japanese_name"] for item in payload["actresses"]], ["葵つかさ", "乙白さやか"])
        self.assertIn("3P・4P", payload["genres"])
        fields = extract_peach_fields(payload)
        self.assertEqual(fields["title"]["value"], "一ヶ月間の禁欲の果てに...")
        self.assertEqual(fields["studio"]["value"], "エスワン ナンバーワンスタイル")
        self.assertEqual(fields["release_date"]["value"], "2021-02-19")
        self.assertEqual([item["name"] for item in fields["performers"]["value"]], ["葵つかさ", "乙白さやか"])

    def test_parse_rejects_mismatched_search_results_as_not_found(self):
        body = json.dumps({
            "videos": [{"id": 1, "dvd_id": "SSIS-010", "dmm_id": "ssis00010", "title": "other"}],
        }).encode("utf-8")
        with self.assertRaises(SourceFailure) as caught:
            Av01Source().parse(Page("https://www.av01.media/api/v1/videos/search", body), "SSIS-001")
        self.assertEqual(caught.exception.reason, FailureReason.NOT_FOUND)

    def test_parse_detects_cloudflare_challenge(self):
        html = b"<html><head><title>Just a moment...</title></head><body></body></html>"
        with self.assertRaises(SourceFailure) as caught:
            Av01Source().parse(Page("https://www.av01.media/api/v1/videos/search", html), "SSIS-001")
        self.assertEqual(caught.exception.reason, FailureReason.CLOUDFLARE_CHALLENGE)

    def test_fetch_sends_post_json_query(self):
        seen = []

        def transport(request, timeout, max_bytes):
            seen.append((request.method, request.url, json.loads(request.body.decode("utf-8"))))
            payload = json.dumps({
                "videos": [{"id": 9, "dvd_id": "ABW-001", "dmm_id": "abw00001", "title": "T", "maker": "M"}]
            }).encode("utf-8")
            return HttpResponse(200, {}, payload, request.url)

        record = Av01Source().query("ABW-001", session=Session(transport))
        self.assertEqual(record.code, "ABW-001")
        self.assertEqual(seen[0][0], "POST")
        self.assertIn("/api/v1/videos/search", seen[0][1])
        self.assertEqual(seen[0][2]["query"], "ABW-001")

    def test_av01_is_first_on_censored_route_and_supplies_dmm_cover_evidence(self):
        self.assertIs(SITE_SOURCES["av01"], Av01Source)
        self.assertEqual(metadata_routes.ROUTES["censored"][0], "av01")
        self.assertIn("av01", metadata_routes.OFFICIAL_STAGE)
        self.assertEqual(scraping_access.source_for(AV01.base_url), "av01")
        evidence = library_processing._official_evidence([("av01", {"content_id": "ssis00001"})])
        self.assertIsNotNone(evidence)
        self.assertIn("av01", evidence.sources)
        self.assertTrue(any("ssis00001" in candidate.url for candidate in evidence.candidates))

    def test_best_cover_skips_live_dmm_and_r18_when_av01_supplies_dmm_candidates(self):
        evidence = library_processing._official_evidence([("av01", {"content_id": "ssis00001"})])
        assert isinstance(evidence, MetadataEvidence)
        from PIL import Image
        import io
        buf = io.BytesIO()
        Image.new("RGB", (800, 538), color=(120, 80, 40)).save(buf, format="JPEG")
        jpeg = buf.getvalue()
        called_urls = []

        def transport(request, timeout, max_bytes):
            called_urls.append(request.url)
            return HttpResponse(200, {"content-type": "image/jpeg"}, jpeg, request.url)

        with patch("peach.jav_cover_fetch.dmm_evidence") as dmm_mock, \
                patch("peach.jav_cover_fetch.r18_evidence") as r18_mock:
            candidate, size, data = best_cover(transport, "SSIS-001", 0, known=evidence)
        dmm_mock.assert_not_called()
        r18_mock.assert_not_called()
        self.assertEqual(size, (800, 538))
        self.assertIn("ssis", candidate.url)
        self.assertTrue(data)
        self.assertTrue(all(("dmm.co.jp" in url or "dmm.com" in url) for url in called_urls))


if __name__ == "__main__":
    unittest.main()

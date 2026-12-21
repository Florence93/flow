import unittest

from job_source_protection import (
    is_curated_row,
    is_managed_row,
    is_missing_source_column_error,
    strip_source_fields,
)


class TestJobSourceProtection(unittest.TestCase):
    def test_legacy_scraper_row_is_managed(self):
        self.assertTrue(is_managed_row({"slug": "support-acme-1a2b3c4d", "owner_id": None}))

    def test_new_scraper_row_is_managed(self):
        row = {"slug": "support-acme-1a2b3c4d", "owner_id": None, "source": "ats_scraper", "is_curated": False}
        self.assertTrue(is_managed_row(row))

    def test_curated_flag_is_never_managed(self):
        row = {"slug": "support-acme-1a2b3c4d", "owner_id": None, "source": "ats_scraper", "is_curated": True}
        self.assertFalse(is_managed_row(row))
        self.assertTrue(is_curated_row(row))

    def test_curated_source_is_never_managed(self):
        row = {"slug": "support-acme-curated-x1", "owner_id": None, "source": "curated_entry_level"}
        self.assertFalse(is_managed_row(row))

    def test_curated_slug_pre_migration_is_never_managed(self):
        row = {"slug": "support-acme-curated-1a2b3c4d", "owner_id": None}
        self.assertFalse(is_managed_row(row))

    def test_other_source_is_never_managed(self):
        row = {"slug": "support-acme-1a2b3c4d", "owner_id": None, "source": "partner_feed"}
        self.assertFalse(is_managed_row(row))

    def test_owner_row_is_never_managed(self):
        row = {"slug": "support-acme-1a2b3c4d", "owner_id": "user-1", "source": "ats_scraper"}
        self.assertFalse(is_managed_row(row))

    def test_legacy_non_hash_slug_is_not_managed(self):
        self.assertFalse(is_managed_row({"slug": "support-acme", "owner_id": None}))

    def test_missing_column_error_detection(self):
        self.assertTrue(is_missing_source_column_error("column jobs.source does not exist"))
        self.assertTrue(is_missing_source_column_error("PGRST204 is_curated schema cache"))
        self.assertFalse(is_missing_source_column_error("insert jobs failed 500: timeout"))

    def test_strip_source_fields(self):
        rows = [{"slug": "a", "source": "ats_scraper", "external_id": "x", "is_curated": False, "title": "T"}]
        self.assertEqual(strip_source_fields(rows), [{"slug": "a", "title": "T"}])

    def test_missing_slug_and_source_is_not_managed(self):
        self.assertFalse(is_managed_row({"owner_id": None}))


if __name__ == "__main__":
    unittest.main()

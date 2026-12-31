"""Regression tests for original CSV labels on reload (#360)."""

from types import SimpleNamespace
from unittest import TestCase

from ckanext.datapusher_plus.jobs.stages.analysis import AnalysisStage


class TestFieldLabels(TestCase):
    field_id = "taux_de_sorties"
    original = "Taux de sorties – 年龄"

    def build(self, existing_info):
        fields, _ = AnalysisStage()._build_headers_dicts(
            SimpleNamespace(existing_info=existing_info),
            [self.field_id],
            ["String"],
            [""],
            [""],
            {0: self.original},
        )
        self.assertEqual(fields[0]["id"], self.field_id)
        return fields[0]

    def test_first_import(self):
        self.assertEqual(self.build(None)["info"], {"label": self.original})

    def test_missing_or_empty_label(self):
        for info in ({}, {"label": ""}, {"label": None}, {"notes": "Keep"}):
            with self.subTest(info=info):
                before = info.copy()
                field = self.build({self.field_id: info})
                self.assertEqual(info, before)
                self.assertEqual(field["info"], {**before, "label": self.original})
                self.assertEqual(self.build({self.field_id: field["info"]}), field)

    def test_custom_dictionary(self):
        info = {"label": "Custom", "notes": "Keep", "type_override": "numeric"}
        field = self.build({self.field_id: info.copy()})
        self.assertEqual(field["info"], info)
        self.assertEqual(field["type"], "numeric")

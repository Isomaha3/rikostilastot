"""Testaa tarkistukset/hae_lahteet.py:n valerajapinnalla (ei verkkoa)."""
import csv
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(JUURI, 'tarkistukset'))
sys.path.insert(0, JUURI)
import hae_lahteet as hl  # noqa: E402
import update_stats as us  # noqa: E402

NIMIKKEET = {'200101': 'Raiskaus', '200103': 'Raiskauksen yritys',
             '201201': 'Lapsenraiskaus', '210501': 'Pahoinpitely'}


class Vastaus:
    def __init__(self, data):
        self._data, self.status_code = data, 200

    def json(self):
        return self._data

    def raise_for_status(self):
        pass


def rajapinta(metodi, url, json=None, **_):
    if metodi == 'GET':
        return Vastaus({'variables': [
            {'code': us.CRIME_VAR_CRIME, 'values': list(NIMIKKEET),
             'valueTexts': list(NIMIKKEET.values())},
            {'code': 'timeperiod_m', 'values': ['2025M09', '2026M08', '2026M09']}]})
    ids = [q['code'] for q in json['query']]
    arvot = [q['selection']['values'] for q in json['query']]
    koot = [len(a) for a in arvot]
    n = 1
    for k in koot:
        n *= k
    # Arvo = rivin numero + 1, jotta järjestysvirhe näkyy.
    return Vastaus({'id': ids, 'size': koot,
                    'dimension': {i: {'category': {'index': {a: j for j, a in enumerate(v)}}}
                                  for i, v in zip(ids, arvot)},
                    'value': list(range(1, n + 1))})


class HaeLahteetTesti(unittest.TestCase):
    def setUp(self):
        self.kansio = tempfile.mkdtemp()
        us.VIRHEET.clear()
        us._RAJA_KPL = 10 ** 9

    def tearDown(self):
        shutil.rmtree(self.kansio)

    def test_jsonstat_jarjestys(self):
        data = {'id': ['a', 'b'], 'size': [2, 3],
                'dimension': {'a': {'category': {'index': {'x': 0, 'y': 1}}},
                              'b': {'category': {'index': ['p', 'q', 'r']}}},
                'value': [1, 2, 3, 4, 5, 6]}
        rivit = hl.rivit_jsonstat(data)
        self.assertEqual(rivit[4], {'a': 'y', 'b': 'q', 'arvo': 5})

    def test_ajo_tuottaa_tiedostot(self):
        with mock.patch.object(us.requests, 'request', rajapinta), mock.patch('sys.stdout'):
            self.assertEqual(hl.main(self.kansio), 0)
        for nimi in ('13j2_nimikkeet.csv', '13gw_henki_varkaus.csv', 'yhteenveto.md'):
            self.assertTrue(os.path.exists(os.path.join(self.kansio, nimi)), nimi)
        with open(os.path.join(self.kansio, '13j2_nimikkeet.csv'), encoding='utf-8') as f:
            rivit = {r['koodi']: r for r in csv.DictReader(f)}
        # Yritys ei ole sivun koodeissa, mutta se haetaan ja merkitään.
        self.assertEqual(rivit['200103']['sivu_laskee'], 'ei')
        self.assertEqual(rivit['200101']['sivu_laskee'], 'kyllä')
        self.assertIn('2026M09', rivit['200101'])
        with open(os.path.join(self.kansio, 'yhteenveto.md'), encoding='utf-8') as f:
            teksti = f.read()
        self.assertIn('Lapsenraiskaus', teksti)
        self.assertIn('| henkirikos |', teksti)


if __name__ == '__main__':
    unittest.main()

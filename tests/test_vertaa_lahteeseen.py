"""Testaa tarkistukset/vertaa_lahteeseen.py:n ilman verkkoyhteytta.

Ajo: python -m unittest discover tests
"""
import os
import sys
import unittest

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(JUURI, 'tarkistukset'))
import vertaa_lahteeseen as vl  # noqa: E402

HTML = """
const Y=['2016','2017','2018'];
const DATA={
  henki:{col:'#9b7de8',desc:'x',counts:[76,72,87],p100k:[1.38,1.31,1.58]},
  vakivalta:{col:'#e05c5c',counts:[10,20,30],ppPerus:[1,2,3]},
};
const T=[3326,3336,3859];
"""
NIMET = {'210101': 'Tappo 21:1§1', '210201': 'Murha 21:2§1', '210301': 'Surma 21:3§1'}


def csv_vuodet_sarakkeina(henki):
    rivit = ['"Viranomaisten tietoon tulleet rikokset"', '',
             '"Rikos";"Viranomainen";"2016";"2017";"2018"']
    for nimi, arvot in henki.items():
        rivit.append(f'"{nimi}";"Viranomaiset yhteensä";' + ';'.join(str(a) for a in arvot))
    return '\n'.join(rivit)


class Testit(unittest.TestCase):
    def test_sivun_sarjat(self):
        vuodet, sarjat = vl.sivun_sarjat(HTML)
        self.assertEqual(vuodet, ['2016', '2017', '2018'])
        self.assertEqual(sarjat['henki'], [76, 72, 87])
        self.assertEqual(sarjat['T'], [3326, 3336, 3859])

    def test_tasmaa_kun_osien_summa_on_sama(self):
        lahde = vl.lue_csv(csv_vuodet_sarakkeina({
            'Tappo 21:1§1': [50, 40, 60], 'Murha 21:2§1': [6, 2, 7], 'Surma 21:3§1': [20, 30, 20]}))
        raportti, poikk = vl.vertaa(lahde, HTML, NIMET)
        self.assertEqual(poikk, 0)
        self.assertIn('Henkirikokset: tasmaa (3 vuotta)', raportti)

    def test_ero_raportoidaan_vuoden_kanssa(self):
        lahde = vl.lue_csv(csv_vuodet_sarakkeina({
            'Tappo 21:1§1': [50, 40, 64], 'Murha 21:2§1': [6, 2, 7], 'Surma 21:3§1': [20, 30, 20]}))
        raportti, poikk = vl.vertaa(lahde, HTML, NIMET)
        self.assertEqual(poikk, 1)
        self.assertTrue(any('2018: sivulla 87, lahteessa 91' in r for r in raportti))

    def test_puuttuvaa_osaa_ei_verrata(self):
        lahde = vl.lue_csv(csv_vuodet_sarakkeina({'Tappo 21:1§1': [50, 40, 60]}))
        raportti, poikk = vl.vertaa(lahde, HTML, NIMET)
        self.assertEqual(poikk, 0)
        self.assertTrue(any(r.startswith('Henkirikokset: ei verrattu') for r in raportti))

    def test_koodi_riittaa_ilman_nimea(self):
        lahde = vl.lue_csv('Rikos,2016,2017,2018\n210101 x,50,40,60\n210201 y,6,2,7\n210301 z,20,30,20\n')
        _, poikk = vl.vertaa(lahde, HTML, {})
        self.assertEqual(poikk, 0)

    def test_vuodet_riveina(self):
        lahde = vl.lue_csv('Vuosi;Tappo 21:1§1;Murha 21:2§1;Surma 21:3§1\n'
                           '2016;50;6;20\n2017;40;2;30\n2018;60;7;20\n')
        raportti, poikk = vl.vertaa(lahde, HTML, NIMET)
        self.assertEqual(poikk, 0)
        self.assertIn('Henkirikokset: tasmaa (3 vuotta)', raportti)

    def test_jsonstat(self):
        data = {
            'id': ['rikos', 'timeperiod_y'], 'size': [3, 3],
            'dimension': {
                'rikos': {'category': {'index': {'210101': 0, '210201': 1, '210301': 2},
                                       'label': {'210101': 'Tappo', '210201': 'Murha', '210301': 'Surma'}}},
                'timeperiod_y': {'category': {'index': ['2016', '2017', '2018']}},
            },
            'value': [50, 40, 60, 6, 2, 7, 20, 30, 20],
        }
        raportti, poikk = vl.vertaa(vl.lue_jsonstat(data), HTML, {})
        self.assertEqual(poikk, 0)
        self.assertIn('Henkirikokset: tasmaa (3 vuotta)', raportti)

    def test_useat_viranomaiset_ilman_yhteensa(self):
        lahde = {'Tappo 21:1§1 Poliisi': {'2016': 1}, 'Tappo 21:1§1 Tulli': {'2016': 1}}
        rivi, huom = vl.etsi_rivi(lahde, '210101', 'Tappo 21:1§1')
        self.assertIsNone(rivi)
        self.assertIn('useita riveja', huom)

    def test_koodien_nimet_luetaan_paaskriptista(self):
        nimet = vl.koodien_nimet()
        self.assertEqual(nimet.get('210101'), 'Tappo 21:1§1')


if __name__ == '__main__':
    unittest.main()

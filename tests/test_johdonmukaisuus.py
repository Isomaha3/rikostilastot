"""Ajaa sivun sisäisen johdonmukaisuustarkistuksen ja testaa, että se huomaa virheet."""
import os
import sys
import unittest

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(JUURI, 'tarkistukset'))
import johdonmukaisuus as j  # noqa: E402

with open(os.path.join(JUURI, 'index.html'), encoding='utf-8') as f:
    HTML = f.read()


class Johdonmukaisuus(unittest.TestCase):
    def test_sivun_luvut_tasmaavat(self):
        self.assertEqual(j.tarkista(HTML), [])

    def test_huomaa_vaaran_summan(self):
        d = j.lue_data(HTML)
        vanha = 'ppPerus:[' + ','.join(f'{x:g}' for x in d['vakivalta']['ppPerus'])
        self.assertIn(vanha, HTML)
        osat = d['vakivalta']['ppPerus'][:]
        osat[9] += 1
        rikki = HTML.replace(vanha, 'ppPerus:[' + ','.join(f'{x:g}' for x in osat), 1)
        self.assertTrue(any('vakivalta 2025' in r for r in j.tarkista(rikki)))

    def test_huomaa_vaaran_per_100k(self):
        d = j.lue_data(HTML)
        vanha = 'p100k:[' + ','.join(f'{x:.2f}' for x in d['ryostot']['p100k'])
        if vanha not in HTML:
            self.skipTest('p100k-muoto poikkeaa')
        uusi = d['ryostot']['p100k'][:]
        uusi[5] *= 1.05
        rikki = HTML.replace(vanha, 'p100k:[' + ','.join(f'{x:.2f}' for x in uusi), 1)
        self.assertTrue(any('ryostot 2021' in r for r in j.tarkista(rikki)))


if __name__ == '__main__':
    unittest.main()

"""Testaa, että tulkintatekstien tarkistus huomaa vanhentuneet väitteet.

Testit käyttävät sivun nykyistä DATA-objektia ja rikkovat siitä yhden luvun
kerrallaan. Itse sivun tekstien täsmäävyyttä ei vaadita tässä, jotta
kuukausipäivitys ei pysähdy, jos uusi data vanhentaa jonkin tekstin:
se näkyy päivitysajon varoituksena (ks. update-stats.yml).
"""
import os
import sys
import unittest

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(JUURI, 'tarkistukset'))
import tulkintatekstit as t  # noqa: E402

with open(os.path.join(JUURI, 'index.html'), encoding='utf-8') as f:
    HTML = f.read()


def korvaa_sarja(html, paneeli, avain, muuta):
    """Korvaa paneelin sarjan muokatulla versiolla. Palauttaa uuden html:n."""
    d = t.lue_data(html)
    alku = html.index(paneeli + ':{', html.index('const DATA={'))
    i = html.index(avain + ':[', alku)
    j = html.index(']', i)
    uusi = muuta(d[paneeli][avain][:])
    return html[:i] + avain + ':[' + ','.join(f'{x:g}' for x in uusi) + html[j:]


class Tulkintatekstit(unittest.TestCase):
    def test_lukee_kaikki_tekstit(self):
        d = t.lue_data(HTML)
        for p in ['vakivalta', 'henki', 'ryostot', 'huumeet', 'varkaudet', 'nuoriso', 'tyottomyys']:
            self.assertTrue(d[p]['analysis'], p)

    def test_huomaa_vaihtuneen_huippuvuoden(self):
        def siirra(c):
            c[8] = max(c) + 100     # ryöstöjen huippu vuodelle 2024
            return c
        rikki = korvaa_sarja(HTML, 'ryostot', 'counts', siirra)
        loyd, _ = t.tarkista(rikki)
        self.assertTrue(any('korkeimmillaan vuonna 2023' in r for r in loyd), loyd)

    def test_huomaa_torkeiden_uuden_ennatyksen(self):
        def nosta(c):
            c[9] = c[8] + 50        # 2025 ylittää 2024
            return c
        rikki = korvaa_sarja(HTML, 'huumeet', 'huTorkea', nosta)
        loyd, _ = t.tarkista(rikki)
        self.assertTrue(any('ennätysvuonna 2024' in r for r in loyd), loyd)

    def test_ohittaa_muokatun_tekstin(self):
        rikki = HTML.replace('Kasvu tulee näpistyksistä', 'Kasvu tulee monesta lähteestä', 1)
        _, huom = t.tarkista(rikki)
        self.assertTrue(any('näpistyksistä' in h for h in huom), huom)


if __name__ == '__main__':
    unittest.main()

"""Sivun lukujen sisäinen johdonmukaisuustarkistus ilman verkkoyhteyttä.

Ajo: python tarkistukset/johdonmukaisuus.py [index.html]

Tarkistaa index.html:n DATA-objektista:
- pahoinpitelyt ja varkausrikokset: kokonaisluku = osien summa joka vuodelta,
- huumausainerikokset: kolmen näytetyn tyypin summa ei ylitä kokonaislukua
  (erotus on muita RL 50 -nimikkeitä, esim. valmistelu ja edistäminen),
- per 100 000 asukasta -luvuista laskettu väkiluku on sama kaikissa
  paneeleissa (henkirikoksilla pyöristys sallii suuremman eron) ja kasvaa
  uskottavasti vuodesta toiseen.
Palauttaa löydökset listana; tyhjä lista = kaikki täsmää.
"""
import os
import re
import sys

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def lue_data(html):
    """Palauttaa {paneeli: {avain: [luvut]}} DATA-objektin taulukoista."""
    alku = html.index('const DATA={')
    loppu = html.index('\n};', alku)
    data = {}
    for rivi in html[alku:loppu].splitlines()[1:]:
        m = re.match(r'\s*([A-Za-zäöå]+):\{', rivi)
        if not m:
            continue
        data[m.group(1)] = {
            k: [float(x) for x in v.split(',') if x.strip()]
            for k, v in re.findall(r'(\w+):\[([-0-9.,\s]*)\]', rivi)
        }
    return data


def tarkista(html, vuodet=None):
    d = lue_data(html)
    loydokset = []
    vuodet = vuodet or [str(2016 + i) for i in range(10)]

    def summa(paneeli, osat, tasan=True):
        p = d.get(paneeli, {})
        if 'counts' not in p or not all(o in p for o in osat):
            loydokset.append(f'{paneeli}: osia puuttuu ({", ".join(osat)})')
            return
        for i, kok in enumerate(p['counts']):
            s = sum(p[o][i] for o in osat)
            if (tasan and s != kok) or (not tasan and s > kok):
                loydokset.append(f'{paneeli} {vuodet[i]}: kokonaisluku {kok:.0f}, osien summa {s:.0f}')

    summa('vakivalta', ['ppPerus', 'ppTorkea', 'ppLieva', 'ppYritys'])
    summa('varkaudet', ['vkPerus', 'vkTorkea', 'vkNapistys', 'vkYritys'])
    summa('huumeet', ['huKaytto', 'huPerus', 'huTorkea'], tasan=False)

    # Väkiluku per 100 000 -luvuista. Pahoinpitelyt toimivat vertailukohtana.
    def vakiluku(p):
        return [c / q * 1e5 for c, q in zip(p['counts'], p['p100k'])]

    if 'vakivalta' in d:
        ref = vakiluku(d['vakivalta'])
        for i in range(1, len(ref)):
            kasvu = (ref[i] - ref[i - 1]) / ref[i - 1] * 100
            if not -0.5 <= kasvu <= 1.5:
                loydokset.append(f'väkiluku {vuodet[i]}: muutos {kasvu:+.2f} % edellisvuodesta, tarkista')
        for paneeli in ['henki', 'ryostot', 'huumeet', 'varkaudet']:
            if paneeli not in d:
                continue
            raja = 2.0 if paneeli == 'henki' else 0.1   # henkirikosten p100k on 1-2 desimaalia
            for i, v in enumerate(vakiluku(d[paneeli])):
                ero = abs(v - ref[i]) / ref[i] * 100
                if ero > raja:
                    loydokset.append(f'{paneeli} {vuodet[i]}: per 100 000 -luku viittaa eri väkilukuun ({ero:.2f} %)')
    return loydokset


if __name__ == '__main__':
    polku = sys.argv[1] if len(sys.argv) > 1 else os.path.join(JUURI, 'index.html')
    with open(polku, encoding='utf-8') as f:
        tulos = tarkista(f.read())
    for rivi in tulos:
        print(rivi)
    print('Kaikki täsmää.' if not tulos else f'{len(tulos)} löydöstä.')
    sys.exit(1 if tulos else 0)

"""Tarkistaa, että paneelien kiinteät tulkintatekstit vastaavat sivun lukuja.

Ajo: python tarkistukset/tulkintatekstit.py [index.html]

Paneelien analysis-tekstit (DATA.<paneeli>.analysis) on kirjoitettu käsin,
mutta update_stats.py päivittää luvut kuukausittain. Kun luvut muuttuvat,
teksti voi jäädä väittämään jotain, mikä ei enää pidä paikkaansa (näin kävi
törkeiden huumausainerikosten "ennätystasolle", korjattu PR 7:ssä).

Jokainen väite on alla oma tarkistuksensa. Tarkistus ajetaan vain, jos
väitteen tunnistava tekstinpätkä on yhä tekstissä; jos tekstiä on muokattu,
tarkistus ohitetaan ja siitä tulee huomautus, jotta tarkistuksen voi päivittää.

Palauttaa (löydökset, huomautukset). Tyhjä löydöslista = tekstit täsmäävät.
"""
import os
import re
import sys

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VUODET = [2016 + i for i in range(10)]


def lue_data(html):
    """Palauttaa {paneeli: {avain: [luvut], 'analysis': teksti}}."""
    alku = html.index('const DATA={')
    loppu = html.index('\n};', alku)
    data = {}
    for rivi in html[alku:loppu].splitlines()[1:]:
        m = re.match(r'\s*([A-Za-zäöå]+):\{', rivi)
        if not m:
            continue
        p = {k: [float(x) for x in v.split(',') if x.strip()]
             for k, v in re.findall(r'(\w+):\[([-0-9.,\s]*)\]', rivi)}
        a = re.search(r"analysis:'((?:[^'\\]|\\.)*)'", rivi)
        p['analysis'] = a.group(1) if a else ''
        data[m.group(1)] = p
    return data


def vuosi(i):
    return VUODET[i]


def huippu(sarja):
    return max(range(len(sarja)), key=lambda i: sarja[i])


def vuosikasvu(sarja, a, b):
    """Keskimääräinen vuosikasvu (%) indeksistä a indeksiin b."""
    return ((sarja[b] / sarja[a]) ** (1 / (b - a)) - 1) * 100


def vaitteet(d):
    """Lista (paneeli, tunnistepätkä, kuvaus, funktio -> None tai virheteksti)."""
    v = []

    def lisaa(paneeli, patka, kuvaus):
        def koriste(f):
            v.append((paneeli, patka, kuvaus, f))
            return f
        return koriste

    vk = d.get('vakivalta', {})

    @lisaa('vakivalta', 'selvään nousuun 2020-luvulla', 'pahoinpitelyt nousussa 2020-luvulla')
    def _():
        c = vk['counts']
        if c[9] < c[4] * 1.10:
            return f'{vuosi(9)} ({c[9]:.0f}) ei ole selvästi yli vuoden 2020 ({c[4]:.0f})'

    @lisaa('vakivalta', 'nopeinta vuodesta 2021 alkaen', 'kasvu nopeinta 2021 alkaen')
    def _():
        c = vk['counts']
        ennen, jalkeen = vuosikasvu(c, 0, 5), vuosikasvu(c, 5, 9)
        if jalkeen <= ennen:
            return f'vuosikasvu 2021-{vuosi(9)} {jalkeen:.1f} % ei ylitä jaksoa 2016-2021 ({ennen:.1f} %)'

    ry = d.get('ryostot', {})

    @lisaa('ryostot', 'kääntyivät nousuun vuoden 2017 jälkeen', 'nousu alkoi 2017 jälkeen')
    def _():
        c = ry['counts']
        pohja = min(range(6), key=lambda i: c[i])
        if vuosi(pohja) != 2017:
            return f'jakson alun pohja on vuonna {vuosi(pohja)}, ei 2017'

    @lisaa('ryostot', 'korkeimmillaan vuonna 2023', 'huippu 2023')
    def _():
        h = huippu(ry['counts'])
        if vuosi(h) != 2023:
            return f'huippuvuosi on {vuosi(h)}'

    @lisaa('ryostot', 'sen jälkeen vähentyneet', 'lasku huipun jälkeen')
    def _():
        c = ry['counts']
        h = huippu(c)
        if h == 9 or any(c[i + 1] >= c[i] for i in range(h, 9)):
            return f'luvut huipun jälkeen eivät laske joka vuosi: {[int(x) for x in c[h:]]}'

    hu = d.get('huumeet', {})

    @lisaa('huumeet', 'laskuun vuoden 2020 huipun jälkeen', 'kokonaismäärän huippu 2020')
    def _():
        c = hu['counts']
        if vuosi(huippu(c)) != 2020 or c[9] >= c[4]:
            return f'huippuvuosi {vuosi(huippu(c))}, {vuosi(9)}: {c[9]:.0f} vs 2020: {c[4]:.0f}'

    @lisaa('huumeet', 'lasku tulee käyttörikoksista ja perusmuotoisista', 'lasku käyttö- ja perusmuodoista')
    def _():
        k, p = hu['huKaytto'], hu['huPerus']
        if not (k[9] < k[4] and p[9] < p[4]):
            return f'käyttö 2020→{vuosi(9)}: {k[4]:.0f}→{k[9]:.0f}, perus: {p[4]:.0f}→{p[9]:.0f}'

    @lisaa('huumeet', 'vuodet 2023–2025 ovat jakson kolme korkeinta', 'törkeät: 2023-2025 kolme korkeinta')
    def _():
        t = hu['huTorkea']
        kolme = sorted(range(10), key=lambda i: -t[i])[:3]
        if sorted(vuosi(i) for i in kolme) != [2023, 2024, 2025]:
            return f'kolme korkeinta vuotta: {sorted(vuosi(i) for i in kolme)}'

    @lisaa('huumeet', 'noin 60 prosenttia vuoden 2016 tasoa korkeampi', 'törkeät noin +60 % vuodesta 2016')
    def _():
        t = hu['huTorkea']
        m = (t[9] / t[0] - 1) * 100
        if not 55 <= m < 65:
            return f'muutos 2016→{vuosi(9)} on {m:+.0f} %'

    @lisaa('huumeet', 'hieman vähemmän kuin ennätysvuonna 2024', 'törkeät: 2025 alle ennätysvuoden 2024')
    def _():
        t = hu['huTorkea']
        if vuosi(huippu(t)) != 2024 or not t[9] < t[8]:
            return f'huippuvuosi {vuosi(huippu(t))}, 2024: {t[8]:.0f}, {vuosi(9)}: {t[9]:.0f}'

    va = d.get('varkaudet', {})

    @lisaa('varkaudet', 'yli kolminkertaisesti pahoinpitelyihin', 'varkaudet yli 3x pahoinpitelyt')
    def _():
        s = va['counts'][9] / vk['counts'][9]
        if s <= 3:
            return f'suhde {vuosi(9)} on {s:.2f}'

    @lisaa('varkaudet', 'pysyi pitkään vakaana', 'kokonaismäärä vakaa ennen viimeistä vuotta')
    def _():
        c = va['counts'][:9]
        ka = sum(c) / len(c)
        poik = max(abs(x - ka) / ka * 100 for x in c)
        if poik > 10:
            return f'2016-{vuosi(8)} suurin poikkeama keskiarvosta {poik:.1f} %'

    @lisaa('varkaudet', 'selvään nousuun viimeisimpänä vuonna', 'selvä nousu viimeisenä vuonna')
    def _():
        c = va['counts']
        m = (c[9] / c[8] - 1) * 100
        if m < 5:
            return f'muutos {vuosi(8)}→{vuosi(9)} on {m:+.1f} %'

    @lisaa('varkaudet', 'Kasvu tulee näpistyksistä', 'kasvu pääosin näpistyksistä')
    def _():
        osat = {k: va[k][9] - va[k][8] for k in ('vkPerus', 'vkTorkea', 'vkNapistys', 'vkYritys')}
        kasvu = va['counts'][9] - va['counts'][8]
        if kasvu <= 0 or osat['vkNapistys'] / kasvu < 0.5:
            return f'näpistysten osuus kasvusta {osat["vkNapistys"] / kasvu * 100:.0f} %'

    @lisaa('varkaudet', 'törkeät varkaudet ovat sen sijaan vähentyneet selvästi', 'törkeät varkaudet vähentyneet')
    def _():
        t = va['vkTorkea']
        if t[9] > t[0] * 0.8:
            return f'törkeät 2016→{vuosi(9)}: {t[0]:.0f}→{t[9]:.0f}'

    nu = d.get('nuoriso', {})

    @lisaa('nuoriso', 'noin 9 prosentista 15 prosenttiin', 'osuus noin 9 % → 15 %')
    def _():
        y = nu['yShare']
        if round(y[0]) != 9 or round(y[9]) != 15:
            return f'osuus 2016: {y[0]} %, {vuosi(9)}: {y[9]} %'

    ty = d.get('tyottomyys', {})

    @lisaa('tyottomyys', '2020-luvun alun pohjalukemista selvään nousuun', 'nousu 2020-luvun alun pohjasta')
    def _():
        a = ty['aste1524']
        p = min(range(10), key=lambda i: a[i])
        if not (2020 <= vuosi(p) <= 2022 and a[9] - a[p] >= 3):
            return f'pohja {vuosi(p)} ({a[p]} %), {vuosi(9)}: {a[9]} %'

    @lisaa('tyottomyys', 'noin kaksi kertaa koko väestön', 'nuoret noin 2x koko väestö')
    def _():
        s = [a / b for a, b in zip(ty['aste1524'], ty['aste1574'])]
        if not all(1.8 <= x <= 2.8 for x in s):
            return f'suhde vaihtelee {min(s):.2f}-{max(s):.2f}'

    return v


def tarkista(html):
    d = lue_data(html)
    loydokset, huomautukset = [], []
    for paneeli, patka, kuvaus, f in vaitteet(d):
        teksti = d.get(paneeli, {}).get('analysis', '')
        if patka not in teksti:
            huomautukset.append(f'{paneeli}: tekstistä ei löydy "{patka}", tarkistus "{kuvaus}" ohitettu')
            continue
        try:
            virhe = f()
        except (KeyError, IndexError, ZeroDivisionError) as e:
            virhe = f'lukuja puuttuu ({e})'
        if virhe:
            loydokset.append(f'{paneeli}: "{patka}" ei täsmää: {virhe}')
    return loydokset, huomautukset


if __name__ == '__main__':
    polku = sys.argv[1] if len(sys.argv) > 1 else os.path.join(JUURI, 'index.html')
    with open(polku, encoding='utf-8') as f:
        loyd, huom = tarkista(f.read())
    for r in huom:
        print('Huom:', r)
    for r in loyd:
        print(r)
    print('Tulkintatekstit täsmäävät lukuihin.' if not loyd else f'{len(loyd)} löydöstä.')
    sys.exit(1 if loyd else 0)

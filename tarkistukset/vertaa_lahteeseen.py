#!/usr/bin/env python3
"""Vertaa sivun rikoslukuja Tilastokeskuksesta ladattuun taulukkoon.

Yöajon verkko ei paase stat.fi:hin, joten luvut tarkistetaan tiedostosta,
jonka Juuso lataa StatFinista (taulu rpk/13gw) ja tallentaa Driveen.

Kaytto:
    python tarkistukset/vertaa_lahteeseen.py LAHDE [--html index.html]

LAHDE voi olla
- PxWebin CSV-vienti (pilkku- tai puolipiste-erotin, otsikkorivin kanssa tai
  ilman), jossa vuodet ovat sarakkeina tai riveina, tai
- PxWeb-rajapinnan JSON-stat2-vastaus (.json).

Ohje lataukseen: StatFin > Rikos- ja pakkokeinotilasto > 13gw. Valitse
Viranomainen = "Viranomaiset yhteensa", tiedoksi "Viranomaisten tietoon
tulleet rikokset", kaikki vuodet 2016-, ja rikosnimikkeista vahintaan ne,
jotka tulostuvat kohtaan "puuttuu lahteesta". Valitse vientiin myos
koodit (esim. "Koodi ja teksti"), silla varkaus- ja huumenimikkeet
tunnistetaan vain koodista (280101, 500101 jne.).

Tulos: jokaisesta sarjasta ja vuodesta joko "tasmaa" tai ero. Sarjaa, jonka
kaikkia osanimikkeita ei loydy lahteesta, ei verrata lainkaan (osasumma
antaisi vaaran eron). Paluuarvo on 1, jos yksikin luku poikkeaa.
"""
import csv
import io
import json
import os
import re
import sys

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, JUURI)
import update_stats as us  # noqa: E402

# Sivun sarja -> (kuvaus, CRIME_CODES-avain). Kuvaus tulostetaan raporttiin.
SARJAT = {
    'henki': ('Henkirikokset', 'henkirikos'),
    'vakivalta': ('Pahoinpitelyt', 'pahoinpitely'),
    'ryostot': ('Ryostot', 'ryosto'),
    'varkaudet': ('Varkausrikokset', 'varkaus'),
    'huumeet': ('Huumausainerikokset', 'huume'),
    'T': ('Seksuaalirikokset (RL 20)', 'seksuaali_yht'),
}

VUOSI_RE = re.compile(r'(?<!\d)((?:19|20)\d{2})(?!\d)')


def _norm(teksti):
    """Vertailumuoto: pienet kirjaimet, ei valilyonteja eika sulkeita."""
    teksti = re.sub(r'\([^)]*\)', '', teksti)
    return re.sub(r'[\s"\']+', '', teksti).casefold()


def koodien_nimet(polku=os.path.join(JUURI, 'update_stats.py')):
    """Lue koodien nimet update_stats.py:n kommenteista: '210101',  # Tappo 21:1§1."""
    nimet = {}
    with open(polku, encoding='utf-8') as f:
        for rivi in f:
            m = re.match(r"\s*'([0-9A-Z_]+)',\s*#\s*(.+?)\s*$", rivi)
            if m:
                nimet[m.group(1)] = m.group(2)
    return nimet


def sivun_sarjat(html):
    """Palauta (vuodet, {sarja: [arvot]}) sivun DATA-objektista ja const-taulukoista."""
    m = re.search(r"const Y=\[([^\]]+)\]", html)
    if not m:
        raise ValueError('Sivulta ei loytynyt vuosirivia const Y')
    vuodet = re.findall(r"'(\d{4})'", m.group(1))
    sarjat = {}
    for avain in SARJAT:
        if avain == 'T':
            m = re.search(r'const T=\[([-\d.,\s]+)\]', html)
        else:
            m = re.search(rf'\b{avain}:\{{[^}}]*?counts:\[([-\d.,\s]+)\]', html)
        if m:
            sarjat[avain] = [int(float(x)) for x in m.group(1).split(',') if x.strip()]
    return vuodet, sarjat


def _luku(solu):
    solu = solu.strip().replace(' ', '').replace(' ', '')
    if re.fullmatch(r'-?\d+(?:[.,]0+)?', solu):
        return int(re.split(r'[.,]', solu)[0])
    return None


def lue_csv(teksti):
    """Palauta {rivin nimi: {vuosi: arvo}} PxWebin CSV-viennista."""
    naytte = teksti[:4096]
    erotin = ';' if naytte.count(';') > naytte.count(',') else ','
    rivit = [r for r in csv.reader(io.StringIO(teksti), delimiter=erotin) if any(c.strip() for c in r)]
    otsikko_i = next((i for i, r in enumerate(rivit)
                      if sum(bool(VUOSI_RE.search(c)) for c in r[1:]) >= 2), None)
    tulos = {}
    if otsikko_i is not None:
        # Vuodet sarakkeina
        otsikko = rivit[otsikko_i]
        sarakkeet = {j: VUOSI_RE.search(c).group(1) for j, c in enumerate(otsikko) if VUOSI_RE.search(c)}
        for r in rivit[otsikko_i + 1:]:
            nimi = ' '.join(c.strip() for j, c in enumerate(r) if j not in sarakkeet and c.strip())
            arvot = {v: _luku(r[j]) for j, v in sarakkeet.items() if j < len(r) and _luku(r[j]) is not None}
            if nimi and arvot:
                tulos[nimi] = arvot
        return tulos
    # Vuodet riveina: ensimmainen rivi on otsikko, ensimmainen sarake vuosi
    otsikko = rivit[0]
    for r in rivit[1:]:
        m = VUOSI_RE.search(r[0]) if r else None
        if not m:
            continue
        for j, c in enumerate(r[1:], start=1):
            if j < len(otsikko) and _luku(c) is not None:
                tulos.setdefault(otsikko[j].strip(), {})[m.group(1)] = _luku(c)
    return tulos


def lue_jsonstat(data):
    """Palauta {rivin nimi: {vuosi: arvo}} JSON-stat2-vastauksesta (PxWeb API)."""
    ids, koot, dims = data['id'], data['size'], data['dimension']
    vuosi_dim = next(d for d in ids if 'vuosi' in d.lower() or 'time' in d.lower())
    tulos = {}
    arvot = data['value']
    for i, arvo in enumerate(arvot if isinstance(arvot, list) else []):
        if arvo is None:
            continue
        jaannos, osat = i, []
        for d, koko in zip(reversed(ids), reversed(koot)):
            osat.append((d, jaannos % koko))
            jaannos //= koko
        nimi_osat, vuosi = [], None
        for d, pos in reversed(osat):
            idx = dims[d]['category']['index']
            koodi = idx[pos] if isinstance(idx, list) else next(k for k, v in idx.items() if v == pos)
            nimi = dims[d]['category'].get('label', {}).get(koodi, koodi)
            if d == vuosi_dim:
                vuosi = VUOSI_RE.search(nimi).group(1)
            elif koot[ids.index(d)] > 1:
                nimi_osat.append(f'{koodi} {nimi}')
        tulos.setdefault(' | '.join(nimi_osat) or 'arvo', {})[vuosi] = int(arvo)
    return tulos


def etsi_rivi(lahde, koodi, nimi):
    """Etsi lahteen rivi koodille. Palauttaa (rivi tai None, huomautus)."""
    osumat = [r for r in lahde if re.search(rf'(?<![0-9A-Z_]){re.escape(koodi)}(?![0-9A-Z_])', r)]
    if not osumat and nimi:
        n = _norm(nimi)
        osumat = [r for r in lahde if n and n in _norm(r)]
    if len(osumat) > 1:
        yht = [r for r in osumat if 'yhteens' in r.casefold()]
        if len(yht) == 1:
            return yht[0], ''
        return None, f'useita riveja ({len(osumat)}), rajaa viranomaiseksi "Viranomaiset yhteensa"'
    return (osumat[0], '') if osumat else (None, 'puuttuu lahteesta')


def vertaa(lahde, html, nimet=None):
    """Palauta raportin rivit ja poikkeamien maara."""
    nimet = koodien_nimet() if nimet is None else nimet
    vuodet, sivu = sivun_sarjat(html)
    raportti, poikkeamia = [], 0
    for avain, (kuvaus, koodiavain) in SARJAT.items():
        if avain not in sivu:
            raportti.append(f'{kuvaus}: sarjaa ei loytynyt sivulta')
            continue
        rivit, puutteet = [], []
        for koodi in us.CRIME_CODES[koodiavain]:
            rivi, huom = etsi_rivi(lahde, koodi, nimet.get(koodi, ''))
            if rivi is None:
                puutteet.append(f'{koodi} {nimet.get(koodi, "")}'.strip() + f' ({huom})')
            else:
                rivit.append(rivi)
        if puutteet:
            raportti.append(f'{kuvaus}: ei verrattu, koska osanimikkeita puuttuu: ' + '; '.join(puutteet))
            continue
        erot, verratut = [], 0
        for vuosi, sivun_arvo in zip(vuodet, sivu[avain]):
            if not all(vuosi in lahde[r] for r in rivit):
                continue
            lahteen_arvo = sum(lahde[r][vuosi] for r in rivit)
            verratut += 1
            if lahteen_arvo != sivun_arvo:
                erot.append(f'{vuosi}: sivulla {sivun_arvo}, lahteessa {lahteen_arvo}')
        if not verratut:
            raportti.append(f'{kuvaus}: lahteessa ei ollut sivun vuosia {vuodet[0]}-{vuodet[-1]}')
        elif erot:
            poikkeamia += len(erot)
            raportti.append(f'{kuvaus}: {len(erot)} eroa / {verratut} vuotta: ' + '; '.join(erot))
        else:
            raportti.append(f'{kuvaus}: tasmaa ({verratut} vuotta)')
    return raportti, poikkeamia


def lue_lahde(polku):
    with open(polku, encoding='utf-8-sig', errors='replace') as f:
        teksti = f.read()
    if teksti.lstrip().startswith('{'):
        return lue_jsonstat(json.loads(teksti))
    return lue_csv(teksti)


def main(argv):
    if not argv or argv[0] in ('-h', '--help'):
        print(__doc__)
        return 2
    html_polku = os.path.join(JUURI, 'index.html')
    if '--html' in argv:
        html_polku = argv[argv.index('--html') + 1]
    with open(html_polku, encoding='utf-8') as f:
        html = f.read()
    raportti, poikkeamia = vertaa(lue_lahde(argv[0]), html)
    print('\n'.join(raportti))
    print(f'\nPoikkeamia yhteensa: {poikkeamia}')
    return 1 if poikkeamia else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))

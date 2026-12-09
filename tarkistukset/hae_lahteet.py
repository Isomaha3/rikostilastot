"""Hae lähdetarkistuksen tarvitsemat luvut suoraan Tilastokeskuksen rajapinnasta.

Yöajon verkko ei pääse pxdata.stat.fi:hin, mutta GitHub Actions pääsee. Tämä
skripti ajetaan käsin työnkulusta "Lähdetarkistus: hae StatFin-luvut". Se ei
muuta sivua, vaan tallentaa luvut kansioon lahteet/, josta työnkulku tekee
ladattavan artefaktin. Seuraava yöajo lukee artefaktin GitHubin rajapinnasta.

Haettavat luvut ratkaisevat avoimet ristiriidat (PR 3 ja PR 11):
- 13j2: jokainen raiskausnimike erikseen (myös yritykset ja nimikkeet, joita
  sivu ei nyt laske), viimeisin kuukausi ja edellisen vuoden sama kuukausi.
- 13j2: sivun Ennakko-paneelin seitsemän luokkaa samoilla koodeilla kuin
  update_stats.py.
- 13gw: henkirikokset ja varkausrikokset nimikkeittäin 2024 ja 2025.

Ajo: python tarkistukset/hae_lahteet.py [kohdekansio]
"""
import csv
import os
import re
import sys

JUURI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, JUURI)
import update_stats as us  # noqa: E402

ENNAKKO_NIMET = ['Pahoinpitelyt', 'Raiskaukset', 'Lapsiin kohdistuvat',
                 'Seksuaalinen ahdistelu', 'Henkirikokset', 'Ryöstöt', 'Varkaudet']


def rivit_jsonstat(data):
    """JSON-stat2 -> lista sanakirjoja {ulottuvuus: koodi, ..., 'arvo': x}."""
    ids, koot = data['id'], data['size']
    koodit = []
    for d in ids:
        idx = data['dimension'][d]['category']['index']
        if isinstance(idx, list):
            koodit.append(list(idx))
        else:
            koodit.append(sorted(idx, key=idx.get))
    arvot = data.get('value') or []
    rivit = []
    for n, arvo in enumerate(arvot):
        rivi, jaannos = {}, n
        for i in range(len(ids) - 1, -1, -1):
            rivi[ids[i]] = koodit[i][jaannos % koot[i]]
            jaannos //= koot[i]
        rivi['arvo'] = arvo
        rivit.append(rivi)
    return rivit


def rikosnimikkeet(meta):
    for v in meta.get('variables', []):
        if v.get('code') == us.CRIME_VAR_CRIME:
            return dict(zip(v['values'], v.get('valueTexts', v['values'])))
    raise RuntimeError(f'Muuttujaa {us.CRIME_VAR_CRIME} ei löytynyt')


def ennakko(kohde):
    meta = us._get(us.PRELIM_TABLE, timeout=30).json()
    nimikkeet = rikosnimikkeet(meta)
    kuukaudet = next(v['values'] for v in meta['variables']
                     if v['code'] == 'timeperiod_m')
    viim = kuukaudet[-1]
    edell = str(int(viim[:4]) - 1) + viim[4:]

    sivun = {c for ryhma in us.PRELIM_CATS for c in ryhma}
    raisk = [c for c, t in nimikkeet.items() if 'raiskau' in t.lower()]
    koodit = sorted(set(raisk) | sivun)

    body = {'query': [
        {'code': us.CRIME_VAR_CRIME, 'selection': {'filter': 'item', 'values': koodit}},
        {'code': 'timeperiod_m', 'selection': {'filter': 'item', 'values': [edell, viim]}},
        {'code': 'contentscode', 'selection': {'filter': 'item', 'values': ['kum_sum']}},
    ], 'response': {'format': 'json-stat2'}}
    rivit = rivit_jsonstat(us._post(us.PRELIM_TABLE, json=body, timeout=60).json())
    arvo = {(r[us.CRIME_VAR_CRIME], r['timeperiod_m']): r['arvo'] for r in rivit}

    with open(os.path.join(kohde, '13j2_nimikkeet.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['koodi', 'nimike', 'sivu_laskee', edell, viim])
        for c in koodit:
            w.writerow([c, nimikkeet.get(c, ''), 'kyllä' if c in sivun else 'ei',
                        arvo.get((c, edell)), arvo.get((c, viim))])

    summat = []
    for nimi, ryhma in zip(ENNAKKO_NIMET, us.PRELIM_CATS):
        s = [sum(arvo.get((c, k)) or 0 for c in ryhma) for k in (edell, viim)]
        summat.append((nimi, s[0], s[1]))
    return viim, edell, summat, [(c, nimikkeet.get(c, ''), arvo.get((c, edell)),
                                  arvo.get((c, viim)), c in sivun) for c in raisk]


def vuositilasto(kohde):
    koodit = us.CRIME_CODES['henkirikos'] + us.CRIME_CODES['varkaus']
    vuodet = ['2024', '2025']
    body = {'query': [
        {'code': us.CRIME_VAR_CRIME, 'selection': {'filter': 'item', 'values': koodit}},
        {'code': us.CRIME_VAR_YEAR, 'selection': {'filter': 'item', 'values': vuodet}},
        {'code': us.CRIME_VAR_AUTH, 'selection': {'filter': 'item', 'values': [us.CRIME_AUTH_ALL]}},
        {'code': 'contentscode', 'selection': {'filter': 'item', 'values': [us.CRIME_CONTENT]}},
    ], 'response': {'format': 'json-stat2'}}
    rivit = rivit_jsonstat(us._post(us.CRIME_TABLE, json=body, timeout=60).json())
    arvo = {(r[us.CRIME_VAR_CRIME], r[us.CRIME_VAR_YEAR]): r['arvo'] for r in rivit}
    with open(os.path.join(kohde, '13gw_henki_varkaus.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['koodi', 'ryhma'] + vuodet)
        for c in koodit:
            ryhma = 'henkirikos' if c in us.CRIME_CODES['henkirikos'] else 'varkaus'
            w.writerow([c, ryhma] + [arvo.get((c, v)) for v in vuodet])
    return {r: [sum(arvo.get((c, v)) or 0 for c in us.CRIME_CODES[r]) for v in vuodet]
            for r in ('henkirikos', 'varkaus')}


def sivun_ennakko(html):
    def taulu(nimi):
        m = re.search(rf'const {nimi}=\[([^\]]+)\]', html)
        return [int(x) for x in m.group(1).split(',')] if m else None
    return taulu('ENC'), taulu('ENP')


def main(kohde=None):
    kohde = kohde or os.path.join(JUURI, 'lahteet')
    os.makedirs(kohde, exist_ok=True)
    with open(os.path.join(JUURI, 'index.html'), encoding='utf-8') as f:
        enc, enp = sivun_ennakko(f.read())

    viim, edell, summat, raisk = ennakko(kohde)
    vuosi = vuositilasto(kohde)

    r = [f'# StatFin-luvut lähdetarkistukseen ({viim})', '',
         f'## Ennakko-paneeli, taulu 13j2 (kumulatiivinen {edell} ja {viim})', '',
         '| Luokka | Rajapinta ' + edell + ' | Sivu | Rajapinta ' + viim + ' | Sivu | Täsmää |',
         '|---|---|---|---|---|---|']
    for i, (nimi, a, b) in enumerate(summat):
        sp = enp[i] if enp else None
        sc = enc[i] if enc else None
        ok = 'kyllä' if (sp, sc) == (a, b) else 'EI'
        r.append(f'| {nimi} | {a} | {sp} | {b} | {sc} | {ok} |')
    r += ['', '## Kaikki raiskausnimikkeet, taulu 13j2', '',
          '| Koodi | Nimike | ' + edell + ' | ' + viim + ' | Sivu laskee |', '|---|---|---|---|---|']
    for c, t, a, b, mukana in raisk:
        r.append(f'| {c} | {t} | {a} | {b} | {"kyllä" if mukana else "ei"} |')
    r += ['', '## Vuositilasto, taulu 13gw', '',
          '| Ryhmä | 2024 | 2025 |', '|---|---|---|']
    for ryhma, (a, b) in vuosi.items():
        r.append(f'| {ryhma} | {a} | {b} |')
    r.append('')
    with open(os.path.join(kohde, 'yhteenveto.md'), 'w', encoding='utf-8') as f:
        f.write('\n'.join(r))
    print('\n'.join(r))
    if us.VIRHEET:
        print('Virheet:', *us.VIRHEET, sep='\n  ')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else None))

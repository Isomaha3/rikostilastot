# Lähdetarkistus 5.12.2026: nuorisotyöttömyys ja vuosien 2023–2024 rikosluvut

Sivun lukuja verrattiin Tilastokeskuksen julkaisuteksteihin. Tietoihin ei tehty muutoksia.
StatFin-rajapinta (pxdata.stat.fi) ei ollut tarkistusympäristön saatavilla, mutta stat.fi:n
julkaisusivut aukesivat. Julkaisuteksteissä luvut ovat pyöristettyjä, joten "täsmää"
tarkoittaa, että sivun tarkka luku pyöristyy julkaisun lukuun.

Tämä täydentää tarkistusta [2026-11-23-lahdetarkistus.md](2026-11-23-lahdetarkistus.md),
jossa vuodet 2024 ja 2025 tarkistettiin jo.

## Nuorisotyöttömyys (`DATA.tyottomyys`, taulu tyti/13aj)

Paneelia ei ollut tarkistettu aiemmin.

Lähteet:
[Työttömyysaste kasvoi kaikissa ikäryhmissä vuonna 2025](https://stat.fi/fi/julkaisu/cmfuy2oty1g1407w1mfcvn9xo),
[Työvoimatutkimus 2025, julkaistu 27.1.2026](https://stat.fi/fi/julkaisu/cmfpdadi40gsg07un1urfrm3q),
[Vuonna 2023 työvoimaa eli työllisiä ja työttömiä enemmän kuin edellisvuonna, julkaistu 14.3.2024](https://stat.fi/fi/julkaisu/cln01x1oukcgd0cutlb21ovup).

| Sarja | Vuosi | Sivu | Lähde | Tulos |
|---|---|---|---|---|
| Työttömyysaste 15–24 (`aste1524`) | 2025 | 21,8 % | 21,8 % | täsmää |
| | 2024 | 18,8 % | 18,8 % | täsmää |
| | 2023 | 16,2 % | 16,2 % | täsmää |
| | 2022 | 14,2 % | 14,2 % | täsmää |
| Työttömyysaste 15–74 (`aste1574`) | 2025 | 9,7 % | 9,7 % | täsmää |
| | 2024 | 8,4 % | 8,4 % (9,7 − 1,3 ja vertailutaulukko) | täsmää |
| | 2023 | 7,2 % | 7,2 % | täsmää |
| | 2022 | 6,8 % | 6,8 % (7,2 − 0,4) | täsmää |

Tulkintateksti "noin kaksi kertaa koko väestön tasoa" pitää paikkansa: suhde on 2,1–2,3
vuosina 2016, 2022 ja 2025. Myös "kääntynyt 2020-luvun alun pohjalukemista selvään nousuun"
pitää: 14,2 % (2022) → 21,8 % (2025).

Ei tarkistettu: nuorten työttömien määrä (`maara1524`) ja nuorten työllisyysaste
(`tyollisyys1524`), koska julkaisuteksteissä ei ole näitä lukuja. Teksteissä on vain
työttömien nuorten osuus samanikäisestä väestöstä (11,4 % vuonna 2025), joka on eri luku.
Vuosia 2016–2021 ei tarkistettu.

## Rikosluvut vuodelta 2023

Lähde: [Rikos- ja pakkokeinotilasto 2023, julkaistu 16.5.2024](https://stat.fi/fi/julkaisu/cln328ikz5bck0bvzrnax22se)
ja vuoden 2024 julkaisun muutosluvut ([5.6.2025](https://stat.fi/fi/julkaisu/cm1hhg8g57g4z07w0hje0yku9)).

| Sarja | Sivu 2023 | Julkaisu 2023 (5/2024) | Johdettu vuoden 2024 julkaisusta | Tulos |
|---|---|---|---|---|
| Henkirikokset | 57 | 57 | 89 − 32 = 57 | täsmää |
| Ryöstöt | 2 733 | 2 700 | 2 593 / 0,949 ≈ 2 730 | täsmää |
| Huumausainerikokset | 26 838 | 26 800 | ks. alla | täsmää |
| Pahoinpitelyt | 41 815 | 41 300 | 41 500 + runsaat 300 ≈ 41 800 | täsmää korjattuun lukuun |
| Varkausrikokset | 130 748 | 130 000 | 131 000 − 300 ≈ 130 700 | täsmää korjattuun lukuun |

Pahoinpitelyt ja varkausrikokset: toukokuun 2024 julkaisussa luvut olivat pienempiä, mutta
vuoden 2024 julkaisun muutosluvuista johdettu vuoden 2023 luku vastaa sivua. Tilastokeskus
on siis päivittänyt vuoden 2023 luvut jälkikäteen, ja sivu näyttää päivitetyt luvut, kuten
pitääkin, koska ne haetaan rajapinnasta.

## Huomio Tilastokeskuksen omasta tekstistä

Vuoden 2024 julkaisussa lukee: "Huumausainerikoksia tuli tietoon yhteensä 25 600, mikä on
1 200 tapausta edellisvuotta enemmän." Vuoden 2023 julkaisun mukaan luku oli 26 800, joten
muutos on todellisuudessa noin 1 200 tapausta vähemmän. Sivun luvut (26 838 → 25 618, −1 220)
vastaavat molempien vuosien määriä. Virhe näyttää olevan julkaisutekstin sanassa "enemmän",
ei sivun luvuissa. Sivulla ei ole tähän liittyvää tekstiä, joten muutosta ei tarvita.

## Avoimeksi jäi
- 2025 henkirikokset 80 vs. ennakko 84 ja 2025 varkausrikokset 149 566 vs. ennakko 147 900:
  lopullisen vuoden 2025 julkaisun teksti ei kerro näitä kokonaislukuja. Tarvitaan StatFin-taulu
  13gw (CSV kansioon Yöajo-tuotokset/Lähteet) tai pxdata.stat.fi:n salliminen.
- Nuorisotyöttömyyden määrä- ja työllisyysastesarjat sekä vuodet 2016–2021.

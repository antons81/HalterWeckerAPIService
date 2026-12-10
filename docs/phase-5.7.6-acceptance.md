# Phase 5.7.6 Austrian GTFS acceptance

37 of 40 windows passed window-scoped preparation, deterministic ZIP rebuild and provider-level SQLite checks. This is not a full release acceptance. City-package ownership failed independently. Steiermark transition windows failed on stop identity; sampled raw differences were fare zone IDs only. Transfer service_id remains unverified for reuse. The Python SQLite build lacked dbstat on the first measurements; missing metrics are marked as such.

## Archive provenance

| Provider | Year | Feed version | MVO version | SHA-256 | ZIP bytes | Allocated bytes | Trips | Stop times |
|---|---:|---|---|---|---:|---:|---:|---:|
| vor | 2026 | 20261203 | — | `3a3c3aafca3657663e42761815f19c1d8f849bf1a01f4cfa05e0622279a318d6` | 297111120 | 302055424 | 525010 | 10099909 |
| vor | 2027 | 20261204 | 29997 | `89ca95bfd8b16ead88b244cf6ce9fda833ed573b57e854ee10f48e7b7d3b42ee` | 125263280 | 134250496 | 170349 | 3271561 |
| steiermark | 2026 | 20261208 | — | `90e6115bebcc09950b60dc1a31da9f8574c95484094ea82856aa7f63d8a580c9` | 132644591 | 134283264 | 336247 | 5387547 |
| steiermark | 2027 | 20261210 | 30167 | `07c98af0795d849c5d086263f282e40eead20edc064b52b6c5b472a5b3456e69` | 65332048 | 66125824 | 136697 | 1458868 |
| salzburg | 2026 | 20261208 | — | `62934d519d3f4691e0689c7e886e9d9c5a46b549a614da55c1b43d3a2df04aa9` | 56975731 | 57737216 | 66911 | 1728702 |
| salzburg | 2027 | 20261210 | 30187 | `17be9f469def08e9063006fe039c49e4c8aa496cbb998c72766499684b799c89` | 23511315 | 24182784 | 18046 | 485272 |
| kaernten | 2026 | 20261205 | — | `22c40991c517bf9639a93d8d047c7a5aff594fcd5e8d84eb925e93d102225db9` | 103793083 | 117506048 | 77062 | 1277393 |
| kaernten | 2027 | 20261209 | 30177 | `93bf0a31a469b536665df40e4569344be24e54b7a0cb41852ecb1ff89f4dbdee` | 22215352 | 23101440 | 16732 | 305416 |
| ooevv | 2026 | 20261125 | — | `6dedc7b06d0a8a7637876f959c01cc2052d0f6eed2f83e9bea6bdcda32128a4d` | 103769474 | 117473280 | 45912 | 838885 |
| ooevv | 2027 | 20261125 | 29624 | `e04926a4125670f60c8d44239f08df152b8e2845a6f6043d357f396f8c3bc295` | 50900000 | 51445760 | 15034 | 301165 |
| tirol | 2026 | 20261209 | — | `985508563e46af1cbea6656481338f08f225ab5e0b67ddbc2b1ff45d7df944ee` | 167134989 | 167804928 | 76018 | 1702601 |
| tirol | 2027 | 20261209 | 30136 | `24875476a535aaa2d71f6b78b75f39bf1a4582e77e486fb22f21af69d18c9a52` | 71549757 | 83951616 | 27931 | 596603 |
| vorarlberg | 2026 | 20261209 | — | `975c8aff98d9381482b109ed972f171793b715910b8a68ea63edfc41bb510577` | 26020782 | 26279936 | 25688 | 485153 |
| vorarlberg | 2027 | 20261209 | 30126 | `f38451d7b23c648e2c228040c602873508988a16fe1d3de1dfa7cfead52f364d` | 18151684 | 18939904 | 23673 | 478811 |
| linz-ag | 2026 | 20261130 | — | `1384ed2bd18702a4bceffea21d2adcc13a471df8de2ae3c39893ce2c84eb43ff` | 2552455 | 3211264 | 7863 | 179562 |
| linz-ag | 2027 | 20261209 | 30194 | `b3d708f484f84a99c6e913dadd7e2e72e740cd14ca8878fb97b52b85f1456403` | 4559380 | 5308416 | 13601 | 312795 |

## Window results

Times include deterministic rebuild and the provider SQLite fixture. RSS is in bytes. Blank measurements were unavailable. Ownership checks used the actual provider city package where available, without the other providers in the unified database.

| Provider | Window | SQLite | Trips | Stop times | Prepared / allocated bytes | SQLite / allocated bytes | Operator bytes | Seconds | RSS | City mapping or rejection |
|---|---|---|---:|---:|---|---|---:|---:|---:|---|
| linz-ag | 2026-12-13 – 2026-12-27 | PASS | 5996 | 133566 | 1986718 / 1990656 | 48279552 / 48279552 | 0 | 9.91 | 156860416 | FAIL: Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4 |
| linz-ag | 2027-01-01 – 2027-01-14 | PASS | 10216 | 233271 | 2851068 / 2854912 | 55218176 / 55218176 | 0 | 10.88 | 142802944 | FAIL: Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4 |
| vor | 2026-12-01 – 2026-12-05 | PASS | 87986 | 1617405 | 23752643 / 23760896 | 366166016 / 369127424 | — | 196.42 | 323207168 | — |
| vor | 2026-12-10 – 2026-12-24 | PASS | 209992 | 3932055 | 44048659 / 44769280 | 875630592 / 889221120 | 20480 | 228.1 | 659619840 | — |
| vor | 2026-12-12 – 2026-12-26 | PASS | 207873 | 3892298 | 43894130 / 44691456 | 900280320 / 905998336 | 20480 | 226.07 | 661913600 | FAIL: Could not resolve provider ownership for package stop wien/at:49:491:7 |
| vor | 2026-12-13 – 2026-12-27 | PASS | 156046 | 2940286 | 37436573 / 38400000 | 666857472 / 671117312 | 20480 | 199.84 | 486539264 | FAIL: Could not resolve provider ownership for package stop wien/at:49:491:7 |
| vor | 2027-01-01 – 2027-01-14 | PASS | 145489 | 2752251 | 39733431 / 40730624 | 620376064 / 620785664 | 0 | 187.31 | 455606272 | FAIL: Could not resolve provider ownership for package stop wien/at:49:491:7 |
| steiermark | 2026-12-01 – 2026-12-05 | PASS | 37932 | 531860 | 9578527 / 9646080 | 157196288 / 168120320 | 0 | 205.24 | 433569792 | UNVERIFIED |
| steiermark | 2026-12-10 – 2026-12-24 | FAIL | — | — | — / — | — / — | — | 105.23 | 411598848 | Austrian annual components conflict in stops.txt for identifier ('at:41:10162:0:1',) |
| steiermark | 2026-12-12 – 2026-12-26 | FAIL | — | — | — / — | — / — | — | 105.08 | 411664384 | Austrian annual components conflict in stops.txt for identifier ('at:41:10162:0:1',) |
| steiermark | 2026-12-13 – 2026-12-27 | FAIL | — | — | — / — | — / — | — | 101.33 | 411598848 | Austrian annual components conflict in stops.txt for identifier ('at:45:52401:0:1',) |
| steiermark | 2027-01-01 – 2027-01-14 | PASS | 78297 | 1132648 | 19741055 / 19898368 | 352886784 / 369127424 | 0 | 225.63 | 415170560 | UNVERIFIED |
| salzburg | 2026-12-01 – 2026-12-05 | PASS | 11458 | 306276 | 2524213 / 2527232 | 78843904 / 84602880 | 0 | 33.64 | 163446784 | FAIL: Could not resolve provider ownership for package stop salzburg/salzburg:at:45:56533:5 |
| salzburg | 2026-12-10 – 2026-12-24 | PASS | 28321 | 765018 | 5963935 / 6860800 | 194723840 / 201584640 | 86016 | 45.38 | 194134016 | FAIL: Could not resolve provider ownership for package stop salzburg/salzburg:at:45:56533:5 |
| salzburg | 2026-12-12 – 2026-12-26 | PASS | 26520 | 711323 | 5541601 / 5869568 | 181743616 / 184819712 | 98304 | 43.48 | 190791680 | FAIL: Could not resolve provider ownership for package stop salzburg/salzburg:at:45:56533:5 |
| salzburg | 2026-12-13 – 2026-12-27 | PASS | 19873 | 533339 | 4154359 / 4829184 | 136040448 / 151621632 | 73728 | 39.32 | 175570944 | FAIL: Could not resolve provider ownership for package stop salzburg/salzburg:at:45:56533:5 |
| salzburg | 2027-01-01 – 2027-01-14 | PASS | 15754 | 428077 | 3372808 / 3776512 | 109035520 / 118218752 | 0 | 36.31 | 169705472 | FAIL: Could not resolve provider ownership for package stop salzburg/salzburg:at:45:56533:5 |
| kaernten | 2026-12-01 – 2026-12-05 | PASS | 9693 | 175325 | 2610952 / 2613248 | 44265472 / 44265472 | 0 | 39.52 | 143572992 | FAIL: Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9 |
| kaernten | 2026-12-10 – 2026-12-24 | PASS | 22044 | 398997 | 5285055 / 5296128 | 99094528 / 100691968 | 655360 | 46.92 | 187973632 | FAIL: Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9 |
| kaernten | 2026-12-12 – 2026-12-26 | PASS | 21306 | 387409 | 5143833 / 5255168 | 96296960 / 100691968 | 606208 | 46.69 | 187957248 | FAIL: Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9 |
| kaernten | 2026-12-13 – 2026-12-27 | PASS | 15268 | 278593 | 3893566 / 3895296 | 69943296 / 83914752 | 462848 | 43.2 | 175325184 | FAIL: Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9 |
| kaernten | 2027-01-01 – 2027-01-14 | PASS | 15665 | 285514 | 3799848 / 3801088 | 71143424 / 83914752 | 0 | 42.57 | 175243264 | FAIL: Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9 |
| ooevv | 2026-12-01 – 2026-12-05 | PASS | 11913 | 234145 | 4023458 / 4026368 | 64630784 / 65040384 | 0 | 22.33 | 169197568 | FAIL: Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1 |
| ooevv | 2026-12-10 – 2026-12-24 | PASS | 24969 | 494145 | 5964178 / 5971968 | 131526656 / 134246400 | 81920 | 29.4 | 194609152 | FAIL: Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1 |
| ooevv | 2026-12-12 – 2026-12-26 | PASS | 24685 | 488732 | 5927137 / 6955008 | 129724416 / 134246400 | 90112 | 29 | 189186048 | FAIL: Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1 |
| ooevv | 2026-12-13 – 2026-12-27 | PASS | 15971 | 319764 | 4824593 / 5648384 | 85065728 / 100691968 | 69632 | 24.33 | 171360256 | FAIL: Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1 |
| ooevv | 2027-01-01 – 2027-01-14 | PASS | 14212 | 286891 | 4850205 / 4853760 | 78168064 / 83914752 | 0 | 23.3 | 171278336 | FAIL: Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1 |
| tirol | 2026-12-01 – 2026-12-05 | PASS | 12500 | 264542 | 4062738 / 4063232 | 63447040 / 63991808 | 0 | 40.11 | 172998656 | FAIL: Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4 |
| tirol | 2026-12-10 – 2026-12-24 | PASS | 33724 | 701136 | 9080627 / 9637888 | 164012032 / 167800832 | 110592 | 51.65 | 210403328 | FAIL: Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4 |
| tirol | 2026-12-12 – 2026-12-26 | PASS | 33587 | 699658 | 9063569 / 9572352 | 163393536 / 167800832 | 110592 | 52.04 | 211550208 | FAIL: Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4 |
| tirol | 2026-12-13 – 2026-12-27 | PASS | 27722 | 579214 | 7740586 / 8515584 | 135008256 / 151023616 | 45056 | 48.6 | 197427200 | FAIL: Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4 |
| tirol | 2027-01-01 – 2027-01-14 | PASS | 21438 | 449983 | 6456821 / 6631424 | 104566784 / 117469184 | 0 | 44.43 | 191823872 | FAIL: Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4 |
| vorarlberg | 2026-12-01 – 2026-12-05 | PASS | 11714 | 222313 | 3757082 / 3760128 | 61747200 / 61853696 | 0 | 45.93 | 168329216 | FAIL: Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4 |
| vorarlberg | 2026-12-10 – 2026-12-24 | PASS | 29829 | 588221 | 9006762 / 10002432 | 161955840 / 167809024 | 69632 | 56.52 | 211140608 | FAIL: Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4 |
| vorarlberg | 2026-12-12 – 2026-12-26 | PASS | 30368 | 602521 | 9191015 / 10010624 | 165646336 / 168574976 | 77824 | 56.57 | 210337792 | FAIL: Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4 |
| vorarlberg | 2026-12-13 – 2026-12-27 | PASS | 24379 | 490968 | 7581981 / 7913472 | 134078464 / 134676480 | 69632 | 53.23 | 197787648 | FAIL: Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4 |
| vorarlberg | 2027-01-01 – 2027-01-14 | PASS | 20563 | 421640 | 6479464 / 6668288 | 114765824 / 117469184 | 0 | 51.19 | 187301888 | FAIL: Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4 |
| linz-ag | 2026-12-01 – 2026-12-05 | PASS | 4798 | 105945 | 1266465 / 1269760 | 25653248 / 25653248 | 0 | 7.52 | 95158272 | FAIL: Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4 |
| linz-ag | 2026-12-10 – 2026-12-24 | PASS | 5992 | 133507 | 2314578 / 2318336 | 64135168 / 64135168 | 0 | 11.21 | 188514304 | FAIL: Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4 |
| linz-ag | 2026-12-12 – 2026-12-26 | PASS | 5996 | 133566 | 2249025 / 2252800 | 58834944 / 58834944 | 0 | 10.95 | 182517760 | FAIL: Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4 |

## Additional checks

- `linz-ag 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=53012`
- `linz-ag 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=93224`
- `vor 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=1059804`
- `vor 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=1954184`
- `vor 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=1938664`
- `vor 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=1565008`
- `vor 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=1489988`
- `steiermark 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=427804`
- `steiermark 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=687944`
- `steiermark 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=721008`
- `steiermark 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=572748`
- `steiermark 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=675580`
- `salzburg 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=198296`
- `salzburg 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=371512`
- `salzburg 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=353796`
- `salzburg 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=285532`
- `salzburg 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=261760`
- `kaernten 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=203940`
- `kaernten 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=295324`
- `kaernten 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=295984`
- `kaernten 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=243272`
- `kaernten 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=526232`
- `ooevv 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=268304`
- `ooevv 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=373228`
- `ooevv 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=370880`
- `ooevv 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=305148`
- `ooevv 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=548152`
- `tirol 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=351560`
- `tirol 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=526960`
- `tirol 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=525260`
- `tirol 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=471424`
- `tirol 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=853308`
- `vorarlberg 2026-12-01/2026-12-05 peak_allocated_KiB_sampled=132792`
- `vorarlberg 2026-12-10/2026-12-24 peak_allocated_KiB_sampled=291896`
- `vorarlberg 2026-12-12/2026-12-26 peak_allocated_KiB_sampled=291472`
- `vorarlberg 2026-12-13/2026-12-27 peak_allocated_KiB_sampled=236056`
- `vorarlberg 2027-01-01/2027-01-14 peak_allocated_KiB_sampled=220872`
- `{"source":"vor","productionInvocation":"FAIL","reason":"Austrian registry must cover exactly the eight configured cities"}`
- `{"source":"vor","semanticYear":2026,"status":"verified","providerSpecific":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","transferColumns":[],"unsupported":[]}`
- `{"source":"vor","semanticYear":2027,"status":"verified","providerSpecific":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","transferColumns":[],"unsupported":[]}`
- `{"source":"steiermark","productionInvocation":"UNVERIFIED","reason":"real stop packages unavailable"}`
- `{"source":"steiermark","semanticYear":2026,"status":"unverified","providerSpecific":"35a3f649fd0e3be5c52091443fb3146e0a526076300c5292e60b7cdbbcab5586","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"steiermark","semanticYear":2027,"status":"unverified","providerSpecific":"1d58e0347bcad373e32f610084ff47669d7393d59bbedf954d94719d9adab53a","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"salzburg","productionInvocation":"FAIL","reason":"Austrian registry must cover exactly the eight configured cities"}`
- `{"source":"salzburg","semanticYear":2026,"status":"verified","providerSpecific":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","transferColumns":[],"unsupported":[]}`
- `{"source":"salzburg","semanticYear":2027,"status":"verified","providerSpecific":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","transferColumns":[],"unsupported":[]}`
- `{"source":"kaernten","productionInvocation":"FAIL","reason":"Could not resolve provider ownership for package stop klagenfurt/kaernten:at:42:3639:9"}`
- `{"source":"kaernten","semanticYear":2026,"status":"unverified","providerSpecific":"f8d5f59b333577323d9bb9abd981cf2796b470f663a97b29eed043b5c0f6d62f","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"kaernten","semanticYear":2027,"status":"unverified","providerSpecific":"96150eceff6f331e4db425e50b8a75b2991b53f4ec9d4bbb2ef4fbbd2d38f586","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"ooevv","productionInvocation":"FAIL","reason":"Could not resolve provider ownership for package stop linz/ooevv:at:44:44360:1"}`
- `{"source":"ooevv","semanticYear":2026,"status":"unverified","providerSpecific":"efcddb8cdad7d55ff0878daba6f89033104721db2ddfede35e1378b0c60b14f6","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"ooevv","semanticYear":2027,"status":"unverified","providerSpecific":"2a62713b679b9024baf099ebc20fb633be40cafc2801330fe34449fbf33ef453","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"tirol","productionInvocation":"FAIL","reason":"Could not resolve provider ownership for package stop innsbruck/tirol:at:47:64237:0:4"}`
- `{"source":"tirol","semanticYear":2026,"status":"unverified","providerSpecific":"3dae2a05aee20d3eefdecce8c1a41e74af1d64dcd6f7f1198a9c9b8fd20ef245","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"tirol","semanticYear":2027,"status":"unverified","providerSpecific":"7712d065f0004916b05d5bad0552f7ca298c3b4c66d0357dc19ef8926fa02035","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"vorarlberg","productionInvocation":"FAIL","reason":"Could not resolve provider ownership for package stop bregenz/vorarlberg:at:48:1098:4"}`
- `{"source":"vorarlberg","semanticYear":2026,"status":"unverified","providerSpecific":"1af1ec61e0ad3c8b017f28c3496a1a290527434088433536a147b1936d5f78b4","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"vorarlberg","semanticYear":2027,"status":"unverified","providerSpecific":"c00e4c084ca01313554a958c97dbf95ea88210a1dc3d50a296fc027bdfa4af33","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"linz-ag","productionInvocation":"FAIL","reason":"Could not resolve provider ownership for package stop linz/linz-ag:at:44:41072:4"}`
- `{"source":"phase576-linz-final.YlHe7e","semanticYear":2026,"status":"unverified","providerSpecific":"8b17a2f17cd2af9338ff73633a47224cbd9c805c24f2da2bb7aea39547ddec8e","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`
- `{"source":"phase576-linz-final.YlHe7e","semanticYear":2027,"status":"unverified","providerSpecific":"691fd3e335eede0c6c72cef379da3c317309c72e414aa2fcbca5e976bcf8cbf4","transferColumns":["service_id"],"unsupported":[{"name":"transfers.txt","reason":"unreviewed-columns"}]}`

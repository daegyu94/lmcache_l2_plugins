## Store/load ratio sweep (fleet GiB/s, median of 3 blocks; hit)

**pNFS (Lattice)**

| store % | fs_native | nixl_dyn | manifest_fs | load p50/p99 ms (fs_native, nixl_dyn, manifest_fs) |
|---|---|---|---|---|
| 0 | 20.24 (1.000) | 10.78 (1.000) | 18.13 (1.000) | 49/73, 90/296, 52/100 |
| 20 | 9.81 (1.000) | 4.90 (1.000) | 15.56 (1.000) | 37/61, 131/469, 52/96 |
| 40 | 5.98 (1.000) | 3.51 (1.000) | 12.29 (1.000) | 36/56, 203/512, 52/107 |
| 60 | 4.44 (1.000) | 2.73 (1.000) | 9.51 (1.000) | 36/53, 299/537, 51/112 |
| 80 | 3.44 (1.000) | 2.29 (1.000) | 7.61 (1.000) | 36/49, 339/536, 50/122 |
| 100 | 2.84 (-) | 1.91 (-) | 6.28 (-) | -/-, -/-, -/- |

carry-over check (first fraction repeated at the end of each session): fs_native 0%: 20.25; nixl_dyn 0%: 10.66; manifest_fs 0%: 17.69; nixl_dyn 0%: 10.66; manifest_fs 0%: 18.10; fs_native 0%: 20.25; manifest_fs 40%: 12.41; fs_native 40%: 5.87; nixl_dyn 40%: 3.40

failed cells: 0

**CephFS**

| store % | fs_native | nixl_dyn | manifest_fs | load p50/p99 ms (fs_native, nixl_dyn, manifest_fs) |
|---|---|---|---|---|
| 0 | 11.69 (1.000) | 11.82 (1.000) | 11.82 (1.000) | 84/137, 83/133, 83/138 |
| 20 | 6.29 (1.000) | 7.54 (1.000) | 7.46 (1.000) | 54/123, 73/382, 70/346 |
| 40 | 4.28 (1.000) | 5.41 (1.000) | 5.22 (1.000) | 50/116, 77/462, 66/450 |
| 60 | 3.26 (1.000) | 3.98 (1.000) | 4.04 (1.000) | 47/101, 88/486, 68/430 |
| 80 | 2.61 (1.000) | 3.29 (1.000) | 3.29 (1.000) | 49/91, 101/603, 66/476 |
| 100 | 2.19 (-) | 2.89 (-) | 2.84 (-) | -/-, -/-, -/- |

carry-over check (first fraction repeated at the end of each session): fs_native 0%: 11.69; nixl_dyn 0%: 12.30; manifest_fs 0%: 11.28; nixl_dyn 0%: 11.29; manifest_fs 0%: 11.75; fs_native 0%: 11.84; manifest_fs 40%: 5.04; fs_native 40%: 4.09; nixl_dyn 40%: 5.29

failed cells: 0

**GlusterFS**

| store % | fs_native | nixl_dyn | manifest_fs | load p50/p99 ms (fs_native, nixl_dyn, manifest_fs) |
|---|---|---|---|---|
| 0 | 8.46 (1.000) | 2.62 (1.000) | 6.88 (1.000) | 112/243, 386/456, 140/244 |
| 20 | 3.60 (1.000) | 1.41 (1.000) | 5.42 (1.000) | 74/146, 412/2303, 121/228 |
| 40 | 2.08 (1.000) | 0.98 (1.000) | 4.54 (1.000) | 75/139, 418/2484, 122/217 |
| 60 | 1.57 (1.000) | 0.78 (1.000) | 3.69 (1.000) | 75/149, 1312/2594, 125/202 |
| 80 | 1.14 (1.000) | 0.57 (1.000) | 3.36 (1.000) | 78/106, 2177/3207, 126/204 |
| 100 | 0.93 (-) | 0.51 (-) | 2.95 (-) | -/-, -/-, -/- |

carry-over check (first fraction repeated at the end of each session): fs_native 0%: 8.38; nixl_dyn 0%: 2.58; manifest_fs 0%: 8.06; nixl_dyn 0%: 2.62; manifest_fs 0%: 6.17; fs_native 0%: 8.33; manifest_fs 40%: 4.59; fs_native 40%: 2.05; nixl_dyn 40%: 0.96

failed cells: 0

## Mixed fleet (writers + lookups; median of 3 adapter orders)

| FS | adapter | store GiB/s | lookup p50/p99 ms | stored-key hit | server meta ops/GiB |
|---|---|---|---|---|---|
| pNFS (Lattice) | fs_native | 0.50 | 9.30/17.45 | 1.000 | 32045.0 |
| pNFS (Lattice) | nixl_dyn | 0.36 | 98.04/258.71 | 1.000 | 14548.8 |
| pNFS (Lattice) | manifest_fs | 3.30 | 0.18/0.62 | 0.999 | 56.5 |
| CephFS | fs_native | 1.98 | 0.54/23.38 | 1.000 | 2157.6 |
| CephFS | nixl_dyn | 2.25 | 11.66/73.33 | 1.000 | 1944.9 |
| CephFS | manifest_fs | 2.20 | 0.17/0.45 | 0.997 | 2.1 |
| GlusterFS | fs_native | 0.15 | 41.46/108.93 | 1.000 | 166768.9 |
| GlusterFS | nixl_dyn | 0.14 | 748.43/949.64 | 1.000 | 114642.1 |
| GlusterFS | manifest_fs | 1.85 | 0.14/0.51 | 0.999 | 453.2 |

## Metadata-server stress from another tenant (none / medium / heavy)

| FS | adapter | store GiB/s | lookup p99 ms | time-to-visible s |
|---|---|---|---|---|
| pNFS (Lattice) | fs_native | 0.50 / 0.33 / 0.18 | 18.10 / 29.14 / 44.70 | 29.826 / 29.818 / 29.647 |
| pNFS (Lattice) | nixl_dyn | 0.32 / 0.34 / 0.17 | 242.78 / 264.79 / 560.31 | 29.704 / 29.748 / 29.623 |
| pNFS (Lattice) | manifest_fs | 3.45 / 3.33 / 2.92 | 0.63 / 0.65 / 0.65 | 0.027 / 0.025 / 0.023 |
| CephFS | fs_native | 2.00 / 1.54 / 1.27 | 22.92 / 65.71 / 271.24 | 0.014 / 0.012 / 0.651 |
| CephFS | nixl_dyn | 2.07 / 2.09 / 1.35 | 77.39 / 175.47 / 1527.20 | 0.050 / 0.021 / 1.025 |
| CephFS | manifest_fs | 2.44 / 2.26 / 2.16 | 0.44 / 0.49 / 0.43 | 0.029 / 0.027 / 0.026 |
| GlusterFS | fs_native | 0.13 / 0.17 / 0.05 | 105.51 / 115.29 / 299.31 | 0.070 / 0.040 / 0.092 |
| GlusterFS | nixl_dyn | 0.14 / 0.17 / 0.07 | 931.08 / 910.09 / 1971.31 | 0.079 / 0.036 / 0.081 |
| GlusterFS | manifest_fs | 1.83 / 1.77 / 1.47 | 0.49 / 0.57 / 0.56 | 0.027 / 0.024 / 0.023 |

## Concurrency (batches in flight per instance, 50 % store; GiB/s, load p50/p99 ms, CPU s/GiB)

| FS | W | fs_native | nixl_dyn | manifest_fs |
|---|---|---|---|---|
| pNFS (Lattice) | 1 | 4.69, 32/48, 0.132 | 3.14, 63/88, 0.122 | 9.79, 31/47, 0.242 |
| pNFS (Lattice) | 4 | 5.42, 37/61, 0.128 | 3.18, 581/1113, 0.132 | 11.61, 106/206, 0.248 |
| pNFS (Lattice) | 8 | 5.61, 37/115, 0.128 | 3.20, 1267/2076, 0.129 | 11.88, 201/483, 0.244 |
| pNFS (Lattice) | 16 | 5.82, 39/239, 0.128 | 3.34, 2641/3632, 0.127 | 12.39, 208/1040, 0.243 |
| CephFS | 1 | 3.48, 40/71, 0.085 | 4.35, 47/86, 0.114 | 4.41, 43/76, 0.222 |
| CephFS | 4 | 4.03, 44/116, 0.088 | 5.27, 171/938, 0.181 | 5.22, 102/652, 0.241 |
| CephFS | 8 | 4.18, 45/204, 0.092 | 5.19, 408/2184, 0.227 | 5.37, 279/1701, 0.236 |
| CephFS | 16 | 4.46, 48/449, 0.096 | 4.86, 1002/4897, 0.276 | 5.54, 284/2996, 0.239 |
| GlusterFS | 1 | 1.60, 67/108, 0.161 | 0.79, 201/338, 0.199 | 3.75, 94/177, 0.321 |
| GlusterFS | 4 | 1.95, 74/229, 0.160 | 0.89, 2540/6281, 0.197 | 4.62, 112/219, 0.319 |
| GlusterFS | 8 | 2.11, 76/366, 0.158 | 0.93, 5399/10646, 0.199 | 4.79, 150/1098, 0.321 |
| GlusterFS | 16 | 2.43, 79/793, 0.161 | 0.97, 13481/19480, 0.215 | 4.67, 166/3156, 0.325 |

## load_priority A/B (manifest_fs; off -> on; medians of 2 blocks)

| FS | W | store % | GiB/s | load p50 ms | load p99 ms | store p50 ms |
|---|---|---|---|---|---|---|
| pNFS (Lattice) | 4 | 20 | 18.38 -> 17.87 | 85 -> 69 | 159 -> 153 | 199 -> 262 |
| pNFS (Lattice) | 4 | 50 | 11.82 -> 11.40 | 96 -> 72 | 192 -> 206 | 239 -> 265 |
| pNFS (Lattice) | 16 | 20 | 19.25 -> 19.14 | 446 -> 74 | 716 -> 392 | 402 -> 1812 |
| pNFS (Lattice) | 16 | 50 | 12.82 -> 11.97 | 184 -> 76 | 464 -> 220 | 1101 -> 1300 |
| CephFS | 4 | 20 | 8.42 -> 8.27 | 121 -> 105 | 507 -> 474 | 569 -> 651 |
| CephFS | 4 | 50 | 5.16 -> 5.16 | 144 -> 114 | 850 -> 645 | 528 -> 573 |
| CephFS | 16 | 20 | 9.52 -> 9.14 | 282 -> 142 | 1164 -> 786 | 3021 -> 3927 |
| CephFS | 16 | 50 | 5.79 -> 5.62 | 274 -> 161 | 1216 -> 872 | 2443 -> 2632 |
| GlusterFS | 4 | 20 | 5.18 -> 5.60 | 168 -> 148 | 405 -> 317 | 1177 -> 1129 |
| GlusterFS | 4 | 50 | 4.30 -> 4.35 | 126 -> 124 | 322 -> 265 | 774 -> 762 |
| GlusterFS | 16 | 20 | 7.15 -> 6.61 | 174 -> 185 | 1160 -> 1319 | 5337 -> 5604 |
| GlusterFS | 16 | 50 | 5.08 -> 4.93 | 128 -> 134 | 782 -> 726 | 3247 -> 3303 |

## Eviction and extremes (manifest_fs, 80 % store)

| FS | run | store GiB/s | load GiB/s | hit | store p99 ms | failed store batches | errors | stuck |
|---|---|---|---|---|---|---|---|---|
| pNFS (Lattice) | dropstorm | 5.35 | 0.01 | 0.006 | 305 | 0 | 0 | 0 |
| pNFS (Lattice) | seg64m | 5.42 | 0.23 | 0.160 | 284 | 0 | 0 | 0 |
| pNFS (Lattice) | seg1g | 6.18 | 0.32 | 0.214 | 285 | 0 | 0 | 0 |
| CephFS | dropstorm | 2.64 | 0.01 | 0.016 | 736 | 0 | 0 | 0 |
| CephFS | seg64m | 2.66 | 0.20 | 0.305 | 748 | 0 | 0 | 0 |
| CephFS | seg1g | 2.80 | 0.35 | 0.496 | 960 | 0 | 0 | 0 |
| CephFS | quota | 0.30 | 4.52 | 1.000 | 258 | 5698 | 0 | 0 |
| CephFS | quota | 1.93 | 2.05 | 1.000 | 709 | 1865 | 0 | 0 |
| GlusterFS | dropstorm | 2.63 | 0.01 | 0.014 | 580 | 0 | 0 | 0 |
| GlusterFS | seg64m | 2.67 | 0.23 | 0.344 | 572 | 0 | 0 | 0 |
| GlusterFS | seg1g | 2.78 | 0.32 | 0.464 | 595 | 0 | 0 | 0 |

## Live-set sensitivity (1 MiB objects)

| FS | GiB/instance | entries per reader | B/entry | visible after fill s | restart to all visible s | lookup p50/p99 ms | store p99 / max ms |
|---|---|---|---|---|---|---|---|
| pNFS (Lattice) | 8 | 32768 | 444 | 0.16 | 1.54 | 0.46/1.20 | 178 / 193 |
| pNFS (Lattice) | 32 | 131072 | 364 | 0.15 | 1.88 | 0.35/1.13 | 163 / 230 |
| pNFS (Lattice) | 128 | 524288 | 341 | 0.28 | 3.69 | 0.25/1.41 | 180 / 476 |
| CephFS | 8 | 32768 | 433 | 0.26 | 1.53 | 0.62/1.40 | 619 / 712 |
| CephFS | 32 | 131072 | 361 | 0.22 | 2.07 | 0.71/1.41 | 651 / 939 |
| CephFS | 128 | 524288 | 406 | 0.19 | 6.81 | 0.23/1.43 | 702 / 1123 |
| GlusterFS | 8 | 32768 | 438 | 0.17 | 1.62 | 0.29/0.51 | 292 / 318 |
| GlusterFS | 32 | 131072 | 359 | 0.18 | 2.08 | 0.31/0.49 | 270 / 358 |
| GlusterFS | 128 | 524288 | 338 | 0.23 | 3.72 | 0.33/0.99 | 264 / 557 |

## Refresh periods (manifest_fs; idle cost of 4 instances, time-to-visible)

| FS | refresh_ms | miss_refresh_ms | server ops/s idle | CPU cores/node idle | visible s (med/max) |
|---|---|---|---|---|---|
| pNFS (Lattice) | 50 | 20 | mds_meta 40.1, mds_data 0.0 | 0.030 | 0.026/0.050 |
| pNFS (Lattice) | 200 | 20 | mds_meta 12.4, mds_data 0.0 | 0.010 | 0.027/0.199 |
| pNFS (Lattice) | 1000 | 20 | mds_meta 6.9, mds_data 0.0 | 0.004 | 0.027/0.984 |
| pNFS (Lattice) | 5000 | 20 | mds_meta 2.4, mds_data 0.0 | 0.003 | 0.027/5.000 |
| pNFS (Lattice) | 200 | 0 | mds_meta 12.4, mds_data 0.0 | 0.010 | 0.171/0.194 |
| pNFS (Lattice) | 1000 | 0 | mds_meta 6.9, mds_data 0.0 | 0.004 | 0.964/0.986 |
| pNFS (Lattice) | 5000 | 0 | mds_meta 2.4, mds_data 0.0 | 0.003 | 4.962/5.006 |
| CephFS | 50 | 20 | mds 0.0 | 0.037 | 0.027/0.051 |
| CephFS | 200 | 20 | mds 0.0 | 0.011 | 0.028/0.195 |
| CephFS | 1000 | 20 | mds 0.1 | 0.005 | 0.027/0.978 |
| CephFS | 5000 | 20 | mds 0.0 | 0.003 | 0.028/4.982 |
| CephFS | 200 | 0 | mds 0.0 | 0.011 | 0.148/0.174 |
| CephFS | 1000 | 0 | mds 0.1 | 0.004 | 0.951/0.975 |
| CephFS | 5000 | 0 | mds 0.0 | 0.003 | 4.949/4.976 |
| GlusterFS | 50 | 20 | brick_meta 213.1, brick_data 437.0 | 0.032 | 0.027/0.050 |
| GlusterFS | 200 | 20 | brick_meta 83.3, brick_data 121.4 | 0.010 | 0.026/0.168 |
| GlusterFS | 1000 | 20 | brick_meta 18.5, brick_data 24.7 | 0.004 | 0.026/0.960 |
| GlusterFS | 5000 | 20 | brick_meta 0.0, brick_data 4.2 | 0.003 | 0.027/4.975 |
| GlusterFS | 200 | 0 | brick_meta 83.9, brick_data 121.2 | 0.010 | 0.143/0.149 |
| GlusterFS | 1000 | 0 | brick_meta 18.8, brick_data 24.5 | 0.004 | 0.934/0.983 |
| GlusterFS | 5000 | 0 | brick_meta 0.0, brick_data 4.2 | 0.003 | 4.938/4.969 |

## Serving replay through 4 LMCache MP servers (shared prefixes, random routing)

| FS | adapter | req/s | prefix hit (seen) | from other server | other server by age 0-1/1-5/5-30/30+ s | lookup p50/p99 ms | retrieve p50/p99 ms |
|---|---|---|---|---|---|---|---|
| pNFS (Lattice) | fs_native | 69.2 | 0.877 | 0.839 | 0.150 (40) / 0.495 (210) / 0.934 (1368) / 0.816 (1336) | 55.75/105.90 | 34.70/95.61 |
| pNFS (Lattice) | nixl_dyn | 48.4 | 0.860 | 0.814 | 0.259 (27) / 0.453 (137) / 0.922 (977) / 0.766 (880) | 58.51/682.00 | 30.06/91.32 |
| pNFS (Lattice) | manifest_fs | 72.1 | 0.981 | 0.981 | 0.841 (44) / 0.995 (207) / 0.979 (1489) / 0.986 (1371) | 6.74/112.77 | 50.28/122.45 |
| CephFS | fs_native | 71.2 | 0.878 | 0.843 | 0.222 (45) / 0.500 (200) / 0.938 (1469) / 0.809 (1324) | 7.04/110.49 | 54.80/124.29 |
| CephFS | nixl_dyn | 66.3 | 0.881 | 0.842 | 0.268 (41) / 0.498 (205) / 0.938 (1346) / 0.814 (1235) | 57.19/111.73 | 41.36/101.88 |
| CephFS | manifest_fs | 73.7 | 0.986 | 0.986 | 0.943 (35) / 0.987 (238) / 0.988 (1499) / 0.985 (1371) | 7.07/109.16 | 49.45/115.69 |
| GlusterFS | fs_native | 54.8 | 0.848 | 0.802 | 0.256 (39) / 0.481 (189) / 0.901 (1014) / 0.785 (1063) | 56.39/577.47 | 34.03/97.49 |
| GlusterFS | nixl_dyn | 19.0 | 0.774 | 0.700 | 0.000 (7) / 0.458 (48) / 0.863 (351) / 0.569 (311) | 211.94/2593.47 | 31.06/80.99 |
| GlusterFS | manifest_fs | 72.6 | 0.989 | 0.988 | 0.907 (43) / 0.991 (219) / 0.989 (1474) / 0.988 (1372) | 7.32/109.51 | 51.27/116.17 |


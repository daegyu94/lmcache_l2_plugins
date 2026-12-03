# kvlog: KV-aware 로그 구조 multi-NVMe L2 plugin 설계 (초안)

상태: 구현 및 검증 진행 중 (2026-12-03). 대상: `lmcache_l2_plugins/kvlog/`, `rust/kvlog_native/`. 작성일: 2026-12-01.

엔진은 Rust(`rust/kvlog_native`, io_uring)이고 Python은 L2 API만 맡는 얇은 shell(`native_adapter.py`)이다.
이 문서는 처음 설계 초안이다. 현재 구현과 계약은 `README.md`와 `native-port.md`가 기준이다.

## 0. 요약

kvlog는 노드 로컬 NVMe SSD 여러 대를 하나의 LMCache MP L2 adapter로 관리하는 plugin이다.
RAID나 hash striping을 그대로 쓰지 않고, KV cache의 특성(불변, 손실 허용, prefix 단조 가치,
lookup 시점에 접근 chain을 미리 앎, 큰 write 양)을 이용해 다음을 한다.

- **D1 GC 없는 디바이스별 순환 세그먼트 로그**: object를 큰 segment에 가변 크기로 append하고,
  eviction은 가장 오래된 segment를 통째로 버리는 것으로 끝낸다. valid data 복사가 없다.
- **D2 Prefix-Striped Placement(PSP)**: prefix chain의 (chunk 위치, rank) 격자를 디바이스에
  결정적으로 round-robin 배치한다. 어떤 prefix를 읽어도 디바이스 간 편차가 stripe unit 하나 이내다.
- **D3 Epoch 동기 reclaim**: 같은 시점에 쓰인 gang과 prefix가 같은 epoch에 함께 지워지고,
  parent link로 orphan suffix를 정리한다.
- **D4 Prefix 순서 읽기, read 우선, tail-first shedding**: 한 요청의 가치 있는 앞부분부터 끝낸다.
- **D5 Proven graduation과 endurance 예산**: 재사용이 확인된 gang만 다시 쓰거나 QLC로 옮기고,
  쓰기 양을 DWPD 예산으로 묶는다.
- **D6 Journal 없는 복구와 디바이스 장애 격리**: segment summary로 index를 재구성하고,
  디바이스 하나가 죽으면 그 몫만 miss가 된다.

core 변경 없이 공개 `L2AdapterInterface`만 쓴다. 단순 hash striping은 core 쪽 #4260, #4752가
맡고, kvlog는 디바이스를 가로지르는 상태가 필요한 기능만 맡는다.

### 0.1 구현 상태 (2026-12-02)

| 항목 | 상태 |
|---|---|
| D1 GC 없는 디바이스별 세그먼트 로그 | 구현 |
| D2 PSP, gang/prefix 단위 reclaim | 구현 (parent link 없는 gang 단위) |
| D3 epoch 동기 reclaim | gang 회수는 구현, parent link와 orphan suffix 정리는 미구현 |
| D4 prefix 순서 읽기, read/write in-flight 분리, write aging | 구현 |
| D5 proven graduation, endurance token bucket | 미구현 (단일 tier) |
| D6 journal 없는 복구 | 구현 (v4 object/tombstone seq, scan resync) |
| 디바이스 장애 격리 (open/scan/runtime) | 구현 |
| durable delete (tombstone) | 구현 (v4, 재시작 후 부활 없음) |
| `get_usage`, `list_l2_keys`, `supports_global_eviction=False` | 구현 |
| segment summary, 64-shard index, discard, reconfigure/drain | 미구현 |
| tombstone compaction | 구현 (seq 기반 carry-forward) |
| steady-state 디바이스 WAF | 미측정 (아래는 fresh-fill 결과) |
| 엔진 | Rust (디바이스마다 io_uring), Python은 L2 shell |

## 1. 배경

### 1.1 현재 선택지와 한계

| 방식 | 장점 | 한계 |
|---|---|---|
| md RAID0 + XFS + fs_native | 코드 변경 없음, 대역폭 선형 확장 (#5078: 8x NVMe RAID0에서 약 54 GB/s) | 한 대 장애가 cache 전체 손실. 디바이스 종류 혼합 불가. md 위에서 디바이스별 스케줄링, uring_cmd 불가. 파일 덮어쓰기로 디바이스 WAF 증가. object당 FS 비용 |
| N x fs_native + StripedStorePolicy (#4260, open) | 디바이스별 adapter라 accounting, health가 분리됨 | BLAKE3 hash라 요청 단위 부하 불균형. lookup이 모든 adapter로 fan-out(v2에서 일부 해결). 디바이스별 독립 LRU라 rank 일부만 남는 gang 파손. L2 간 이동 불가 |
| fs_native stable placement (#4752, open) | rendezvous hashing으로 디스크 추가 시 remap 약 11%, 재시작 복구, stale GC | 동종 디스크 가정, weighted placement 범위 밖. 배치가 key에만 의존 |
| adapter 안 multi-device (#3210, closed) | 2x PM1753에서 read 1.94x | `local_rank % N`이라 TP=1이면 1대만 씀. maintainer 지적: modulo 매핑이 디바이스 변경에 불안정, 디바이스별 placement 정보가 다름, 한 디바이스가 가득 차도 aggregate watermark 미달이면 eviction이 안 돎 |
| PoseidonOS식 로그 구조 array | segment-stripe-block 계층, 순차 append | 4 KB L2P 매핑, RAID5 parity, valid block 복사 GC, NVRAM write buffer, journal. 모두 내구성과 덮어쓰기 의미론을 위한 비용이며 KV cache에는 불필요 |

#3210의 maintainer 의견은 "디바이스당 adapter 하나 + routing policy"였다. 이 방향은 단순 striping에는
맞다. 하지만 다음 기능은 controller 수준에서 만들 수 없어서 하나의 adapter가 전체 디바이스를 봐야 한다.

- L2 간 이동(TLC에서 QLC로): prefetch로 L1에 들어온 object는 다시 store되지 않는다
  (`StoreListener.on_l1_keys_finish_write_and_reserve_read`가 no-op). StorePolicy는 L1 write만 본다.
- 디바이스를 가로지르는 gang 단위 reclaim과 prefix 기반 배치.
- 디바이스별 read 우선 스케줄링과 write steering.

### 1.2 이 노드에서 확인한 사실

- 사용 가능한 디바이스: Samsung P530F30T 30.7 TB 15대(nvme0n1, nvme2n1\~nvme15n1).
  nvme1n1은 OS 드라이브라 제외한다.
- 디바이스는 Gen5(32 GT/s)까지 지원하지만 링크는 Gen3 x4(8 GT/s)다. root complex 4개에 4대씩
  붙어 있고 single NUMA다.
- read-only fio(4 MiB 순차, QD16, io_uring, O_DIRECT): 디바이스당 3.70 GB/s, 15대 동시 55.41 GB/s.
  선형으로 늘어나고 root complex 병목은 없다. 주의: 쓰지 않은 LBA는 controller가 NAND 없이 0을
  돌려줄 수 있으므로 이 값은 링크와 host 경로의 상한이며 미디어 성능이 아니다.
- 2 TB preconditioning 후 미디어 랜덤 read(io_uring, O_DIRECT):
  - 디바이스 1대: 1 MiB QD1은 2.54 GB/s, p50 0.36 ms. 1 MiB QD4에서 이미 링크 상한 3.70 GB/s에 닿는다.
    4 MiB QD1은 1.35 ms로, 그중 약 1.1 ms가 링크 전송 시간이다. 그보다 깊은 큐는 latency만 늘린다
    (16 MiB QD16은 p99 98 ms).
  - 15대 동시: 1 MiB QD4에서 55.54 GB/s(p99 1.19 ms). 채운 영역에서도 선형으로 늘어난다.
  - 시사점: 디바이스 하나를 포화시키는 데 in-flight 약 4\~8 MiB면 충분하다. 그 이상은 큐 대기만 늘려
    prefix 순서 읽기와 read 우선 스케줄링의 효과를 없앤다. 병목은 미디어가 아니라 Gen3 x4 링크다.
- 2 TB 순차 채우기: 디바이스당 3.56 GB/s, 합계 53.3 GB/s. endurance log 기준 디바이스 WAF 1.000
  (`media_units_written`와 `data_units_written`이 모두 2200, 단위 10^9 bytes). 이 값은
  **fresh-fill(preconditioning) 상태**의 결과다. 디바이스 LBA 공간을 한 바퀴 돌린 뒤의
  steady-state WAF는 아직 측정하지 않았다. WAF는 디바이스별로
  `delta media_units_written / delta data_units_written`으로 계산하고, flush와 settle 뒤에
  읽으며, 15대 합계 비율로 대신하지 않는다. discard를 켠 run은 별도 control로 둔다.
- NPWG 4 KiB, NOWS 16 KiB, discard granularity 32 MiB, LBA 512 B.
- ctratt 0x90: FDP 미지원. oacs 0x25f: Directives(Streams) 미지원.
- Endurance Group log의 `media_units_written`가 노출된다. host write 대비 증가량으로 디바이스 WAF를
  직접 잴 수 있다.
- `endurance_estimate = 2,900,896`. spec 단위(10^9 bytes)로 읽으면 디바이스당 약 2.9 PB,
  15대 합계 약 43 PB다. 단위 해석은 제조사 스펙으로 확인해야 한다. 70B 모델을 10k tok/s로
  prefill하면 aggregate 약 3.3 GB/s이므로 15대로 나누면 디바이스당 약 220 MB/s다. safety 0.8을
  적용하면 디바이스 수명은 약 122일(약 4개월)이다. aggregate와 per-drive를 섞지 말 것.
  이 노드에서는 QLC가 없어도 endurance가 핵심 제약이다.

### 1.3 관련 연구에서 가져온 시사점

- Swarm (arXiv 2603.17803): 함께 접근되는 KV를 여러 SSD에 분산하면 I/O 시간이 2.41x 줄었다.
  kvlog에서는 prefix chain 자체가 co-activation 그래프라 offline clustering이 필요 없다.
- Unified KV Pooling (arXiv 2606.14779): SSD read 시간의 84%가 kernel FS에서 쓰였다. 디바이스
  대역폭에 비례해 배치한다. kvlog는 block device를 직접 쓰고 weighted placement를 지원한다.
- Range (arXiv 2610.21241, LMCache 기반): 같은 6 GiB를 192 object로 읽으면 2.1 s, 6,144 object면
  3.0 s. 병목은 object당 고정비용이다. kvlog는 stripe unit으로 extent를 8 MiB 이상으로 묶는다.
- Gandalf (arXiv 2610.30791): KV write가 SSD 수명을 년에서 월 단위로 줄인다. full attention KV를
  우선 admission해 수명을 7.3x 늘렸다. SARIA (arXiv 2610.31169): DRAM 수명보다 오래 재사용되는
  block만 SSD에 저장한다. kvlog의 D5 근거다.
- FlatCake (arXiv 2610.38355): 세션 단위로 연속 배치하고 tier 간 이동을 하지 않는다. kvlog는
  같은 rank의 연속 chunk를 한 extent에 묶되, tier 이동은 proven object로만 제한한다.
- FDP-CacheLib (arXiv 2503.11665), WARP (FAST'26), FairyWREN (OSDI'24): 수명 분리를 잘하면 디바이스
  WAF가 1 근처까지 간다. 분류가 틀리면 효과가 사라진다. 이 노드는 FDP가 없으므로 순환 순차 쓰기로
  WAF를 낮춘다.
- py-kvcache (arXiv 2609.11744): 짧은 prefix는 NVMe load보다 recompute가 빠르다. break-even 길이
  미만은 admission하지 않는 근거다.
- CachedAttention (ATC'24), Mooncake (FAST'25): 비동기 저장, scheduler 큐 기반 prefetch, cluster 수준
  pool. kvlog는 report_status로 디바이스별 상태와 예상 load 시간을 노출한다.

## 2. 목표와 비목표

목표

- 15대 기준 read 대역폭을 fio 상한(약 55 GB/s, preconditioning 후 다시 측정)의 90% 이상으로 낸다.
- 디바이스 WAF를 약 1로 유지한다. host 수준 쓰기 증폭(재삽입, graduation)은 예산 안에서 제어한다.
- 디바이스 하나의 장애가 그 디바이스 몫의 miss로만 끝난다.
- 동종 디바이스와 이종 tier(TLC + QLC)를 같은 설계로 지원한다.

비목표

- redundancy(parity, mirror). 손실은 recompute로 끝난다.
- LMCache core 변경. 공개 `L2AdapterInterface`와 listener 경로만 쓴다.
- 노드 간 공유. 공유 L2는 manifest_fs(#10)의 범위다.
- MVP의 극한 최적화. MVP는 Python(`os.preadv`, `os.pwritev`, O_DIRECT)으로 먼저 만들어 검증했고,
  제품 엔진은 Rust(io_uring)로 옮겼다. Python 엔진은 배포하지 않고 로컬 검증용 oracle로만 쓴다.

## 3. 설계에 쓰는 KV 특성

- **K1 불변, content-addressed**: object는 한 번 쓰이고 바뀌지 않는다. 덮어쓰기와 매핑 갱신이 없다.
- **K2 손실 허용**: 잃으면 recompute한다. parity, journal, GC 복사가 필요 없다. 쓰기를 버릴 수도 있다.
- **K3 prefix 단조 가치**: chunk k의 가치는 chunk k-1 이하다. 중간이 비면 그 뒤 suffix 전체가
  쓸모없다. 한 chunk의 TP rank와 object group은 모두 있어야 의미가 있다(gang).
- **K4 접근 chain을 미리 앎**: lookup은 요청의 전체 key를 순서대로 준다. store는 보통 lookup miss
  직후에 온다.
- **K5 큰 크기와 소수의 크기 종류**: object는 MiB 단위이고 (model, TP, object group)마다 크기가 정해진다.
  예: 70B TP4 bf16, 256 token chunk는 rank당 20 MiB.
- **K6 큰 write 양과 치우친 재사용**: write 양이 prefill 출력 전체와 같고, 대부분의 chunk는 재사용되지
  않는다.

## 4. 전체 구조

```
 StoreController / PrefetchController (LMCache core)
        |  submit_store / lookup_and_lock / load / unlock / delete
        v
 +--------------------------------------------------------------+
 | KvlogNativeL2Adapter (Python shell) + NativeEngine (Rust)    |
 |  - Index: identity -> Loc, gang, parent link, lock refcount  |
 |  - Placement: PSP + skip rules + admission + shedding        |
 |  - ChainHints: lookup order -> (b, j) for upcoming stores    |
 |  - Reclaimer: epoch-sync reclaim, reinsertion, graduation    |
 |  - Budget: per-tier write token bucket (endurance)           |
 |  - 3 eventfds (create_event_notifier), result maps           |
 +-------+---------------+---------------+---------------+------+
         |               |               |               |
   DeviceLog 0     DeviceLog 1     ...           DeviceLog N-1
   (tier=tlc)      (tier=tlc)                    (tier=qlc)
   read queue      read queue                    read queue
   write queue     write queue                   write queue
   I/O threads     I/O threads                   I/O threads
         |               |                               |
   /dev/nvme0n1    /dev/nvme2n1                  /dev/nvmeXn1
   [sb][seg][seg][seg]...  circular, append-only
```

## 5. On-disk format

### 5.1 Device superblock (LBA 0, 64 KiB, 두 벌)

| 필드 | 크기 | 설명 |
|---|---|---|
| magic, version | 16 B | `KVLOGSB1`, 형식 버전 |
| pool_uuid | 16 B | pool 식별. 다른 pool의 디바이스는 거부 |
| device_uuid | 16 B | 디바이스 식별. 경로 순서가 바뀌어도 매핑 유지 |
| tier | 4 B | `tlc` 또는 `qlc` (설정과 불일치 시 거부) |
| segment_bytes | 8 B | 기본 1 GiB |
| data_start, num_segments | 16 B | segment 영역 시작 오프셋과 개수 |
| align_bytes | 4 B | 16 KiB |
| checksum | 4 B | crc32c |

superblock은 LBA 0과 64 KiB 오프셋에 두 벌 쓰고, 둘 중 checksum이 맞고 version이 높은 쪽을 쓴다.

### 5.2 Segment 레이아웃

```
 +----------------+----------------------------------------+------------------+
 | segment header | object 0 | object 1 | ... | object k    | summary (seal)   |
 | 16 KiB         | 16 KiB aligned, variable size          | tail, 16 KiB 배수 |
 +----------------+----------------------------------------+------------------+
```

- segment header: magic, device_uuid, segment index, **epoch**(전역 단조 증가 u64), log class
  (`fresh`, `proven`, `graduated`), open 시각, crc32c.
- object = object header 4 KiB + payload(16 KiB 경계로 padding).
  - object header: magic, identity bytes 길이와 내용(ObjectKey의 chunk_hash, model_name, kv_rank,
    object_group_id, cache_salt, tags 직렬화), identity의 xxh3-128, payload 길이, gang id,
    parent identity hash(알면), 선택적 payload checksum(crc32c), epoch.
  - header와 payload 합을 16 KiB 배수로 맞춘다. 4 KiB header + payload가 이미 경계에 맞으면 padding이 없다.
- summary: seal 시점에 object 목록(오프셋, 길이, identity hash, gang id, parent hash)을 segment 끝에
  쓴다. 크기는 object 64개 기준 약 4 KiB.
- 기본 segment 1 GiB는 discard 단위 32 MiB의 배수다. 20 MiB object 기준 tail 낭비는 2% 이하다.

### 5.3 정렬 규칙

- 모든 write의 오프셋과 길이는 16 KiB(NOWS) 배수다.
- 모든 read는 4 KiB 배수다(O_DIRECT, LBA 512 B보다 크게).
- segment reclaim 시 discard는 32 MiB 정렬 범위로 보낸다(`BLKDISCARD` ioctl, 선택).

## 6. In-memory 구조

```python
@dataclass(slots=True)
class Loc:
    dev: int            # device slot index (device_uuid로 고정)
    seg: int            # segment index
    off: int            # object header 오프셋
    length: int         # payload 길이
    epoch: int
    gang: int           # gang id
    parent: int         # parent identity hash, 0이면 모름
    hits: int           # 쓰인 뒤 hit 수 (proven 판정)
    locks: int          # lookup lock refcount
```

- **Index**: identity hash(xxh3-128) -> `Loc`. 64개 shard로 나눈 dict와 shard별 lock.
- **Gang table**: gang key = (model_name, world_size, chunk_hash, cache_salt) -> 구성원 identity hash 목록.
  같은 chunk의 rank와 object group이 한 gang이다.
- **Segment table**: 디바이스별 배열. 상태 `FREE`, `OPEN`, `SEALED`, `RECLAIMING`. 각 segment의 epoch,
  live bytes, lock 수.
- **ChainHints**: 최근 lookup에서 본 chain 정보. key identity hash -> (b, j, parent hash). TTL 30초,
  최대 항목 수 제한.
- **Counters**: 디바이스별 bytes written(신규, 재삽입, graduation), bytes read, queue depth, latency
  histogram, shed bytes, reclaim 수.

메모리 추정: 15 x 30.7 TB = 약 460 TB, object 평균 20 MiB면 약 2,200만 개. 항목당 dict 오버헤드 포함
약 200 B면 약 4.4 GB. 작은 object(1.5 MiB)가 주라면 약 3억 개가 되어 일반 hash map으로는 과하므로,
그때는 open addressing 배열(항목당 48 B)로 바꾼다. 현재 엔진은 hash map을 쓴다.

## 7. 알고리즘

### 7.1 Store 경로

1. `submit_store_task(keys, objects)`는 즉시 task id를 돌려주고 작업을 control queue에 넣는다.
2. admission: 다음 중 하나면 해당 key를 저장하지 않는다.
   - 이미 index에 있음(dedup, bytes에서 제외).
   - write budget(7.7) 부족: tail-first shedding 대상.
   - (선택) chain 위치 j가 recompute break-even 미만.
3. placement: 7.2의 PSP로 디바이스를 고른다.
4. 디바이스별 append queue에 넣는다. 같은 디바이스로 가는 연속 object는 `pwritev` 하나로 묶는다.
5. 모든 쓰기가 끝나면 index에 넣고 `_notify_keys_stored(keys, sizes)`를 부르고
   `L2StoreResult(True, bytes)`로 완료한다. 실제 쓴 bytes만 센다.
6. 쓰기 하나라도 실패하면 task는 `L2StoreResult(False, 0)`이다. 이미 성공한 object는 유효한 cache
   항목이므로 index에 남긴다.

**tail-first shedding**: 디바이스 write backlog가 `max_write_bytes_in_flight`를 넘거나 budget이 부족하면,
batch의 chunk 위치가 깊은 것부터 버린다. 버리는 범위는 항상 suffix이므로 prefix 중간에 구멍이
생기지 않는다(K3). 버린 key는 성공으로 보고하되 bytes에서 빠진다. 다음 요청에서 miss가 나고
recompute 후 다시 store된다.

### 7.2 Prefix-Striped Placement (PSP)

확인한 key 배치:

- PrefetchController는 lookup key를 `(object group, kv rank)` row 단위로 이어 붙여 보낸다
  (`GroupedObjectKeys`, `get_flattened_keys`). 각 row는 chunk 순서라서 row 안의 순번이 곧 chunk 위치다.
  server 쪽 key builder(`api.py`)는 chunk-major로 만들기도 하므로, kvlog는 순서에 의존하지 않고
  `(model, world size, object group, cache_salt, kv_rank)`로 묶은 뒤 묶음 안의 순번을 j로 쓴다.
- store batch는 StoreController가 (model_name, kv_rank)로 묶어서 보내며 chunk 순서를 따른다.

배치 식:

```
dev(j, r) = perm[(b + r + R * floor(j / u)) mod N]
```

- j: chain 안 chunk 위치, r: rank 순번(lookup row 안 순서), R: 그 group의 rank 수.
- u: stripe unit = `max(1, ceil(8 MiB / object_size))`. 작은 object는 같은 rank의 연속 chunk u개를
  한 디바이스의 한 extent로 묶는다(Range 대응).
- N: 해당 tier의 활성 디바이스 수. perm: root complex 4개를 번갈아 도는 디바이스 순서
  (예: c0, 80, 40, 00, c0, ...).
- b: chain 기준값. 결정 순서:
  1. lookup에서 hit한 chunk가 있으면, hit한 chunk (j0, r0)의 실제 디바이스 위치에서 역산한다.
  2. hit이 없으면 `b = xxh3(chunk 0의 chunk_hash) mod N`. chunk_hash는 rank 사이에 같으므로
     모든 rank가 같은 b를 얻는다.
  3. ChainHints가 없으면(L1 전부 hit으로 L2 lookup이 없었던 경우 등) 모델별 회전 cursor에서
     batch 단위로 round-robin한다.

skip 규칙(배치 결과 디바이스가 쓸 수 없을 때 perm 순서상 다음 디바이스로 넘김):

- 디바이스 상태가 `FAILED` 또는 `DRAINING`.
- free segment가 low watermark 미만이고 reclaim이 따라오지 못함.
- write queue가 `max_write_bytes_in_flight`를 넘음.

성질: 어떤 chain이든 앞에서부터 k chunk를 읽으면 디바이스당 object 수 차이가 u 이하다. 이종
디바이스는 perm에 대역폭 비례 가중치를 넣는다(smooth weighted round-robin).

### 7.3 Lookup과 lock

`submit_lookup_and_lock_task(keys, group_layout_descs)`:

1. keys를 (model_name, world_size, object_group_id, cache_salt)로 나누고 순서를 유지한다.
2. 각 key를 index에서 찾고, 있으면 `locks += 1`.
3. ChainHints 기록: miss인 key마다 (b, j, parent hash)를 넣는다. parent는 같은 row의 직전 chunk다.
   hit인 key도 parent link를 갱신한다.
4. 결과 Bitmap을 결과 map에 넣고 lookup eventfd를 signal한다. 모두 in-memory라 I/O가 없다.

`submit_unlock(keys)`: `locks -= 1`(0 아래로 내려가지 않음). 실패하지 않는다.

### 7.4 Load

1. `submit_load_task(keys, objects)`의 key를 디바이스별로 나눈다.
2. 디바이스 read queue에 넣되, 같은 요청 안에서는 chunk 위치 j가 작은 것부터 낸다(prefix 순서).
   여러 요청 사이는 도착 순서(FIFO)다. read queue는 write queue보다 항상 먼저 dispatch한다.
3. 각 object는 `os.preadv(fd, [header_bounce_4k, payload_view], off)`로 읽는다.
   payload_view는 `MemoryObj.byte_array`(memoryview)다.
   - L1 정렬 요구: `l1 align bytes >= 4096`. payload 길이가 4 KiB 배수가 아니면 마지막 4 KiB를
     bounce buffer로 읽어 복사한다.
4. header의 identity hash가 key와 다르면 실패로 본다(엉뚱한 KV를 돌려주지 않음). 설정 시 payload
   checksum도 확인한다.
5. 성공 bit를 Bitmap에 넣고 `hits += 1`, `_notify_keys_accessed`. 디바이스별 결과를 합쳐 완료하면
   load eventfd를 signal한다.

### 7.5 Epoch 동기 reclaim

- 각 디바이스는 free segment 비율이 `reclaim_low_watermark`(기본 5%) 아래로 내려가면 reclaim을 시작하고
  `reclaim_high_watermark`(기본 8%)에 도달하면 멈춘다.
- victim은 그 디바이스에서 epoch가 가장 낮은 SEALED segment다. PSP는 디바이스마다 같은 비율로 쓰므로
  디바이스 사이 oldest epoch가 거의 같다. 즉 디바이스는 독립이지만 논리적으로 하나의 로그처럼
  지워진다.
- lock 대기: victim에 lock이 걸린 object가 있으면 최대 `reclaim_lock_wait_ms`(기본 200 ms) 기다린다.
  그래도 남아 있으면 그 segment는 건너뛰고 다음 segment를 처리한 뒤 다시 시도한다.
- victim의 live object 처리:
  1. proven(`hits >= 1`)이고 parent가 살아 있고 reinsertion budget이 남아 있으면 `proven` log로
     재삽입한다. 재삽입은 gang 단위로 한다.
  2. 아니면 drop: index에서 지우고 `_notify_keys_deleted(keys, sizes)`.
- **gang invalidation**: drop한 object의 gang 구성원은 다른 디바이스에 있어도 함께 drop한다.
  rank 일부만 남으면 쓸모없기 때문이다.
- **orphan suffix 정리**: drop한 object를 parent로 가리키는 자식 object도 drop한다(parent link를 따라 재귀).
  - 왜 필요한가: FIFO는 먼저 쓰인 것을 먼저 지운다. 대화가 이어지면 parent chunk가 먼저 쓰이고 자식이
    나중에 쓰이므로 FIFO만으로는 parent가 먼저 사라지고 자식만 남는다.
  - 해결: 자식이 쓰이려면 lookup에서 parent도 hit해야 하므로, 쓰이는 chain의 parent는 반드시
    `hits >= 1`이 되어 재삽입으로 앞으로 이동한다. 쓰이지 않는 chain은 parent가 지워질 때 자식도
    함께 정리된다. 결과적으로 남는 데이터는 항상 prefix-closed에 가깝다.
- drop만 있는 segment는 데이터 복사가 없다. 디바이스는 순환 순차 쓰기만 보므로 FDP 없이도 WAF가
  약 1에 가깝다고 예상한다(H2에서 검증).
- 처리가 끝난 segment는 선택적으로 discard하고 `FREE`로 바꾼다.

### 7.6 TLC에서 QLC로 proven graduation

- 신규 쓰기(`fresh`)는 TLC tier에만 간다. QLC에는 신규 쓰기가 가지 않는다.
- TLC segment reclaim 시 proven gang은 TLC `proven` log 대신 QLC `graduated` log로 옮길 수 있다.
  선택 기준: QLC budget이 남아 있고 `hits >= graduation_min_hits`(기본 1).
- QLC tier는 자체 FIFO epoch reclaim을 하며 재삽입은 기본적으로 끈다.
- QLC 쓰기는 큰 순차 append뿐이고 budget으로 제한된다. 임계값은 budget 소진 속도에 맞춰 자동 조정한다
  (소진이 빠르면 `graduation_min_hits`를 올림).
- 단일 tier 노드(현재 노드)에서는 graduation 경로를 끄고 `proven` 재삽입만 쓴다. 검증용으로는
  일부 디바이스를 QLC tier로 지정하고 write budget을 낮게 줘서 흉내 낸다.

### 7.7 Write와 endurance 예산

- tier별 token bucket: 초당 refill = `endurance_bytes * safety / (lifetime_days * 86400)`.
  디바이스당 2.9 PB, safety 0.8 기준으로:

  | 디바이스당 지속 쓰기 | 예상 수명 |
  |---|---|
  | 3.7 GB/s (링크 포화) | 약 7일 |
  | 220 MB/s (15대 aggregate 3.3 GB/s) | 약 4개월 |
  | 50 MB/s | 약 1.5년 |
  | 14.7 MB/s | 약 5년 |

  이 표는 aggregate가 아니라 디바이스당 쓰기 속도다.
- 신규 쓰기, 재삽입, graduation 모두 token을 쓴다. 우선순위는 신규 > 재삽입 > graduation이다.
- token이 부족하면 신규 쓰기는 tail-first shedding, 재삽입과 graduation은 건너뛴다.
- burst 허용량은 하루치 budget이다. 예산은 운영 정책이라 기본값은 끄고(`0`) 설정으로 켠다.
  현재 노드의 수명 추정이 맞다면 운영 시 켜야 한다.

### 7.8 Journal 없는 복구

1. 디바이스 superblock 두 벌을 읽어 pool_uuid, device_uuid를 확인한다. 설정에 없는 device_uuid는 거부한다.
2. 디바이스별로 모든 segment header와 object/tombstone header를 병렬로 읽는다. header checksum과
   segment epoch가 맞는 record만 살린다. 정상 종료 시 superblock 옆에 clean marker를 남기고,
   다음 시작에서 clean이면 tail의 stale record에서 바로 멈춘다. crash였다면 1 MiB 단위로 record
   magic을 찾아 segment 끝까지 재동기화해 뒤의 current record를 복구한다. crash 때 in-flight
   write가 남긴 hole은 그 reservation만큼 길 수 있기 때문이다. 그래서 dirty open은 사용 중인
   segment를 끝까지 읽을 수 있어 clean open보다 오래 걸린다. segment summary는 아직 구현하지 않았다.
3. index와 gang table을 재구성한다. 같은 identity가 두 곳에 있으면 **record seq가 높은 쪽**을 남긴다.
   가장 높은 seq가 tombstone이면 그 key는 삭제 상태로 남고, tombstone보다 나중에 쓴 re-store가 있으면
   그 copy를 살린다.
4. 전역 clock(segment epoch와 record seq를 함께 ordering)을 최댓값 + 1로 설정한다. hits는 0부터 다시 센다.
5. 복구한 key를 `_notify_keys_stored`로 알린다.

eviction으로 회수한 segment는 disk header를 0으로 invalidate한 뒤 free list에 넣는다. 이 단계가
실패하면 segment를 재할당하지 않고 디바이스 오류로 센다. 그래야 재시작이 회수한 object를 되살리지 않는다.

예상 비용: 460 TB / 1 GiB = 약 43만 segment. 15대 병렬 scan으로 수 초 안에 끝난다고 예상한다
(M1에서 측정).

### 7.9 디바이스 장애 격리

- I/O 오류가 연속 `fail_threshold`(기본 8)번 나거나 open/scan이 실패하면 디바이스를 `FAILED`로 바꾼다.
  open 또는 scan 실패는 그 slot만 `_FailedDevice` stub으로 대체하고 나머지 디바이스로 서빙한다.
- 그 디바이스의 모든 index 항목을 drop하고 `_notify_keys_deleted`로 알린다. 다른 디바이스의 gang
  구성원도 gang invalidation으로 함께 정리한다. gang 구성원 중 하나라도 lock 중이면 gang 전체를
  건너뛰어 반쪽 chunk를 남기지 않는다.
- PSP는 해당 디바이스를 skip한다. 다른 디바이스 데이터는 그대로 쓰인다.
- 디바이스 교체: 새 디바이스를 같은 slot에 넣고 superblock을 초기화하면 빈 로그로 합류한다.
  modulo 의존이 없으므로 기존 데이터 위치는 바뀌지 않는다.

## 8. LMCache 인터페이스 매핑

| 메서드 | kvlog 동작 |
|---|---|
| `get_store_event_fd`, `get_lookup_and_lock_event_fd`, `get_load_event_fd` | `create_event_notifier()`로 만든 서로 다른 3개 fd |
| `submit_store_task(keys, objects)` | 7.1. 비동기, task id 반환 |
| `pop_completed_store_tasks()` | 완료된 `L2StoreResult`를 한 번만 반환 |
| `submit_lookup_and_lock_task(keys, group_layout_descs)` | 7.3. in-memory, ChainHints 기록 |
| `query_lookup_and_lock_result(task_id)` | Bitmap 한 번만 반환 |
| `submit_unlock(keys)` | lock refcount 감소. 항상 성공 |
| `submit_load_task(keys, objects)` | 7.4. 디바이스별 prefix 순서 read |
| `query_load_result(task_id)` | Bitmap 한 번만 반환 |
| `submit_touch(keys)` | `hits += 1`(proven 판정에 반영) |
| `delete(keys)` | index에서만 제거(공간은 reclaim 때 회수), `_notify_keys_deleted` |
| `get_memory_tags()` | `MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)`. fs adapter가 공유하지 않을 때 쓰는 값과 같다 |
| `get_usage()` | live bytes와 전체 용량 보고 |
| `list_l2_keys(model_name, page_size, cursor)` | index를 shard 순서로 페이지 단위 순회 |
| `report_status()` | 디바이스별 상태, free segment, queue depth, 대역폭, budget 잔량, 예상 load 시간 |
| `close()` | 열린 segment seal, summary 기록, thread join, fd 닫기 |

- eviction은 adapter가 직접 한다. `max_capacity_bytes=0`으로 초기화해 core의 global eviction 대상에서
  빠진다. core가 `delete`를 부르면(예: per-cache_salt quota) 그대로 따른다.
- 모든 저장, 접근, 삭제 이벤트는 base class의 `_notify_keys_stored`, `_notify_keys_accessed`,
  `_notify_keys_deleted`로 보낸다. 등록된 `L2AdapterListener`가 이를 받는다.
- 생성자는 `**kwargs`를 받아 framework 인자 추가에 대비한다.

## 9. 동시성 모델

- **호출 thread**(StoreController, PrefetchController): submit 계열은 queue에 넣고 바로 반환한다.
  lookup은 in-memory라 호출 thread에서 바로 처리하고 결과를 넣은 뒤 eventfd를 signal한다.
- **디바이스 I/O thread**: 디바이스마다 Rust thread 하나와 io_uring 하나. read queue를 먼저 확인한다.
  I/O는 GIL 밖에서 돌고, 완료는 eventfd로 Python shell에 알린다.
- **control thread** 1개: placement 결정, append queue 배분, seal, reclaim, budget refill.
- lock 구성:
  - index shard lock 64개(짧게 잡음).
  - 디바이스별 queue lock과 segment table lock.
  - 결과 map lock(store, lookup, load 각각).
  - lock 순서: index shard 다음 segment table. 반대 순서는 금지.
- reclaim과 load의 경쟁: load는 lookup lock이 걸린 object만 읽으므로, reclaim은 lock이 0인 object만
  drop하거나 기다린다. 재삽입 중인 object는 원래 위치가 지워지기 전까지 원래 위치를 유지하고,
  새 위치 쓰기가 끝난 뒤 index를 원자적으로 바꾼다.

## 10. 설정 예시

```json
{
  "type": "plugin",
  "module_path": "lmcache_l2_plugins.kvlog",
  "class_name": "KvlogNativeL2Adapter",
  "adapter_params": {
    "pool_name": "node-a",
    "devices": [
      {"path": "/dev/nvme0n1", "tier": "tlc"},
      {"path": "/dev/nvme2n1", "tier": "tlc"},
      {"path": "/dev/nvme3n1", "tier": "tlc"}
    ],
    "format_if_empty": false,
    "segment_bytes": 1073741824,
    "align_bytes": 16384,
    "stripe_unit_target_bytes": 8388608,
    "io_threads_per_device": 8,
    "max_read_bytes_in_flight_per_device": 16777216,
    "max_write_bytes_in_flight_per_device": 134217728,
    "reclaim_low_watermark": 0.05,
    "reclaim_high_watermark": 0.08,
    "reclaim_lock_wait_ms": 200,
    "reinsertion_budget_ratio": 0.1,
    "graduation_min_hits": 1,
    "verify_payload_checksum": false,
    "endurance_budget": {"tlc_bytes_per_sec": 0, "qlc_bytes_per_sec": 0},
    "chain_hint_ttl_sec": 30
  }
}
```

- `max_read_bytes_in_flight_per_device` 16 MiB는 1.2절 측정에 근거한다. 디바이스 포화에 약 4\~8 MiB면
  충분하고, 나머지는 kvlog의 queue에 남겨 두어야 prefix 순서와 read 우선 결정을 늦게까지 바꿀 수 있다.
- `format_if_empty=false`가 기본이다. superblock이 없는 디바이스는 명시적으로 허용할 때만 포맷한다.
  다른 pool_uuid의 superblock이 있으면 항상 거부한다.
- 디바이스 목록 순서는 의미가 없다. 식별은 device_uuid로 한다.

### 10.1 디바이스 접근 권한

kvlog는 raw block device를 직접 연다. LMCache server를 root로 돌리지 않는다.

- server를 일반 사용자로 실행하고, pool에 넣을 디바이스에만 그 사용자의 읽기와 쓰기 권한을 준다.
  일시적으로는 `setfacl -m u:<user>:rw` 또는 `chown`을 쓴다(재부팅하거나 udev가 다시 적용되면 사라짐).
  영구적으로는 serial로 디바이스를 지정하는 udev rule을 쓴다.
- OS 드라이브와, 마운트된 FS, LVM, md, swap이 있는 디바이스는 절대 넣지 않는다. `disk` 그룹에 사용자를
  넣으면 OS 드라이브까지 열리므로 쓰지 않는다.
- 쓰기 권한을 받은 사용자는 그 디바이스를 덮어쓸 수 있다. 내용을 지워도 되는 디바이스에만 준다.
- SMART와 endurance log 조회는 root가 필요하다. sudoers로 `nvme smart-log`, `nvme endurance-log`만
  허용하고 `nvme` 전체는 허용하지 않는다(`format`, `sanitize`가 디바이스를 지운다).
- superblock이 없는 디바이스는 `format_if_empty=true`일 때만 포맷한다. 다른 pool의 디바이스는 항상 거부한다.

이 노드에서는 OS 드라이브(nvme1n1)를 뺀 15대에 대해서만 사용자 ACL을 주고, log 조회 두 개만 sudoers로
허용했다.

## 11. 검토한 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| md RAID0 + fs_native | 동종 대역폭 baseline으로는 좋지만, 장애 격리, 이종 tier, 디바이스별 스케줄링, endurance 제어가 불가 |
| md RAID5 + fs_native | 비교군에서도 제외. KV cache는 잃으면 recompute하므로 parity는 고를 이유가 없는 비용이다(쓰기 증폭, 용량 1/N). 측정하려면 수 시간 resync나 `--assume-clean`이 필요하고 수명을 쓴다. 중복성의 가치는 RAID0와 디바이스별 구성의 장애 격리 비교로 판단한다 |
| N x fs_native + hash striping(#4260) | core 쪽에서 진행 중인 단순 striping. 요청별 불균형, gang 파손, tier 이동 불가. kvlog가 중복 구현하지 않고 baseline으로 비교 |
| 디바이스별 LRU + valid object 복사 GC (POS식) | 복사 비용과 디바이스 WAF 증가. K2 덕분에 복사 대신 버리면 됨 |
| key hash 배치 | 요청 단위 최대 부하가 최적 대비 1.2\~1.7x(13장 시뮬레이션). K4를 쓰면 결정적 균형 배치가 가능 |
| rank 고정 배치(`local_rank % N`) | TP=1이면 1대만 쓰고 TP=4여도 N=15 중 4대만 씀 |
| object를 모든 디바이스에 striping(RAID식) | object당 I/O가 N개로 쪼개지고 한 디바이스의 지연이 모든 object에 전파. object 단위 배치로도 요청 내 병렬성은 충분 |
| FDP/ZNS 기반 수명 분리 | 이 노드는 FDP, Directives 미지원. 순환 순차 쓰기로 대체하고, FDP 디바이스가 생기면 log class를 RUH에 매핑하는 확장으로 남김 |

## 12. 위험과 열린 질문

- **FIFO와 LRU의 hit rate 차이**: L1 LRU와 proven 재삽입이 차이를 얼마나 메우는지 trace로 확인해야 한다.
  재삽입 budget과 hit rate의 trade-off 곡선이 결과물이다.
- **per-cache_salt quota와의 관계**: `max_capacity_bytes=0`이면 global eviction은 빠지지만 quota 기반 delete는
  들어올 수 있다. delete는 공간을 바로 돌려주지 않으므로 quota 계산과 실제 공간 회수 사이에 지연이 있다.
- **Python I/O 상한**: Python 엔진에서는 object가 작을수록 object당 비용이 커져 1 MiB store가 이 비용에
  묶였다. 엔진을 Rust로 옮긴 이유다. Rust 엔진의 15 drive 전체 측정은 남아 있다.
- **ChainHints 적용 범위**: L1이 전부 hit하면 L2 lookup이 없을 수 있다(core TODO는 L1 hit을 빼고 보내는
  방향). 그러면 hint 없이 batch round-robin으로 떨어진다. 그 비율을 계측한다.
- **endurance 단위 해석**: `endurance_estimate`의 단위와 실제 정격 TBW를 제조사 스펙으로 확인해야 한다.
- **parent link 정확도**: 같은 row의 직전 chunk를 parent로 보는 규칙이 sliding window group이나 blend에서도
  맞는지 확인이 필요하다. 맞지 않는 group은 orphan 정리에서 제외한다.
- **L1 정렬**: MP L1 할당이 4 KiB 정렬을 보장하는 설정 이름과 기본값을 구현 시 확인한다.

## 13. 검증 계획

| ID | 가설 | 실험 | 지표 |
|---|---|---|---|
| H1 | PSP가 hash 배치보다 요청별 load 시간이 짧다 | chunk 수 1\~1024, TP 1/2/4/8, 동시 요청 1\~64. PSP와 hash 배치를 같은 kvlog 안에서 스위치로 비교 | 요청별 load 시간 p50/p99, 디바이스별 최대 부하 |
| H2 | 순환 로그는 디바이스 WAF가 약 1이고 파일 덮어쓰기보다 낮다 | 테스트 영역을 채운 뒤 3배 working set으로 덮어쓰기. kvlog와 fs_native 파일 덮어쓰기 비교 | endurance log의 `media_units_written` 증가 / `data_units_written` 증가 |
| H3 | proven 재삽입으로 hit rate가 LRU에 근접한다 | Mooncake 공개 trace replay, 용량을 working set의 1/3로 | hit rate, 재삽입 bytes 비율 |
| H4 | epoch 동기 reclaim과 orphan 정리가 낭비를 줄인다 | 디바이스별 독립 LRU(N x fs_native)와 비교 | 사용할 수 없는 bytes 비율(gang 일부, orphan suffix) |
| H5 | graduation과 budget이 QLC 쓰기를 제한하면서 hit rate를 유지한다 | 일부 디바이스를 QLC tier로 지정하고 budget을 낮게 설정 | tier별 하루 쓰기 bytes, hit rate |
| H6 | 15대 합산 read가 fio 상한의 90% 이상이다 | `lmcache bench l2`, md RAID0 + fs_native, N x fs_native + #4260과 비교 | 합산 GB/s, read tail latency(write 혼합 시) |

H1 사전 근거(Monte Carlo, N=14, 요청 하나의 object를 무작위로 배치할 때 최대 부하의 기댓값 / 최적값):

| object 수 | 4 | 16 | 64 | 256 | 1024 |
|---|---|---|---|---|---|
| hash / 최적 | 1.40x | 1.63x | 1.71x | 1.37x | 1.19x |

동시 요청이 많아 디바이스가 포화되면 부하가 평균화되어 PSP의 이점이 줄어든다. 이점은 TTFT, 저부하와
중부하 구간에서 클 것으로 예상한다.

비교군(모두 OS 드라이브를 뺀 15대, 디바이스당 앞쪽 2 TB):

| # | 구성 | L2 adapter |
|---|---|---|
| A | md RAID0 + XFS | fs_native 1개 |
| C1 | 디바이스별 XFS(`/mnt/lmcache/nvme{0,2..15}`) | fs_native 15개 + hash modulo 라우팅(#4260 방식) |
| C2 | 같음 | fs_native 15개 + round-robin 라우팅(lookup은 전체 fan-out) |
| D | raw block | kvlog, `placement: psp` |
| D' | raw block | kvlog, `placement: hash`(PSP ablation) |

측정 조건:

- 하네스(`bench_l2.py`)는 adapter를 직접 호출한다. 순서는 LMCache controller와 같다. lookup은 kv rank별 row를
  chunk 순서로 보내고, store는 kv rank별 batch로, load는 요청 전체를 task 하나로 보낸다. L1 manager가 끼지 않고
  O_DIRECT로 page cache도 거치지 않으므로 L2만 측정한다. fs_native도 `use_odirect: true`로 맞춘다.

- 대상은 OS 드라이브(nvme1n1)를 뺀 15대다.
- 수명 소모를 줄이려고 기본 테스트 영역은 디바이스당 앞쪽 2 TB로 제한한다. 전체 드라이브를 채우는 실험은
  별도로 승인을 받는다.
- 디바이스 WAF는 endurance log의 `media_units_written`과 `data_units_written`을 실험 전후로 읽어 계산한다.
  root 권한이 필요하므로 사용자가 읽는다.

## 14. Milestone

- **M0 측정**: preconditioning 후 fio(순차, 랜덤 1\~32 MiB, QD 1\~32, read/write 혼합), md RAID0 + fs_native,
  N x fs_native + #4260. WAF 측정 경로 검증.
- **M1 MVP**: D1(segment log), D2(PSP, hint 없이 batch round-robin부터), D6(복구), 인터페이스 전체.
  단위 테스트는 파일 기반 가짜 디바이스로 CI에서 실행. e2e는 `.github/e2e/kvlog/`에 파일 기반으로 추가.
- **M2**: ChainHints, epoch 동기 reclaim, gang invalidation, orphan 정리, proven 재삽입, read 우선 스케줄링,
  tail-first shedding. H1, H3, H4 측정.
- **M3**: tier, graduation, endurance budget. H5 측정.
- **M4**: Rust(io_uring) 엔진으로 교체(완료). Python 엔진은 golden, differential, crash 검증의 oracle로만
  남긴다. 결과를 근거로 upstream RFC 이슈를 열고
  #3210, #4260의 논의와 역할 분담을 정리한다.

## 15. 참고

LMCache와 plugin PR, 이슈

- LMCache #3210 adapter 안 multi-device sharding (closed): https://github.com/LMCache/LMCache/pull/3210
- LMCache #4260 StripedStorePolicy (open): https://github.com/LMCache/LMCache/pull/4260
- LMCache #4752 fs_native stable placement와 stale GC (open): https://github.com/LMCache/LMCache/pull/4752
- LMCache #4738 stable multi-disk placement RFC: https://github.com/LMCache/LMCache/issues/4738
- LMCache #5078 fs_native read depth: https://github.com/LMCache/LMCache/pull/5078
- LMCache #6125 TP replicated KV를 TP group당 한 번 저장: https://github.com/LMCache/LMCache/pull/6125
- LMCache #5255 L2 prefetch load deadline (open): https://github.com/LMCache/LMCache/pull/5255
- LMCache #2801, #2817, #2418 non-MP multi-path: https://github.com/LMCache/LMCache/pull/2801
- lmcache_l2_plugins #10 manifest_fs: https://github.com/LMCache/lmcache_l2_plugins/pull/10
- PoseidonOS: https://github.com/poseidonos/poseidonos

논문

- Swarm: https://arxiv.org/abs/2603.17803
- Unified KV Pooling: https://arxiv.org/abs/2606.14779
- Range: https://arxiv.org/abs/2610.21241
- Gandalf: https://arxiv.org/abs/2610.30791
- SARIA: https://arxiv.org/abs/2610.31169
- FlatCake (A Flat KV Cache Storage Architecture for LLM Serving): https://arxiv.org/abs/2610.38355
- py-kvcache: https://arxiv.org/abs/2609.11744
- FDP in CacheLib: https://arxiv.org/abs/2503.11665
- WARP (FAST'26): https://www.usenix.org/conference/fast26/presentation/song
- FairyWREN (OSDI'24): https://www.usenix.org/conference/osdi24/presentation/mcallister
- CachedAttention (ATC'24): https://www.usenix.org/conference/atc24/presentation/gao-bin-cost
- Mooncake (FAST'25): https://www.usenix.org/conference/fast25/presentation/qin

### 7.10 Tombstone compaction

구현은 log-structured GC처럼 tombstone을 앞으로 옮긴다(carry-forward).

- segment마다 가장 오래된 object record의 seq(`min_seq`)와 identity별 최신
  tombstone seq를 메모리에 기록한다(reservation, tombstone write, scan에서
  갱신). gang drop tombstone이면 gang hash도 함께 기록한다.
- victim을 release하기 전에, 다른 어떤 segment(모든 device, failed device의
  media 포함)의 가장 오래된 object record보다 새로운 tombstone을 같은
  identity, seq, gang으로 그 device의 write segment에 다시 쓴다. 나머지는
  버린다. 이 write가 공간을 얻지 못하거나 실패하면 victim을 남기고 다음
  victim으로 넘어간다.
- 옮길 tombstone이 victim이 차지한 공간만큼 차면 그 victim은 건너뛴다.
  옮겨도 공간이 늘지 않고, 고정하는 오래된 record가 사라질 때까지 매
  pass마다 같은 tombstone을 다시 쓰기 때문이다.
- 다른 segment를 기다리지 않으므로, 예전 barrier 규칙처럼 두 device의
  tombstone segment가 서로를 영원히 기다리는 일이 없다. 복사가 durable해지기
  전의 crash는 victim을 그대로 남기고, 그 뒤의 crash는 같은 사본 두 개를
  남기므로 recovery 결과는 같다.

이 규칙은 구현되어 있다(`_needed_tombstones`, `_carry_tombstones`).

# avsc throughput

Run `pnpm perf` at the repository root to measure the checkout. Pass schema
paths to select a subset or `-w` to wrap unions.

```sh
pnpm perf -w etc/schemas/Union.avsc
```

To compare versions, run both targets from the same checkout with the same
Node version and schema order. For example, to compare the 5.7.10 release
with the last JavaScript implementation before the TypeScript port:

```sh
targets=$(mktemp -d)
for rev in 5.7.10 b6e530c; do
  mkdir "$targets/$rev"
  git archive "$rev" lib package.json | tar -x -C "$targets/$rev"
  pnpm -s perf --target "$targets/$rev"
done
```

The checkout generates 1,000 records per schema with a fixed V8 random seed.
The target decodes those bytes into its own values, validates each one and
checks that encoding reproduces the input. Compare the SHA-256 digests printed
to stderr before comparing rates. Changing the generator or schema selection
can change the inputs.

Each operation runs in batches of 1,000 records. After one warmup sample,
the runner reports the median of five samples of at least 100 ms each, in
records per second. Setup and round-trip checks are outside the timed loops.
Run on an idle machine and repeat small differences before drawing conclusions.

## Baselines

Measured on Linux arm64 (Apple, 6 virtual CPUs) with Node.js 24.24.0,
unwrapped unions and the generator from `b6e530c`. These numbers are local
reference points for the port. Rerun both targets on the same machine when
evaluating a change.

Both runs used input SHA-256
`f01b21705a4b6227760ea937e33d5142bf904a4f6a54d87d96b90d4c83db1ea2`.

| Schema | Version | fromBuffer | toBuffer | isValid |
| --- | --- | ---: | ---: | ---: |
| ArrayInt | 5.7.10 | 49,305,054 | 3,784,097 | 206,037,447 |
| ArrayInt | b6e530c | 15,398,825 | 22,013,890 | 204,360,195 |
| ArrayString | 5.7.10 | 5,893,623 | 2,564,960 | 124,677,364 |
| ArrayString | b6e530c | 4,744,099 | 3,818,633 | 137,883,787 |
| Bytes | 5.7.10 | 18,586,834 | 3,684,685 | 204,510,989 |
| Bytes | b6e530c | 14,763,251 | 16,374,179 | 194,663,418 |
| Cake | 5.7.10 | 1,307,181 | 1,255,789 | 3,369,618 |
| Cake | b6e530c | 1,323,246 | 1,246,577 | 3,049,580 |
| Coupon | 5.7.10 | 6,007,910 | 2,663,328 | 60,315,307 |
| Coupon | b6e530c | 5,623,128 | 3,497,097 | 63,225,728 |
| Double | 5.7.10 | 103,733,873 | 3,903,655 | 228,499,646 |
| Double | b6e530c | 25,999,803 | 35,032,466 | 224,169,987 |
| Enum | 5.7.10 | 111,368,295 | 3,800,953 | 109,668,093 |
| Enum | b6e530c | 24,413,193 | 27,654,917 | 106,889,815 |
| Float | 5.7.10 | 114,209,966 | 3,758,939 | 226,614,831 |
| Float | b6e530c | 26,602,804 | 35,513,132 | 223,465,984 |
| HistoryItem | 5.7.10 | 5,148,145 | 2,487,816 | 7,912,556 |
| HistoryItem | b6e530c | 4,315,287 | 3,843,946 | 8,061,917 |
| Human | 5.7.10 | 7,252,748 | 2,845,068 | 94,042,643 |
| Human | b6e530c | 6,550,976 | 4,929,989 | 95,271,261 |
| Int | 5.7.10 | 132,730,889 | 3,728,736 | 226,863,503 |
| Int | b6e530c | 26,439,117 | 34,064,548 | 223,366,824 |
| Long | 5.7.10 | 106,868,275 | 3,806,340 | 212,471,080 |
| Long | b6e530c | 25,337,348 | 28,373,933 | 203,790,562 |
| PciEvent | 5.7.10 | 585,699 | 646,093 | 1,192,096 |
| PciEvent | b6e530c | 618,064 | 605,559 | 1,129,401 |
| Person | 5.7.10 | 32,104,104 | 3,905,924 | 33,286,717 |
| Person | b6e530c | 16,437,164 | 18,025,958 | 32,029,451 |
| ProtobufTest | 5.7.10 | 17,080,515 | 3,405,729 | 105,661,955 |
| ProtobufTest | b6e530c | 11,308,454 | 13,839,953 | 109,147,038 |
| String | 5.7.10 | 25,240,348 | 3,699,548 | 215,012,320 |
| String | b6e530c | 13,833,814 | 18,746,757 | 215,683,156 |
| Tile | 5.7.10 | 307,142 | 173,117 | 1,235,075 |
| Tile | b6e530c | 308,794 | 182,966 | 1,214,227 |
| Union | 5.7.10 | 28,302,833 | 4,167,964 | 38,719,615 |
| Union | b6e530c | 14,043,247 | 16,234,784 | 34,721,998 |
| User | 5.7.10 | 3,342,783 | 2,089,151 | 6,990,591 |
| User | b6e530c | 3,258,844 | 2,153,159 | 7,177,272 |

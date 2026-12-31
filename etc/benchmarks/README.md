# avsc throughput

Run `pnpm perf` at the repository root to measure the checkout. Pass schema
paths to select a subset or `-w` to wrap unions.

```sh
pnpm perf -w etc/schemas/Union.avsc
```

To compare versions, run both targets from the same checkout with the same
Node version and schema order. For example, to compare the 5.7.10 release
with the JavaScript implementation after #540:

```sh
targets=$(mktemp -d)
for rev in 5.7.10 b093fc0; do
  mkdir "$targets/$rev"
  git archive "$rev" lib package.json | tar -x -C "$targets/$rev"
  pnpm -s perf --target "$targets/$rev"
done
```

The checkout generates 1,000 records per schema with a fixed V8 random seed.
The runner passes the generated Uint8Array directly to the decoder. For older
versions that return a Buffer from `toBuffer`, it converts the input to a Buffer
before timing. This matches each version's round-trip behavior.

The target decodes the bytes into its own values, validates each one and checks
that encoding reproduces the input. Compare the SHA-256 digests printed to
stderr before comparing rates. Changing the generator or schema selection can
change the inputs.

Each operation runs in batches of 1,000 records. After one warmup sample,
the runner reports the median of five samples of at least 100 ms each, in
records per second. Setup and round-trip checks are outside the timed loops.
Run on an idle machine and repeat small differences before drawing conclusions.

## Baselines

Measured on Linux arm64 (Apple, 6 virtual CPUs) with Node.js 24.24.0,
unwrapped unions and the generator from `b093fc0`. These numbers are local
reference points for the port. Rerun both targets on the same machine when
evaluating a change.

Both runs used input SHA-256
`f01b21705a4b6227760ea937e33d5142bf904a4f6a54d87d96b90d4c83db1ea2`.

| Schema | Version | fromBuffer | toBuffer | isValid |
| --- | --- | ---: | ---: | ---: |
| ArrayInt | 5.7.10 | 49,204,883 | 3,762,374 | 201,745,310 |
| ArrayInt | b093fc0 | 35,801,307 | 23,722,273 | 199,831,697 |
| ArrayString | 5.7.10 | 5,910,559 | 2,524,250 | 113,769,025 |
| ArrayString | b093fc0 | 5,763,718 | 4,098,117 | 115,672,976 |
| Bytes | 5.7.10 | 18,419,827 | 3,698,076 | 204,574,751 |
| Bytes | b093fc0 | 28,973,919 | 16,543,088 | 201,886,659 |
| Cake | 5.7.10 | 1,309,426 | 1,193,866 | 3,283,128 |
| Cake | b093fc0 | 1,408,833 | 1,270,607 | 2,998,780 |
| Coupon | 5.7.10 | 6,088,712 | 2,669,883 | 59,538,994 |
| Coupon | b093fc0 | 6,609,990 | 3,455,825 | 59,098,923 |
| Double | 5.7.10 | 107,005,115 | 3,829,311 | 224,906,854 |
| Double | b093fc0 | 95,764,449 | 34,718,051 | 225,042,900 |
| Enum | 5.7.10 | 112,111,239 | 3,748,597 | 106,271,295 |
| Enum | b093fc0 | 97,833,937 | 28,249,885 | 110,107,902 |
| Float | 5.7.10 | 115,803,749 | 3,664,755 | 227,805,959 |
| Float | b093fc0 | 102,853,898 | 35,018,866 | 227,188,889 |
| HistoryItem | 5.7.10 | 5,132,070 | 2,503,884 | 8,007,266 |
| HistoryItem | b093fc0 | 5,363,832 | 3,850,090 | 8,112,493 |
| Human | 5.7.10 | 7,324,279 | 2,738,933 | 97,279,937 |
| Human | b093fc0 | 8,334,660 | 5,089,095 | 92,955,943 |
| Int | 5.7.10 | 131,272,367 | 3,629,164 | 227,245,212 |
| Int | b093fc0 | 108,470,883 | 34,323,311 | 224,139,372 |
| Long | 5.7.10 | 107,664,367 | 3,702,951 | 212,530,472 |
| Long | b093fc0 | 94,285,768 | 29,015,409 | 198,166,637 |
| PciEvent | 5.7.10 | 575,987 | 633,085 | 1,175,017 |
| PciEvent | b093fc0 | 626,993 | 621,311 | 1,139,038 |
| Person | 5.7.10 | 33,542,303 | 3,935,376 | 33,716,548 |
| Person | b093fc0 | 32,004,176 | 17,886,536 | 32,139,294 |
| ProtobufTest | 5.7.10 | 16,968,333 | 3,486,192 | 104,508,009 |
| ProtobufTest | b093fc0 | 17,053,950 | 13,505,832 | 105,401,843 |
| String | 5.7.10 | 25,973,910 | 3,646,838 | 202,869,710 |
| String | b093fc0 | 25,235,271 | 18,256,632 | 214,404,218 |
| Tile | 5.7.10 | 310,600 | 171,558 | 1,239,965 |
| Tile | b093fc0 | 314,147 | 185,940 | 1,194,549 |
| Union | 5.7.10 | 28,125,327 | 4,009,554 | 37,832,280 |
| Union | b093fc0 | 24,073,092 | 16,596,053 | 36,553,302 |
| User | 5.7.10 | 3,375,803 | 2,069,160 | 7,019,916 |
| User | b093fc0 | 3,592,987 | 2,146,173 | 6,792,863 |

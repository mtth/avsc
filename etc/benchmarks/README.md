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
unwrapped unions and the generator from `b6e530c`. These numbers are local
reference points for the port. Rerun both targets on the same machine when
evaluating a change.

Both runs used input SHA-256
`f01b21705a4b6227760ea937e33d5142bf904a4f6a54d87d96b90d4c83db1ea2`.

| Schema | Version | fromBuffer | toBuffer | isValid |
| --- | --- | ---: | ---: | ---: |
| ArrayInt | 5.7.10 | 47,565,293 | 3,568,396 | 194,307,857 |
| ArrayInt | b6e530c | 22,606,755 | 23,695,710 | 204,517,658 |
| ArrayString | 5.7.10 | 5,864,699 | 2,450,054 | 135,544,043 |
| ArrayString | b6e530c | 5,294,784 | 4,079,380 | 135,639,748 |
| Bytes | 5.7.10 | 18,662,500 | 3,575,686 | 201,253,165 |
| Bytes | b6e530c | 19,916,826 | 16,332,933 | 203,082,261 |
| Cake | 5.7.10 | 1,210,397 | 1,217,438 | 3,242,765 |
| Cake | b6e530c | 1,331,124 | 1,275,910 | 2,939,897 |
| Coupon | 5.7.10 | 5,747,085 | 2,586,244 | 59,749,341 |
| Coupon | b6e530c | 6,348,351 | 3,485,631 | 62,553,888 |
| Double | 5.7.10 | 107,224,081 | 3,799,049 | 225,796,663 |
| Double | b6e530c | 49,587,655 | 34,594,890 | 222,957,075 |
| Enum | 5.7.10 | 113,069,177 | 3,806,824 | 110,067,730 |
| Enum | b6e530c | 45,833,765 | 28,085,659 | 108,293,435 |
| Float | 5.7.10 | 114,536,350 | 3,789,657 | 223,419,024 |
| Float | b6e530c | 52,714,169 | 35,367,841 | 222,614,575 |
| HistoryItem | 5.7.10 | 5,076,934 | 2,310,783 | 7,785,613 |
| HistoryItem | b6e530c | 4,890,359 | 3,870,941 | 7,896,764 |
| Human | 5.7.10 | 6,923,055 | 2,644,978 | 98,118,141 |
| Human | b6e530c | 7,271,467 | 5,045,832 | 97,061,770 |
| Int | 5.7.10 | 130,947,300 | 3,635,139 | 225,692,807 |
| Int | b6e530c | 52,234,657 | 34,176,518 | 215,028,794 |
| Long | 5.7.10 | 108,425,189 | 3,669,035 | 211,331,327 |
| Long | b6e530c | 48,850,831 | 29,488,729 | 211,892,630 |
| PciEvent | 5.7.10 | 563,638 | 643,675 | 1,131,061 |
| PciEvent | b6e530c | 621,012 | 619,839 | 1,094,222 |
| Person | 5.7.10 | 33,454,794 | 3,837,016 | 31,676,681 |
| Person | b6e530c | 22,525,021 | 17,516,975 | 31,083,285 |
| ProtobufTest | 5.7.10 | 15,668,939 | 3,358,885 | 104,474,755 |
| ProtobufTest | b6e530c | 13,906,132 | 13,211,355 | 102,502,249 |
| String | 5.7.10 | 26,255,083 | 3,515,674 | 213,791,585 |
| String | b6e530c | 18,612,140 | 18,455,282 | 213,145,072 |
| Tile | 5.7.10 | 308,974 | 169,398 | 1,136,186 |
| Tile | b6e530c | 308,928 | 181,383 | 1,132,828 |
| Union | 5.7.10 | 27,410,949 | 3,729,135 | 36,461,728 |
| Union | b6e530c | 17,474,652 | 16,414,170 | 36,007,847 |
| User | 5.7.10 | 3,344,596 | 1,986,196 | 7,294,027 |
| User | b6e530c | 3,404,763 | 2,127,062 | 6,963,714 |

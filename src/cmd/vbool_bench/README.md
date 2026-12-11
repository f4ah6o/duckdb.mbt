# nullable Boolean の WHERE ベンチマーク

Pure MoonBit エンジンで同じテーブル（65,536 行）を走査し、単一列 `a` と、同じ行を選ぶ複合述語を比較する。入力の作成は計測外。SQL の実行から全結果チャンクの行数取得までを計測し、毎回 32,768 行であることを確認する。`stream` は先頭チャンクまでの時間ではなく、最後まで読み切った時間である。`reference` も統合後のフィルタを利用するため、独立な速度対照ではない。

```sh
moon build src/cmd/vbool_bench --target js --release
taskset -c 2 node _build/js/release/build/cmd/vbool_bench/vbool_bench.js
```

単位は出力では µs、下表では ms。比較元の `f9a0a9f` を `git archive` で別のディレクトリに展開し、このベンチパッケージだけを足して同じ手順でビルドした。Linux x86_64、Core i9-12900H、CPU 2 固定、Node 26.15.0、moon 0.1.20261126。旧→新→新→旧の順で別プロセスを起動し、各ケースで各プロセスの先頭 3 回を除外、各版 2 × 7 回の中央値を比較した。

| 述語 | モード | 旧 | 生成カーネル統合後 | 時間の変化 |
|---|---|---:|---:|---:|
| 単一列 | execute | 11.632 | 12.048 | +3.6% |
| 単一列 | stream | 18.509 | 17.999 | −2.8% |
| 単一列 | reference | 6.203 | 5.905 | −4.8% |
| 複合 | execute | 207.838 | 30.932 | −85.1% |
| 複合 | stream | 77.995 | 21.986 | −71.8% |
| 複合 | reference | 70.215 | 12.626 | −82.0% |

目安は単一列の中央値の悪化を 10% 以内に抑え、複合述語の stream を 10% 以上短縮すること。この測定では両方を満たした。1 台・1 分布・JS release の結果であり、他ターゲットへの速度保証や CI の絶対時間閾値ではない。

## Stage 2: nullable INTEGER と BOOLEAN の混合 WHERE

比較元は Stage 1 統合済みの `4f95a28`。`git archive 4f95a28` で別ディレクトリに展開し、このベンチの `main.mbt` と `moon.pkg` をコピーした。両版で次のようにビルドし、実行は旧→新→新→旧の順に別の Node プロセスで行った（上記と同じ環境、CPU 2 固定）。

```sh
moon build src/cmd/vbool_bench --target js --release
taskset -c 2 node _build/js/release/build/cmd/vbool_bench/vbool_bench.js --stage2
```

`(score INTEGER, enabled BOOLEAN)` に `(1,TRUE),(0,FALSE),(NULL,TRUE),(2,NULL)` を繰り返して 65,536 行を投入した。両述語とも `SELECT score FROM t WHERE …` で同じ行を選び、毎回 32,768 行の返却を確認する。入力準備を除き、物理実行 (`execute`) またはストリームの末尾までの消費 (`stream`) を計測した。各ケース・プロセスで最初の 3 回を除外し、版ごとに 2 × 7 回をまとめた中央値を示す。負の変化率は時間の短縮を表す。

| 述語 | モード | 旧 (ms) | Stage 2 (ms) | 時間の変化 |
|---|---|---:|---:|---:|
| `score >= 1` | execute | 20.458 | 12.452 | −39.1% |
| `score >= 1` | stream | 19.094 | 18.461 | −3.3% |
| `(enabled AND score = 1) OR 1 < score` | execute | 67.868 | 20.291 | −70.1% |
| `(enabled AND score = 1) OR 1 < score` | stream | 33.439 | 19.658 | −41.2% |

この条件では単一比較の中央値は悪化せず、混合述語の短縮は物理実行とストリームの両方で観測された。分布やターゲットを変えた場合の性能を示すものではない。

## Stage 3: nullable INTEGER の加算投影・比較 WHERE

```sh
moon build src/cmd/vbool_bench --target js --release
taskset -c 2 node _build/js/release/build/cmd/vbool_bench/vbool_bench.js --stage3
```

`(a INTEGER, b INTEGER)` に `(1,5),(-3,2),(NULL,4),(7,-3)` を繰り返して 65,536 行を投入する。`a` の NULL 率は 25%、`b` は 0%。`SELECT a + b FROM t` は 65,536 行（NULL 25%）、`SELECT a FROM t WHERE a + b >= 4` は 32,768 行（選択率 50%）を返す。各 4 行に対する期待値は DuckDB 2.0.1 で実測した投影 `[6,-1,NULL,4]`、絞り込み `[1,7]`。両モードで全行を計測前に照合し、計測中はチャンクを末尾まで消費して行数だけを確認する。

比較元は `git archive c391fb6` を別ディレクトリに展開し、同じベンチパッケージをコピーしたもの。両版とも Pure MoonBit エンジンを通常設定で実行し、旧版の既存整数高速パスも有効なまま比較する。JS release、Node 26.15.0、moon 0.1.20261126、CPU 2 固定。旧→新→新→旧の順に別プロセスを起動し、各ケース・プロセスで最初の 3 回を除き、各版 14 回の中央値を比較する。

| クエリ | モード | 旧 (ms) | Stage 3 (ms) | 時間の変化 |
|---|---|---:|---:|---:|
| 加算投影 | execute | 9.050 | 7.836 | −13.4% |
| 加算投影 | stream | 30.801 | 21.628 | −29.8% |
| 加算比較 WHERE | execute | 51.141 | 25.492 | −50.2% |
| 加算比較 WHERE | stream | 35.983 | 24.893 | −30.8% |

この入力では全ケースで中央値が短縮した。結果はオーバーフローのない加算、上記の分布・JS release に限ったものであり、他の演算や入力分布での性能を保証しない。

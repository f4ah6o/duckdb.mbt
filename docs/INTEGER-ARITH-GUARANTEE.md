# 保証台帳：評価対象行の INTEGER 算術

対象は束縛後の同型 `INTEGER` 同士の二項 `+`・`-`・`*`。保証の単位は**評価対象に選ばれた1行**である。結果は符号付き32ビットの値、NULL、overflow のいずれかで、後二者は別の結果である。SQL の最適化や、どの行・部分式をいつ評価するかを証明するものではない。

## 算術とエラー

数学的整数で計算した値が −2³¹ 以上 2³¹−1 以下ならその値、外なら overflow。片側でも NULL なら演算せず NULL を返す。実行側は両辺を符号拡張して Int64 で演算し、Int32 の上下限を検査した後だけ縮小する。Int32 同士の積の絶対値は最大 2⁶² なので、中間積が Int64 の上限を超えることはない。成功値は比較に渡せるが、NULL は UNKNOWN、overflow はエラーであり、不採用行へ変換してはならない。

## なぜ AND/OR を一般化しないか

DuckDB 2.0.1 で `p = (x op y > 0)` を測定した。入力は id=0 が `g=FALSE` で overflow する行、1 が `g=TRUE, x=7, y=2`、2・3 が `g=NULL` かつ左右いずれかの INTEGER が NULL の行。各演算で overflow を作る `(x,y)` は加算 `(2147483647,1)`、減算 `(-2147483648,1)`、乗算 `(46341,46341)` とした。

| 式 | Boolean 投影 | WHERE の採用 id |
|---|---|---|
| `p` | overflow | overflow |
| `g AND p`、`p AND g` | overflow | `[1]` |
| `(NOT g) OR p` | overflow | `[0,1]` |
| `p OR (NOT g)` | overflow | overflow |
| `NULL::BOOLEAN AND p` | overflow | `[]` |
| `NULL::BOOLEAN OR p` | overflow | overflow |

この表は固定入力での実測であり、DuckDB が常にこの順で評価するという仕様ではない。特に、列式と異なり、overflow する定数加算の比較に対する `FALSE AND …` と `TRUE OR …` は左右どちらの順でもエラーにならなかった。従来の [Boolean WHERE の保証](BOOLEAN-WHERE-GUARANTEE.md) は全域的な三値論理についてのもので、このエラー観測を含まない。

## 証明と再現

[Lean 仕様と実行 IR](../verification/bool_where/Arith.lean) の `wide_bounds` と `wide_exact` は、拡幅した中間値の範囲と数学的整数による結果への一致を示す。`arith_correct` は全演算・全 nullable Int32 入力に対する3通りの結果の一致、`arith_cmp_correct` は算術結果を左右いずれに置いた比較でも overflow と UNKNOWN を区別することを示す。Lean 4.19.0 の公理監査で、算術4定理の推移的依存はいずれも `propext`, `Quot.sound`, `Classical.choice` だった。

```sh
cd verification/bool_where
lake build
lake env lean Audit.lean | python3 ../../scripts/check_bool_where_axioms.py
lake exe generateArith | cmp - ../../src/engine/int_arith_generated.mbt
```

[出力器](../verification/bool_where/ArithMain.lean) は証明した IR から [MoonBit カーネル](../src/engine/int_arith_generated.mbt) を生成する。再生成一致はコンパイル済みバイナリの証明ではない。符号付き演算の実装、束縛済み式の認識、ビュー・validity の読取り、エラーへの変換、呼出側の評価範囲は信頼境界に残る。

## SQL からの接続と実機照合

[アダプタ](../src/engine/verified_arith_adapter.mbt) は投影の根にある二項算術、または WHERE の根にある二項算術と同型の整数定数との6比較だけを受理する。算術の葉は INTEGER 列または非 NULL の同型リテラル。たとえば `i + 1` は対象だが、`i + -1` は単項マイナス、`i + 2147483648` は BIGINT への昇格が入るため対象外。入れ子、TRY、CASE、AND/OR の中を探索しない。

`node scripts/record_arith_oracle.mjs` は DuckDB 2.0.1 を確認してから [312 SQL の記録](../tests/differential/arith-oracle.json)と replay テストを再生成する。定数23件・直接投影23件・単独 WHERE 122件は、physical/reference 双方で行の値またはエラーを照合する。DuckDB の `Out of Range Error` に対応する Pure engine 側のカテゴリは `InvalidInput`。メッセージの完全一致は保証しない。残りのガード付き144件は、新経路に入らないことを確認するが、結果の一致を主張しない。[変更前の測定記録](../tests/differential/arith-guarded-baseline.json)では、両旧経路ともこのうち49件が DuckDB と異なった。この差は算術プリミティブの証明では解消しない。

[実行経路の試験](../src/engine/varith_adapter_wbtest.mbt)では、`Database::stream` の単純な表スキャンで最初の2048行を返し、次のバッチで overflow を返すことを直接投影と WHERE の双方で確認する。`open_query` の遅延経路と COUNT 専用経路には算術を降格しない。有限の行数予算で評価するフィルタも従来どおり。LIMIT の上にある投影は、すでに採用された行だけを評価できる。非ゼロの独立 offset、validity の63/64境界、0行、2047/2048/2049行、途中キャンセルも別に検査する。

**変異検査。** 独立コピーの Wasm-GC で3変異を1個ずつ適用した。Int32 で演算してから拡幅すると `i+1` が必要なエラーを返さず、上限を厳密不等号にすると有効な `INT32_MAX + 0` が失敗し、NULL 判定前に物理値で計算すると slice の欠損行で偽の overflow が出た。いずれもコンパイル成功後のテスト失敗で検出し、復元後に同じテストが通った。

[旧版との性能比較](../src/cmd/vbool_bench/README.md)は JS release の正常値のみを対象にし、結果を全行照合してから時間を測る。エラー時の速度や他のターゲットに一般化しない。

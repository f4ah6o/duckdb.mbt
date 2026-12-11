# 保証台帳：Boolean 論理と INTEGER 比較の WHERE

識別子: `bool-where/v2`（v1 の Boolean 断片を含む）。対象は SQL 文字列一般ではなく、束縛後に対象断片に入った述語の**行選択**である。「IR が仕様に従う」「有限個の基本規則を DuckDB 実機と照合する」「実装の接着層を試験する」はそれぞれ別の主張である。

## 追跡例

```sql
CREATE TABLE t (id INTEGER, b BOOLEAN, a BOOLEAN);
INSERT INTO t VALUES (1, NULL, TRUE), (2, FALSE, FALSE), (3, TRUE, NULL);
SELECT id FROM t WHERE a OR (b AND a) ORDER BY id;
```

たとえば入力スキーマが `(id,b,a)` なら、左からの列参照は `2,1,2`、参照列対応表は `[2,1]`、式は `Or(Col(0), And(Col(1), Col(0)))`。バッチが上記3行を挿入順に含む場合、選択インデックスは `[0]`。実際に列削減されていれば番号は**その時点の入力スキーマ**に対して読み直す。選択が保証対象であり、この例のパース、最適化、投影、ソートまで証明したという意味ではない。

| 項目 | 範囲・証拠 |
|---|---|
| 受理する式 | 同一の入力スキーマで束縛済みの Boolean 列、Boolean 定数、NULL（`Boolean` / `Null` 型）、`NOT/AND/OR`。部分降格なし。 |
| INTEGER 比較 | `INTEGER` 列と同型の非 NULL 整数リテラル（符号付き32ビット範囲）との `=` `<>` `<` `<=` `>` `>=`。左右の順序を保つ。列対列、キャスト、算術、型昇格、NULL 定数との比較は降格しない。 |
| 比較の意味 | 実行 IR は `Int32` の符号付き比較を使い、行仕様は `Int32.toInt` による数学的整数の順序を使う。NULL が片側にあれば結果は UNKNOWN。INTEGER 値・validity・offset を正しく読むことと、MoonBit の比較が符号付き比較を実装することはコンパイル後の信頼境界に残る。 |
| 境界の判定 | 正しく束縛された対象外の式は、スロットを保持せず従来経路へ渡す。降格時に調べる論理演算の引数型・結果型や Boolean リテラルの値と型が束縛規約に反する場合は、未対応ではなく内部破損として `Internal` を返す。 |
| ビットマップ | 現行の `ValidityBitmap::new` は物理長 n に対しちょうど ceil(n/64) ワードを確保する。生成経路では不足・余剰とも拒否する。余剰容量を導入する場合はこの境界も更新する。 |
| 入力・観測 | 有効なスロット、整合した可視長と validity、有効な半開範囲。観測は「行単位の三値仕様で TRUE になる元の行番号列」。NULL と FALSE はどちらも不採用だが、式の途中で同一視しない。 |
| 仕様と定理 | `BoolWhere.eval_correct`：1行の評価。`BoolWhere.select_range_correct`：既存出力を保存して範囲の採用行を追記。`BoolWhere.select_partition_correct`：隣接区間に分割しても同じ出力。Lean で検査する対象は生成元であり、コンパイル済みバイナリではない。 |
| 公理 | 実際の推移的依存は各リビジョンの CI 成果物 `bool-where-axioms` を参照する。許可集合は `propext`、`Quot.sound`、`Classical.choice`。許可集合がそのまま使用集合という意味ではない。 |
| upstream | DuckDB 2.0.1 の AND/OR 各9入力、NOT 3入力、WHERE 採否3入力。全数なのはこの24件の基本規則だけ。複合 SQL の照合はサンプル試験。 |
| 信頼境界 | Lean カーネル、IR→MoonBit 出力器、MoonBit コンパイラ・実行系、束縛済み式の降格、圧縮スロット対応、ビュー構築、`read_col` 相当の **offset と validity の読取り**、生成関数の呼び出し、`gather`。再生成一致は出力器の正しさを証明しない。 |
| 境界試験 | 混在列・再参照でスロット、非ゼロ offset とビット63/64で NULL 読取り、0列N行で明示行数、2,047/2,048/2,049行で分割と行番号の原点を検査する。 |
| 除外 | パーサ、バインダ、一般の SQL エラー・型変換・評価順、キャンセル時の結果、資源不足、永続化、並行性。内部で行順を保存することは ORDER BY のない SQL の出力順の保証ではない。 |

`score INTEGER` に対して実際に束縛すると、`score = -1` の右辺は `BUnary(Negate, …, Integer)`。`score = -2147483648` は左辺が BIGINT へのキャスト、右辺が BIGINT の単項マイナスになる。したがって両方とも従来経路を使う。負数や最小値が**列の値**である `score < 1` はこの制約を受けない。

CI の各検査は独立に読む。Lean が通っても oracle のバージョン不一致や本番で対象経路を通らないケースを合格に数えない。固定版が利用できないときに旧バージョンの出力で代用しない。

overflow を起こし得る算術は v2 の三値 IR には含めない。[INTEGER 算術の台帳](INTEGER-ARITH-GUARANTEE.md)は、評価対象行を決める処理とその行での演算を区別して扱う。

## 実装箇所と再現

- [本番の降格・ビュー・行選択](../src/engine/verified_bool_adapter.mbt) → [生成された評価器](../src/engine/bool_where_generated.mbt)。参照実行、物理実行（bounded と COUNT の対象経路を含む）、ストリームから呼び出す。未知の式は従来の評価器を使う。現在の列種別は `Flat` のみで、他のエンコーディングを追加するときはビュー構築を見直す。
- [証明と IR](../verification/bool_where/BoolWhere.lean) と [出力器](../verification/bool_where/Main.lean)。`BoolWhere.signedCmp_correct` は全6演算について符号付き比較と数学的整数の比較が一致することを示す。この補題と既存の行評価・範囲選択・分割の計4定理の実使用公理はいずれも `propext`、`Quot.sound`。Lean 側は `Fin` でスロットを制約するが、行の物理範囲は MoonBit 側の事前検査を信頼する。
- [固定版の測定記録](../tests/differential/vbool-oracle.json)は計116件。v1 の24基本ケースと指定 seed・深さ2と3の48式を保存し、INTEGER 列を含む22述語について投影と WHERE の44件を追加した。追加の WHERE は14件で検証経路、8件で従来経路を確認する。投影のうち v1 の21件と v2 の15件は生成評価器の三値も直接照合する（最小値の定数は手で構成した束縛済み式）。[接着層の試験](../src/engine/vbool_adapter_wbtest.mbt)とは別に計上する。
- **検査の負例**：隔離コピーで `VU => out.push(row)` に変えると `SELECT 1 WHERE NULL` が失敗し、2列のスロットを交換すると `WHERE ((b OR FALSE) OR (NOT a))` の行 ID 照合が失敗した。v2 の整数比較では、`i < 0` の左右を交換すると負数・正数の投影結果が反転し、NULL 分岐の UNKNOWN を FALSE に変えると `i = 0` の末尾2行の三値照合が失敗した。隔離コピーで変異を独立に適用し、元に戻すと同じ試験が成功することを確認した。
- [変更前後の JS release ベンチマーク](../src/cmd/vbool_bench/README.md)。性能結果はそのターゲット・測定環境に限る。

```sh
# verification/bool_where で、lean-toolchain に指定した版を使用
lake build
lake env lean Audit.lean | python3 ../../scripts/check_bool_where_axioms.py
lake exe generate | cmp - ../../src/engine/bool_where_generated.mbt

# リポジトリのルートで固定依存をインストールした後に実行
node scripts/record_vbool_oracle.mjs
git diff --exit-code -- tests/differential/vbool-oracle.json
for target in js wasm wasm-gc native; do moon test src/engine --target "$target" || exit 1; done
```

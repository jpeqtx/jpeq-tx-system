# JPEQ DMクエリコマンド

JPEQは、Meshtasticのダイレクトメッセージ（DM）で送られた問い合わせに、DMで返信します。
JPEQノード宛てに下記のコマンドをDMで送ってください。LoRa経由でも、MQTTゲートウェイ経由でも使えます。

## ルール

- コマンドは大文字・小文字を区別しません（`#eq5` でも動きます）。
- メッセージ全体がコマンドと一致したときだけ反応します。文の中にコマンドが含まれていても反応しません。
- 送信は1人あたり1分に1回までです。
- 該当する情報がない場合も、必ず1通返信します。
- 返信は低優先度です。EEWなどの緊急情報が常に優先されます。

## コマンド

### `#EQ[件数] [I震度] [Mマグニチュード] [地名]` — 地震の履歴

- 件数: 1〜10、省略時は5。`#EQ` の直後に続けて書きます（例 `#EQ5`）。
- `I`: 最低震度。JPEQの英語表記で、`I1`, `I2`, `I3`, `I4`, `I5-`（5弱）, `I5+`（5強）, `I6-`（6弱）, `I6+`（6強）, `I7`。省略時は `I3`。
- `M`: 最低マグニチュード。小数可（例 `M6.5`）。
- 地名: 残りの文字列を、英語の震源名に含まれるかで照合します（部分一致、大文字小文字区別なし）。都道府県名だけでも絞り込めます（例: `Miyagi` で宮城県の陸地と沖合の両方）。`Miyagi` は宮城県の陸地と宮城県沖の両方に当たり、`Off Miyagi` は沖合だけ（Off East of Miyagi のような形も含む）に絞ります。

例:

```
#EQ            → 震度3以上の直近5件
#EQ10 I4       → 震度4以上の直近10件
#eq5 m4 OFF SANRIKU → 三陸沖のM4以上、直近5件
```

返信（地震1件ごとに1通）:

```
[[EQ HISTORY]] 2026/12/05 23:14 Off Miyagi | M:5.8 | I:4
```

#### 震源名の表記について

地名の照合は、返信に表示される英語の震源名に対して行います。震源名は辞書で次のように表記されます。

| 日本語 | 英語表記 |
|---|---|
| 宮城県沖 | Off MIYAGI |
| 三陸沖 | Off Sanriku |
| 京都府沖 | Off the Coast of KYOTO |
| 奄美大島北西沖 | Off the northwest Coast of Amami Oshima, KAGOSHIMA |
| 日本海 | Sea of Japan |
| 日向灘 | Hyuganada Sea, KYUSHU Region |
| 熊本県天草・芦北地方 | Amakusa / Ashikita, KUMAMOTO |

照合のコツ:

- 文字列を含む震源名が全て当たります。`Miyagi` だけでは、辞書の表記が大文字の `MIYAGI` のものも含めて当たります（大文字小文字は区別しません）。
- 沖合だけに絞りたいときは、先頭の `Off` を含めてください。`Off` だけでも沖合全部が対象になります。
- 海域名で絞る場合は `Sea of Japan` のような海域の表記を使ってください。

#### 海域名一覧（全102海域）

| 海域名（日本語） | 照合に使う英語名 |
|---|---|
| オホーツク海 | Sea of Okhotsk |
| 日本海 | Sea of Japan |
| 東シナ海 | East Chugoku Sea |
| フィリピン海 | Philippine Sea |
| 瀬戸内海 | Seto Inland Sea |
| 伊勢湾 | Ise Bay, TOKAI Region |
| 大阪湾 | OSAKA Bay |
| 紀伊水道 | Kii Channel, KINKI Region |
| 豊後水道 | Bungo Channel, SHIKOKU Region |
| 日向灘 | Hyuganada Sea, KYUSHU Region |
| 駿河湾 | Suruga Bay, TOKAI Region |
| 相模湾 | Sagami Bay |
| 東京湾 | TOKYO Bay |
| 富山湾 | TOYAMA Bay |
| 若狭湾 | Wakasa Bay, HOKURIKU Region |
| 土佐湾 | Tosa Bay, SHIKOKU Region |
| 仙台湾 | Sendai Bay, TOHOKU Region |
| 石狩湾 | Ishikari Bay, HOKKAIDO |
| 内浦湾 | Uchiura Bay, HOKKAIDO |
| 陸奥湾 | Mutsu Bay |
| 伊予灘 | Iyo Nada, SHIKOKU Region |
| 安芸灘 | Aki Nada, SHIKOKU Region |
| 周防灘 | Suo Nada, CHUGOKU Region |
| 遠州灘 | Enshunada Sea, TOKAI Region |
| 薩摩半島西方沖 | West off Satsuma Peninsula, KYUSHU Region |
| 四国沖 | Off Shikoku, SHIKOKU Region |
| 山陰沖 | Off San-in Coast |
| 宗谷海峡 | Soya Strait, HOKKAIDO |
| 津軽海峡 | Tsugaru Strait, HOKKAIDO |
| 対馬海峡 | Tsushima Strait, KYUSHU Region |
| 朝鮮海峡 | Korea Strait |
| 明石海峡 | Akashi Strait |
| 鳴門海峡 | Naruto Strait |
| 関門海峡 | Kanmon Strait |
| 来島海峡 | Kurushima Strait |
| 大隅海峡 | Osumi Strait |
| 浦賀水道 | Uraga Channel |
| オホーツク海沿岸 | Okhotsk Sea Coast |
| 北海道太平洋沿岸東部 | Pacific Coast of Hokkaido, Eastern Part |
| 北海道太平洋沿岸中部 | Pacific Coast of Hokkaido, Central Part |
| 北海道太平洋沿岸西部 | Pacific Coast of Hokkaido, Western Part |
| 北海道日本海沿岸北部 | Sea of Japan Coast of Hokkaido, Northern Part |
| 北海道日本海沿岸南部 | Sea of Japan Coast of Hokkaido, Southern Part |
| 青森県日本海沿岸 | Sea of Japan Coast of AOMORI |
| 青森県太平洋沿岸 | Pacific Coast of AOMORI |
| 岩手県 | IWATE |
| 宮城県 | MIYAGI |
| 福島県 | FUKUSHIMA |
| 秋田県 | AKITA |
| 山形県 | YAMAGATA |
| 茨城県 | IBARAKI |
| 千葉県九十九里・外房 | Kujukuri and Sotobo Area, CHIBA |
| 千葉県内房 | Uchibo Area, CHIBA |
| 東京湾内湾 | Tokyo Bay Inner Area |
| 伊豆諸島 | Izu Islands |
| 小笠原諸島 | Ogasawara Islands |
| 相模湾・三浦半島 | Sagami Bay and Miura Peninsula |
| 静岡県 | SHIZUOKA |
| 愛知県外海 | Pacific Coast of AICHI |
| 伊勢・三河湾 | Ise and Mikawa Bays |
| 三重県南部 | Southern Part of MIE |
| 新潟県上中下越 | Joetsu, Chuetsu and Kaetsu, NIIGATA |
| 佐渡 | Sado,NIIGATA |
| 富山県 | TOYAMA |
| 石川県能登 | Noto Area, ISHIKAWA |
| 石川県加賀 | Kaga Area, ISHIKAWA |
| 福井県 | FUKUI |
| 京都府 | KYOTO |
| 兵庫県北部 | Northern Part of HYOGO |
| 兵庫県瀬戸内海沿岸 | Seto Inland Sea Coast of HYOGO |
| 淡路島南部 | Southern Part of Awaji Island |
| 大阪府 | OSAKA |
| 和歌山県 | WAKAYAMA |
| 鳥取県 | TOTTORI |
| 島根県出雲・石見 | Izumo and Iwami Area, SHIMANE |
| 隠岐 | Oki,SHIMANE |
| 岡山県 | OKAYAMA |
| 広島県 | HIROSHIMA |
| 香川県 | KAGAWA |
| 愛媛県瀬戸内海沿岸 | Seto Inland Sea Coast of EHIME |
| 愛媛県宇和海沿岸 | Uwa Sea Coast of EHIME |
| 徳島県 | TOKUSHIMA |
| 高知県 | KOCHI |
| 山口県瀬戸内海沿岸 | Seto Inland Sea Coast of YAMAGUCHI |
| 山口県日本海沿岸 | Sea of Japan Coast of YAMAGUCHI |
| 福岡県瀬戸内海沿岸 | Seto Inland Sea Coast of FUKUOKA |
| 福岡県日本海沿岸 | Sea of Japan Coast of FUKUOKA |
| 佐賀県北部 | Northern Part of SAGA |
| 長崎県西方 | Western Coast of NAGASAKI |
| 壱岐・対馬 | Iki and Tsushima |
| 有明・八代海 | Ariake and Yatsushiro Seas |
| 熊本県天草灘沿岸 | Amakusa-nada Coast, KUMAMOTO |
| 大分県瀬戸内海沿岸 | Seto Inland Sea Coast of OITA |
| 大分県豊後水道沿岸 | Bungo Suido Strait Coast, OITA |
| 宮崎県 | MIYAZAKI |
| 鹿児島県東部 | Eastern Part of KAGOSHIMA |
| 鹿児島県西部 | Western Part of KAGOSHIMA |
| 種子島・屋久島地方 | Tanegashima and Yakushima Region |
| 奄美群島・トカラ列島 | Amami Islands and Tokara Islands |
| 沖縄本島地方 | Okinawa Main Island Region |
| 宮古島・八重山地方 | Miyakojima and Yaeyama Region |
| 大東島地方 | Daito Islands Region |

### `#TSU[件数] [地域名]` — 津波警報・注意報の履歴

直近の津波警報・注意報の発表履歴（解除を含む）を、新しい順に返します。件数の省略時は5。地域名で沿岸地域を絞れます。

```
#TSU3 Miyagi
```

### `#WX [Lレベル] [地名]` — 気象警報・注意報（現在の状態）

現在発表中の警報・注意報を返します。

- `L`: 最低レベル（例 `L2`）。省略時は L3 以上（警報級以上）です。注意報まで見たいときは `L2` を指定してください。
- 地名: 地域の英語名に含まれるもので照合します。都道府県名だけでも絞り込めます（例: `OKINAWA` だけでも、沖縄県の全区分が対象になります）。地域名の末尾には都道府県名が付くため、`Tokyo` は伊豆諸島・小笠原諸島を含む東京都の全地域、`Tokyo Region` は本土のみ、`Ogasawara` は小笠原諸島のみに当たります。

```
#WX L2 Tokyo
```

返信:

```
[[WEATHER WARNING]] 2026/12/06 06:40
Tokyo Region, TOKYO|L:3 Heavy Rain Warning since 05:12|L:2 Flood Advisory since 04:48
```

#### 区分名一覧（全142区分）

地名の照合は、下表の英語名に対して行います。日本語の区分名から、対応する英語名を確認してください。

| コード | 区分名（日本語） | 照合に使う英語名 |
|---|---|---|
| 011000 | 宗谷地方 | Soya Region, HOKKAIDO |
| 012010 | 上川地方 | Kamikawa Region, HOKKAIDO |
| 012020 | 留萌地方 | Rumoi Region, HOKKAIDO |
| 013010 | 網走地方 | Abashiri Region, HOKKAIDO |
| 013020 | 北見地方 | Kitami Region, HOKKAIDO |
| 013030 | 紋別地方 | Mombetsu Region, HOKKAIDO |
| 014010 | 根室地方 | Nemuro Region, HOKKAIDO |
| 014020 | 釧路地方 | Kushiro Region, HOKKAIDO |
| 014030 | 十勝地方 | Tokachi Region, HOKKAIDO |
| 015010 | 胆振地方 | Iburi Region, HOKKAIDO |
| 015020 | 日高地方 | Hidaka Region, HOKKAIDO |
| 016010 | 石狩地方 | Ishikari Region, HOKKAIDO |
| 016020 | 空知地方 | Sorachi Region, HOKKAIDO |
| 016030 | 後志地方 | Shiribeshi Region, HOKKAIDO |
| 017010 | 渡島地方 | Oshima Region, HOKKAIDO |
| 017020 | 檜山地方 | Hiyama Region, HOKKAIDO |
| 020010 | 青森県津軽 | Tsugaru AOMORI |
| 020020 | 青森県下北 | Shimokita AOMORI |
| 020030 | 青森県三八上北 | Sanpachi-Kamikita AOMORI |
| 030010 | 岩手県内陸 | Inland IWATE |
| 030020 | 岩手県沿岸北部 | Northern Coast IWATE |
| 030030 | 岩手県沿岸南部 | Southern Coast IWATE |
| 040010 | 宮城県東部 | Eastern MIYAGI |
| 040020 | 宮城県西部 | Western MIYAGI |
| 050010 | 秋田県沿岸 | Coastal AKITA |
| 050020 | 秋田県内陸 | Inland AKITA |
| 060010 | 山形県村山 | Murayama YAMAGATA |
| 060020 | 山形県置賜 | Okitama YAMAGATA |
| 060030 | 山形県庄内 | Shonai YAMAGATA |
| 060040 | 山形県最上 | Mogami YAMAGATA |
| 070010 | 福島県中通り | Nakadori FUKUSHIMA |
| 070020 | 福島県浜通り | Hamadori FUKUSHIMA |
| 070030 | 福島県会津 | Aizu FUKUSHIMA |
| 080010 | 茨城県北部 | Northern IBARAKI |
| 080020 | 茨城県南部 | Southern IBARAKI |
| 090010 | 栃木県南部 | Southern TOCHIGI |
| 090020 | 栃木県北部 | Northern TOCHIGI |
| 100010 | 群馬県南部 | Southern GUNMA |
| 100020 | 群馬県北部 | Northern GUNMA |
| 110010 | 埼玉県南部 | Southern SAITAMA |
| 110020 | 埼玉県北部 | Northern SAITAMA |
| 110030 | 埼玉県秩父地方 | Chichibu SAITAMA |
| 120010 | 千葉県北西部 | Northwestern CHIBA |
| 120020 | 千葉県北東部 | Northeastern CHIBA |
| 120030 | 千葉県南部 | Southern CHIBA |
| 130010 | 東京地方 | Tokyo Region, TOKYO |
| 130020 | 伊豆諸島北部 | Izu Islands North, TOKYO |
| 130030 | 伊豆諸島南部 | Izu Islands South, TOKYO |
| 130040 | 小笠原諸島 | Ogasawara Islands, TOKYO |
| 140010 | 神奈川県東部 | Eastern KANAGAWA |
| 140020 | 神奈川県西部 | Western KANAGAWA |
| 150010 | 新潟県下越 | Kaetsu NIIGATA |
| 150020 | 新潟県中越 | Chuetsu NIIGATA |
| 150030 | 新潟県上越 | Joetsu NIIGATA |
| 150040 | 新潟県佐渡 | Sado NIIGATA |
| 160010 | 富山県東部 | Eastern TOYAMA |
| 160020 | 富山県西部 | Western TOYAMA |
| 170010 | 石川県加賀 | Kaga ISHIKAWA |
| 170020 | 石川県能登 | Noto ISHIKAWA |
| 180010 | 福井県嶺北 | Reihoku FUKUI |
| 180020 | 福井県嶺南 | Reinan FUKUI |
| 190010 | 山梨県中・西部 | Central/Western YAMANASHI |
| 190020 | 山梨県東部・富士五湖 | Eastern/Fuji Five Lakes YAMANASHI |
| 200010 | 長野県北部 | Northern NAGANO |
| 200020 | 長野県中部 | Central NAGANO |
| 200030 | 長野県南部 | Southern NAGANO |
| 210010 | 岐阜県美濃地方 | Mino GIFU |
| 210020 | 岐阜県飛騨地方 | Hida GIFU |
| 220010 | 静岡県中部 | Central SHIZUOKA |
| 220020 | 静岡県伊豆 | Izu SHIZUOKA |
| 220030 | 静岡県東部 | Eastern SHIZUOKA |
| 220040 | 静岡県西部 | Western SHIZUOKA |
| 230010 | 愛知県西部 | Western AICHI |
| 230020 | 愛知県東部 | Eastern AICHI |
| 240010 | 三重県北中部 | North/Central MIE |
| 240020 | 三重県南部 | Southern MIE |
| 250010 | 滋賀県南部 | Southern SHIGA |
| 250020 | 滋賀県北部 | Northern SHIGA |
| 260010 | 京都府南部 | Southern KYOTO |
| 260020 | 京都府北部 | Northern KYOTO |
| 270000 | 大阪府 | OSAKA |
| 280010 | 兵庫県南部 | Southern HYOGO |
| 280020 | 兵庫県北部 | Northern HYOGO |
| 290010 | 奈良県北部 | Northern NARA |
| 290020 | 奈良県南部 | Southern NARA |
| 300010 | 和歌山県北部 | Northern WAKAYAMA |
| 300020 | 和歌山県南部 | Southern WAKAYAMA |
| 310010 | 鳥取県東部 | Eastern TOTTORI |
| 310020 | 鳥取県中・西部 | Central/Western TOTTORI |
| 320010 | 島根県東部 | Eastern SHIMANE |
| 320020 | 島根県西部 | Western SHIMANE |
| 320030 | 島根県隠岐 | Oki SHIMANE |
| 330010 | 岡山県南部 | Southern OKAYAMA |
| 330020 | 岡山県北部 | Northern OKAYAMA |
| 340010 | 広島県南部 | Southern HIROSHIMA |
| 340020 | 広島県北部 | Northern HIROSHIMA |
| 360010 | 徳島県北部 | Northern TOKUSHIMA |
| 360020 | 徳島県南部 | Southern TOKUSHIMA |
| 370000 | 香川県 | KAGAWA |
| 380010 | 愛媛県中予 | Chuyo EHIME |
| 380020 | 愛媛県東予 | Toyo EHIME |
| 380030 | 愛媛県南予 | Nanyo EHIME |
| 390010 | 高知県中部 | Central KOCHI |
| 390020 | 高知県東部 | Eastern KOCHI |
| 390030 | 高知県西部 | Western KOCHI |
| 350010 | 山口県西部 | Western YAMAGUCHI |
| 350020 | 山口県中部 | Central YAMAGUCHI |
| 350030 | 山口県東部 | Eastern YAMAGUCHI |
| 350040 | 山口県北部 | Northern YAMAGUCHI |
| 400010 | 福岡県福岡地方 | Fukuoka Region FUKUOKA |
| 400020 | 福岡県北九州地方 | Kitakyushu Region FUKUOKA |
| 400030 | 福岡県筑豊地方 | Chikuho FUKUOKA |
| 400040 | 福岡県筑後地方 | Chikugo FUKUOKA |
| 410010 | 佐賀県南部 | Southern SAGA |
| 410020 | 佐賀県北部 | Northern SAGA |
| 420010 | 長崎県南部 | Southern NAGASAKI |
| 420020 | 長崎県北部 | Northern NAGASAKI |
| 420030 | 壱岐・対馬 | Iki/Tsushima, NAGASAKI |
| 420040 | 長崎県五島 | Goto Islands, NAGASAKI |
| 430010 | 熊本県熊本地方 | Kumamoto Region KUMAMOTO |
| 430020 | 熊本県阿蘇地方 | Aso Region KUMAMOTO |
| 430030 | 熊本県天草・芦北地方 | Amakusa/Ashikita Region KUMAMOTO |
| 430040 | 熊本県球磨地方 | Kuma Region KUMAMOTO |
| 440010 | 大分県中部 | Central OITA |
| 440020 | 大分県北部 | Northern OITA |
| 440030 | 大分県西部 | Western OITA |
| 440040 | 大分県南部 | Southern OITA |
| 450010 | 宮崎県南部平野部 | Southern Plains MIYAZAKI |
| 450020 | 宮崎県北部平野部 | Northern Plains MIYAZAKI |
| 450030 | 宮崎県南部山沿い | Southern Mountains MIYAZAKI |
| 450040 | 宮崎県北部山沿い | Northern Mountains MIYAZAKI |
| 460010 | 薩摩地方 | Satsuma Region, KAGOSHIMA |
| 460020 | 大隅地方 | Osumi Region, KAGOSHIMA |
| 460030 | 種子島・屋久島地方 | Tanegashima-Yakushima Region, KAGOSHIMA |
| 460040 | 奄美地方 | Amami Region, KAGOSHIMA |
| 471010 | 本島中南部 | Central/Southern Main Island, OKINAWA |
| 471020 | 本島北部 | Northern Main Island, OKINAWA |
| 471030 | 久米島 | Kumejima, OKINAWA |
| 472000 | 大東島地方 | Daito Islands, OKINAWA |
| 473000 | 宮古島地方 | Miyako Islands, OKINAWA |
| 474010 | 石垣島地方 | Ishigakijima Region, OKINAWA |
| 474020 | 与那国島地方 | Yonagunijima Region, OKINAWA |

### `#TY` — 台風（現在の状況）

現在活動中の台風だけを返します。消滅した台風は返しません。

### `#FLD [河川名・地域名]` — 河川洪水情報（現在の状態）

現在、警戒レベル以上になっている河川を返します。

```
#FLD Tama
```

### `#VOL [火山名]` — 火山（現在の状態）

現在の噴火警戒レベルを返します。

```
#VOL Sakurajima
```

## 該当がない場合

条件を添えた文面で、必ず1通返します。例:

```
[[EQ HISTORY]] No earthquakes matched: I>=4, M>=5, Off Sanriku
[[WEATHER WARNING]] No active warnings: Tokyo, Level >= 2
```

using System.Buffers;
using System.Collections.Frozen;
using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Text without accents, as DuckDB's <c>strip_accents</c>: decomposed (Unicode's NFD), its marks left out, and composed again. By a table of its own, for .NET decomposes nothing where it runs without ICU.
/// What a mark is .NET knows by itself. A letter that Unicode does not take apart (ø, ł, ß) stays.
/// </summary>
internal static class Accents
{
    // The syllables of Hangul: those of a first consonant, a vowel and maybe a last consonant, which alone compose again without a mark.
    private const int Syllables = 0xAC00, Firsts = 0x1100, Vowels = 0x1161, Lasts = 0x11A7, FirstCount = 19, VowelCount = 21, LastCount = 28;

    /// <summary>A character without its marks and those that are it with some; what looks the same elsewhere is written by its number.</summary>
    private static ReadOnlySpan<byte> Letters =>
        ";\u037E <≮ =≠ >≯ AÀÁÂÃÄÅĀĂĄǍǞǠǺȀȂȦḀẠẢẤẦẨẪẬẮẰẲẴẶ\u212B BḂḄḆ CÇĆĈĊČḈ DĎḊḌḎḐḒ EÈÉÊËĒĔĖĘĚȄȆȨḔḖḘḚḜẸẺẼẾỀỂỄỆ FḞ GĜĞĠĢǦǴḠ HĤȞḢḤḦḨḪ "u8 +
        "IÌÍÎÏĨĪĬĮİǏȈȊḬḮỈỊ JĴ KĶǨḰḲḴ\u212A LĹĻĽḶḸḺḼ MḾṀṂ NÑŃŅŇǸṄṆṈṊ OÒÓÔÕÖŌŎŐƠǑǪǬȌȎȪȬȮȰṌṎṐṒỌỎỐỒỔỖỘỚỜỞỠỢ PṔṖ RŔŖŘȐȒṘṚṜṞ SŚŜŞŠȘṠṢṤṦṨ TŢŤȚṪṬṮṰ "u8 +
        "UÙÚÛÜŨŪŬŮŰŲƯǓǕǗǙǛȔȖṲṴṶṸṺỤỦỨỪỬỮỰ VṼṾ WŴẀẂẄẆẈ XẊẌ YÝŶŸȲẎỲỴỶỸ ZŹŻŽẐẒẔ `\u1FEF aàáâãäåāăąǎǟǡǻȁȃȧḁạảấầẩẫậắằẳẵặ bḃḅḇ cçćĉċčḉ dďḋḍḏḑḓ "u8 +
        "eèéêëēĕėęěȅȇȩḕḗḙḛḝẹẻẽếềểễệ fḟ gĝğġģǧǵḡ hĥȟḣḥḧḩḫẖ iìíîïĩīĭįǐȉȋḭḯỉị jĵǰ kķǩḱḳḵ lĺļľḷḹḻḽ mḿṁṃ nñńņňǹṅṇṉṋ "u8 +
        "oòóôõöōŏőơǒǫǭȍȏȫȭȯȱṍṏṑṓọỏốồổỗộớờởỡợ pṕṗ rŕŗřȑȓṙṛṝṟ sśŝşšșṡṣṥṧṩ tţťțṫṭṯṱẗ uùúûüũūŭůűųưǔǖǘǚǜȕȗṳṵṷṹṻụủứừửữự vṽṿ wŵẁẃẅẇẉẘ xẋẍ "u8 +
        "yýÿŷȳẏẙỳỵỷỹ zźżžẑẓẕ ¨΅῁῭\u1FEE ´\u1FFD ·\u0387 ÆǢǼ ØǾ æǣǽ øǿ ſẛ ƷǮ ʒǯ ʹ\u0374 ΑΆἈἉἊἋἌἍἎἏᾈᾉᾊᾋᾌᾍᾎᾏᾸᾹᾺ\u1FBBᾼ ΕΈἘἙἚἛἜἝῈ\u1FC9 "u8 +
        "ΗΉἨἩἪἫἬἭἮἯᾘᾙᾚᾛᾜᾝᾞᾟῊ\u1FCBῌ ΙΊΪἸἹἺἻἼἽἾἿῘῙῚ\u1FDB ΟΌὈὉὊὋὌὍῸ\u1FF9 ΡῬ ΥΎΫὙὛὝὟῨῩῪ\u1FEB ΩΏὨὩὪὫὬὭὮὯᾨᾩᾪᾫᾬᾭᾮᾯῺ\u1FFBῼ\u2126 "u8 +
        "αάἀἁἂἃἄἅἆἇὰ\u1F71ᾀᾁᾂᾃᾄᾅᾆᾇᾰᾱᾲᾳᾴᾶᾷ εέἐἑἒἓἔἕὲ\u1F73 ηήἠἡἢἣἤἥἦἧὴ\u1F75ᾐᾑᾒᾓᾔᾕᾖᾗῂῃῄῆῇ ιΐίϊἰἱἲἳἴἵἶἷὶ\u1F77\u1FBEῐῑῒ\u1FD3ῖῗ "u8 +
        "οόὀὁὂὃὄὅὸ\u1F79 ρῤῥ υΰϋύὐὑὒὓὔὕὖὗὺ\u1F7Bῠῡῢ\u1FE3ῦῧ ωώὠὡὢὣὤὥὦὧὼ\u1F7Dᾠᾡᾢᾣᾤᾥᾦᾧῲῳῴῶῷ ϒϓϔ ІЇ АӐӒ ГЃ ЕЀЁӖ ЖӁӜ ЗӞ ИЍЙӢӤ КЌ ОӦ УЎӮӰӲ ЧӴ "u8 +
        "ЫӸ ЭӬ аӑӓ гѓ еѐёӗ жӂӝ зӟ ийѝӣӥ кќ оӧ уўӯӱӳ чӵ ыӹ эӭ ії ѴѶ ѵѷ ӘӚ әӛ ӨӪ өӫ \u05D0\uFB2E\uFB2F\uFB30 \u05D1\uFB31\uFB4C \u05D2\uFB32 "u8 +
        "\u05D3\uFB33 \u05D4\uFB34 \u05D5\uFB35\uFB4B \u05D6\uFB36 \u05D8\uFB38 \u05D9\uFB1D\uFB39 \u05DA\uFB3A \u05DB\uFB3B\uFB4D "u8 +
        "\u05DC\uFB3C \u05DE\uFB3E \u05E0\uFB40 \u05E1\uFB41 \u05E3\uFB43 \u05E4\uFB44\uFB4E \u05E6\uFB46 \u05E7\uFB47 \u05E8\uFB48 "u8 +
        "\u05E9\uFB2A\uFB2B\uFB2C\uFB2D\uFB49 \u05EA\uFB4A \u05F2\uFB1F \u0627\u0622\u0623\u0625 \u0648\u0624 \u064A\u0626 \u06C1\u06C2 "u8 +
        "\u06D2\u06D3 \u06D5\u06C0 क\u0958 ख\u0959 ग\u095A ज\u095B ड\u095C ढ\u095D नऩ फ\u095E य\u095F रऱ ळऴ ড\u09DC ঢ\u09DD য\u09DF ਖ\u0A59 "u8 +
        "ਗ\u0A5A ਜ\u0A5B ਫ\u0A5E ਲ\u0A33 ਸ\u0A36 ଡ\u0B5C ଢ\u0B5D ஒஔ ཀ\u0F69 ག\u0F43 ཌ\u0F4D ད\u0F52 བ\u0F57 ཛ\u0F5C ဥဦ ᬅᬆ ᬇᬈ ᬉᬊ ᬋᬌ ᬍᬎ ᬑᬒ "u8 +
        "᾿῍῎῏ ῾῝῞῟ \u2002\u2000 \u2003\u2001 ←↚ →↛ ↔↮ ⇐⇍ ⇒⇏ ⇔⇎ ∃∄ ∈∉ ∋∌ ∣∤ ∥∦ ∼≁ ≃≄ ≅≇ ≈≉ ≍≭ ≡≢ ≤≰ ≥≱ ≲≴ ≳≵ ≶≸ ≷≹ ≺⊀ ≻⊁ ≼⋠ ≽⋡ ⊂⊄ ⊃⊅ ⊆⊈ ⊇⊉ "u8 +
        "⊑⋢ ⊒⋣ ⊢⊬ ⊨⊭ ⊩⊮ ⊫⊯ ⊲⋪ ⊳⋫ ⊴⋬ ⊵⋭ ⫝\u2ADC 〈\u2329 〉\u232A うゔ かが きぎ くぐ けげ こご さざ しじ すず せぜ そぞ ただ ちぢ つづ てで とど はばぱ ひびぴ ふぶぷ へべぺ ほぼぽ ゝゞ ウヴ カガ "u8 +
        "キギ クグ ケゲ コゴ サザ シジ スズ セゼ ソゾ タダ チヂ ツヅ テデ トド ハバパ ヒビピ フブプ ヘベペ ホボポ ワヷ ヰヸ ヱヹ ヲヺ ヽヾ 𑂙𑂚 𑂛𑂜 𑂥𑂫 𝅗\U0001D15E "u8 +
        "𝅘\U0001D15F\U0001D160\U0001D161\U0001D162\U0001D163\U0001D164 𝆹\U0001D1BB\U0001D1BD\U0001D1BF 𝆺\U0001D1BC\U0001D1BE\U0001D1C0"u8;

    private static readonly FrozenDictionary<int, int> s_plain = Plain();

    private static FrozenDictionary<int, int> Plain()
    {
        Dictionary<int, int> made = [];
        int letter = -1;
        foreach (Rune character in Encoding.UTF8.GetString(Letters).EnumerateRunes())
        {
            if (character.Value == ' ') letter = -1;
            else if (letter < 0) letter = character.Value;
            else made.Add(character.Value, letter);
        }
        // Ideographs that have a second number for the sake of older encodings: what stands for each from the first one on.
        Add(made, 0xF900, "豈更車賈滑串句龜龜契金喇奈懶癩羅蘿螺裸邏樂洛烙珞落酪駱亂卵欄爛蘭鸞嵐濫藍襤拉臘蠟廊朗浪狼郎來冷勞擄櫓爐盧老蘆虜路露魯鷺碌祿綠菉錄鹿論壟弄籠聾牢磊賂雷壘屢樓淚漏累縷陋勒肋凜凌稜綾菱陵讀拏樂諾丹寧怒率異北"u8 +
            "磻便復不泌數索參塞省葉說殺辰沈拾若掠略亮兩凉梁糧良諒量勵呂女廬旅濾礪閭驪麗黎力曆歷轢年憐戀撚漣煉璉秊練聯輦蓮連鍊列劣咽烈裂說廉念捻殮簾獵令囹寧嶺怜玲瑩羚聆鈴零靈領例禮醴隸惡了僚寮尿料樂燎療蓼遼龍暈阮劉"u8 +
            "杻柳流溜琉留硫紐類六戮陸倫崙淪輪律慄栗率隆利吏履易李梨泥理痢罹裏裡里離匿溺吝燐璘藺隣鱗麟林淋臨立笠粒狀炙識什茶刺切度拓糖宅洞暴輻行降見廓兀嗀"u8);
        Add(made, 0xFA10, "塚"u8);
        Add(made, 0xFA12, "晴"u8);
        Add(made, 0xFA15, "凞猪益礼神祥福靖精羽"u8);
        Add(made, 0xFA20, "蘒"u8);
        Add(made, 0xFA22, "諸"u8);
        Add(made, 0xFA25, "逸都"u8);
        Add(made, 0xFA2A, "飯飼館鶴郞隷侮僧免勉勤卑喝嘆器塀墨層屮悔慨憎懲敏既暑梅海渚漢煮爫琢碑社祉祈祐祖祝禍禎穀突節練縉繁署者臭艹艹著褐視謁謹賓贈辶逸難響頻恵𤋮舘"u8);
        Add(made, 0xFA70, "並况全侀充冀勇勺喝啕喙嗢塚墳奄奔婢嬨廒廙彩徭惘慎愈憎慠懲戴揄搜摒敖晴朗望杖歹殺流滛滋漢瀞煮瞧爵犯猪瑱甆画瘝瘟益盛直睊着磌窱節类絛練缾者荒華蝹襁覆視調諸請謁諾諭謹變贈輸遲醙鉶陼難靖韛響頋頻鬒龜𢡊𢡄𣏕㮝䀘"u8 +
            "䀹𥉉𥳐𧻓齃龎"u8);
        Add(made, 0x2F800, "丽丸乁𠄢你侮侻倂偺備僧像㒞𠘺免兔兤具𠔜㒹內再𠕋冗冤仌冬况𩇟凵刃㓟刻剆割剷㔕勇勉勤勺包匆北卉卑博即卽卿卿卿𠨬灰及叟𠭣叫叱吆咞吸呈周咢哶唐啓啣善善喙喫喳嗂圖嘆圗噑噴切壮城埴堍型堲報墬𡓤売壷夆多夢奢𡚨𡛪姬娛"u8 +
            "娧姘婦㛮㛼嬈嬾嬾𡧈寃寘寧寳𡬘寿将当尢㞁屠屮峀岍𡷤嵃𡷦嵮嵫嵼巡巢㠯巽帨帽幩㡢𢆃㡼庰庳庶廊𪎒廾𢌱𢌱舁弢弢㣇𣊸𦇚形彫㣣徚忍志忹悁㤺㤜悔𢛔惇慈慌慎慌慺憎憲憤憯懞懲懶成戛扝抱拔捐𢬌挽拼捨掃揤𢯱搢揅掩㨮摩摾撝摷㩬"u8 +
            "敏敬𣀊旣書晉㬙暑㬈㫤冒冕最暜肭䏙朗望朡杞杓𣏃㭉柺枅桒梅𣑭梎栟椔㮝楂榣槪檨𣚣櫛㰘次𣢧歔㱎歲殟殺殻𣪍𡴋𣫺汎𣲼沿泍汧洖派海流浩浸涅𣴞洴港湮㴳滋滇𣻑淹潮𣽞𣾎濆瀹瀞瀛㶖灊災灷炭𠔥煅𤉣熜𤎫爨爵牐𤘈犀犕𤜵𤠔獺王㺬玥"u8 +
            "㺸㺸瑇瑜瑱璅瓊㼛甤𤰶甾𤲒異𢆟瘐𤾡𤾸𥁄㿼䀈直𥃳𥃲𥄙𥄳眞真真睊䀹瞋䁆䂖𥐝硎碌磌䃣𥘦祖𥚚𥛅福秫䄯穀穊穏𥥼𥪧𥪧竮䈂𥮫篆築䈧𥲀糒䊠糨糣紀𥾆絣䌁緇縂繅䌴𦈨𦉇䍙𦋙罺𦌾羕翺者𦓚𦔣聠𦖨聰𣍟䏕育脃䐋脾媵𦞧𦞵𣎓𣎜舁舄辞䑫芑"u8 +
            "芋芝劳花芳芽苦𦬼若茝荣莭茣莽菧著荓菊菌菜𦰶𦵫𦳕䔫蓱蓳蔖𧏊蕤𦼬䕝䕡𦾱𧃒䕫虐虜虧虩蚩蚈蜎蛢蝹蜨蝫螆䗗蟡蠁䗹衠衣𧙧裗裞䘵裺㒻𧢮𧥦䚾䛇誠諭變豕𧲨貫賁贛起𧼯𠠄跋趼跰𠣞軔輸𨗒𨗭邔郱鄑𨜮鄛鈸鋗鋘鉼鏹鐕𨯺開䦕閷𨵷䧦雃"u8 +
            "嶲霣𩅅𩈚䩮䩶韠𩐊䪲𩒖頋頋頩𩖶飢䬳餩馧駂駾䯎𩬰鬒鱀鳽䳎䳭鵧𪃎䳸𪄅𪈎𪊑麻䵖黹黾鼅鼏鼖鼻𪘀"u8);
        return made.ToFrozenDictionary();

        static void Add(Dictionary<int, int> made, int first, ReadOnlySpan<byte> ideographs)
        {
            foreach (Rune ideograph in Encoding.UTF8.GetString(ideographs).EnumerateRunes()) made.Add(first++, ideograph.Value);
        }
    }

    /// <summary>The most bytes <paramref name="text"/> has without accents: an ideograph of three may become one of four.</summary>
    public static int Most(ReadOnlySpan<byte> text) => Ascii.IsValid(text) ? text.Length : checked(text.Length + text.Length / 3);

    /// <summary>Writes <paramref name="text"/> without accents to the start of <paramref name="to"/>: the bytes written. Bytes that are no UTF-8 stay.</summary>
    public static int Strip(ReadOnlySpan<byte> text, Span<byte> to)
    {
        int written = 0, last = -1, lastAt = 0; // the character written last, and where
        while (!text.IsEmpty)
        {
            int plain = text.IndexOfAnyExceptInRange((byte)0, (byte)0x7F);
            if (plain != 0)
            {
                ReadOnlySpan<byte> run = plain < 0 ? text : text[..plain];
                run.CopyTo(to[written..]);
                written += run.Length;
                text = text[run.Length..];
                last = -1;
                continue;
            }
            if (Rune.DecodeFromUtf8(text, out Rune character, out int read) != OperationStatus.Done)
            {
                to[written++] = text[0];
                text = text[1..];
                last = -1;
                continue;
            }
            int code = character.Value;
            if (!IsPlain(code))
            {
                if (IsMark(code))
                {
                    text = text[read..];
                    continue;
                }
                code = s_plain.GetValueOrDefault(code, code);
                if (Composed(last, code) is >= 0 and var syllable) (code, written) = (syllable, lastAt);
            }
            lastAt = written;
            last = code;
            if (code == character.Value) text[..read].CopyTo(to[written..]);
            written += code == character.Value ? read : new Rune(code).EncodeToUtf8(to[written..]);
            text = text[read..];
        }
        return written;
    }

    // The ideographs in use and the syllables of Hangul, of which there are many: neither marks nor taken apart.
    private static bool IsPlain(int code) => code is >= 0x4E00 and < 0xA000 or >= Syllables and < 0xD7A4;

    private static bool IsMark(int code) => CharUnicodeInfo.GetUnicodeCategory(code) is UnicodeCategory.NonSpacingMark or UnicodeCategory.SpacingCombiningMark or UnicodeCategory.EnclosingMark;

    private static int Composed(int before, int code)
    {
        if (before is >= Firsts and < Firsts + FirstCount && code is >= Vowels and < Vowels + VowelCount) return Syllables + ((before - Firsts) * VowelCount + code - Vowels) * LastCount;
        bool isOpen = before is >= Syllables and < 0xD7A4 && (before - Syllables) % LastCount == 0;
        return isOpen && code is > Lasts and < Lasts + LastCount ? before + code - Lasts : -1;
    }
}

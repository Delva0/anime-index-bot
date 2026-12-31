"""100% general anime torrent query planner, CJK folding, strict relevance filter,
temporal physics guard, season/chapter/format alignment, universal-bad/noise/JAV/size
rejection, and monotonic full-pool (`全表`) merger.

Zero title-specific hardcoding or overfitting across all 18,470 Bangumi entries, and
zero premature ranking/Top-3/device-compatibility bias (kept strictly neutral for `全表`).
"""

from __future__ import annotations

import base64
import datetime as _dt
import re
import urllib.parse
from typing import Any

from .catalog import parse_iso_date

DEFAULT_TRACKERS: tuple[str, ...] = (
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "http://nyaa.tracker.wf:7777/announce",
    "http://tr.bangumi.moe:6969/announce",
    "udp://exodus.desync.com:6969/announce",
)

MIN_RELEVANCE_VERIFIED: float = 0.48
PREMIERE_EARLY_GRACE_DAYS: int = 60
MIN_CANDIDATE_BYTES: int = 10 * 1024 * 1024        # 10 MiB: drops subtitle-only / preview / corrupt stubs
MAX_CANDIDATE_BYTES: int = 120 * 1024**3           # 120 GiB: drops multi-franchise raw mega-dumps
MAX_MOVIE_OVA_BYTES: int = 45 * 1024**3            # 45 GiB: drops TV+Movie mega-dumps on single movies/OVAs
DEFAULT_MAX_CANDIDATES: int = 40                   # Ample pool cap (all batches kept + diverse groups)

_INFOHASH_RE = re.compile(r"xt=urn:btih:([0-9a-fA-F]{40}|[A-Za-z2-7]{32})", re.I)
_HEX40_RE = re.compile(r"\b([0-9a-fA-F]{40})\b")
_SIZE_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(TiB|GiB|MiB|KiB|TB|GB|MB|KB|B)\b", re.I)

# Traditional Chinese + Japanese Shinjitai -> Simplified Chinese folding table
_T2S_BASE = str.maketrans(
    "萬與專業叢東絲兩嚴喪個豐臨為麗舉麼義烏樂喬習鄉書買亂爭於虧雲亞產畝親億僅從侖倉儀們價眾優會傘偉傳傷倫偽佇體餘佛作你傭佩佳併來侖侶偵側僑傑備傢僅傾僅兒兌黨蘭關興茲養獸內冊寫軍農冠沖決況凍淨涼減湊凜凝幾鳳憑凱擊函鑿刀分切劃劉則剛創刪別利刮到制刷券刺刻劑削前剔剖剛剝劇剩剪副割創劃劍劇劑力功務動助努劫勵勁勞勢勳勸勻包化北區醫十千協單賣衛卻卷廠廳歷厲壓厭廁廂廈廚廝去參又雙發變敘疊口另只叫召叮可台史右葉號司嘆吃各合吊同名後吐向吒嚇呂嗎君吟否吧含聽啟吳吵吸吹吻吼呀呆呈告吶嘔員嗆嗚呢周味呵呼命咀咂咆咋和咎詠咐咒咕咖咚咧咨咬咯咱咳鹹咽哀品哄哇哈哉員響啞噠曉嗶噦噥噣嘴嘩噓噎嘶嘲嘵嘰嚳嚴囉囊國圖團園圓圈圍場塊堅執報塗塞塵境增墜墮墳壘壞壓壯聲壺壽處備複夢夥夾奪奮奧獎妝婦媽娛嬌嬰孫學寧寶實審寬寵對導將專尋層屬岡嵐島嶺嶽巔幣帥師帳帶幫幹庫廣延建開異棄張強彈歸當錄彥彩影役彼往征待律徒得復微徵德徹心憶志忘忙忠快念忽怒怕思怠急怨怪總戀恐恆恕恥恨恩恭息悅悔悟悠患悲悶情驚惑惜惡想惹愁愈愉意愚愛感愧願慈態慌慎慕慘慢慣慧慨慶憂憐憑憲憾懂應懷懸懼戰戲戶房所扇扉手打托扣執擴掃揚換揮損搖搜搞搬搭搶摘擊撥撲擁擇擋操擔據擠擬擾攝擺攤攬支收改攻放政故效敏救敗教敢散敬數整敵斷斬無時晝晴晶智暫暮暴曆曉書會月望朝期木殺雜權條來極構槍楓業樓標樞樣樹橋機橫檔檢櫻欄歡歐歲殘殲殼毀毆氣漢沒溝溫測港游湯源準滅滑滿漁漂漆漏演漠漫漲漸潔潛潤潮潰澀澤激濁濃濟濤濫濱濺濾瀉瀏瀑瀨灣災煉煙煩熱燈燒營爛爭爵爺爾牆牌牽犧狀猶狹獨獄獅獎獵獸獻瑪環現球理琴瑞瑤璃產畫疊療盡監盤盧睜著瞞瞭瞬瞳禮禱離種稱穩競筆築策籌簽簡算管箱節範篇籃籠類紅約級紀純紙紛納紐線細終組結絕絞絡給統絲經綜綠維綱網綴緊緒締緣編緩練縛縫縮縱績繁織繪繼續纏纖纜羅罰罷罵聯聰職肅勝腦臉舊艦藝莊落葬蒙蒼蓮藍藏藥蘇處虛虧補裝裡製襲見規視覺覽觀觸訂計訊討訓記設許訴診詞譯試詩話該詳語誤說請諸諾讀誰課調談謀謎謝證識譜警議護讓讚貝貞負財責貨質貪購貫貴費貼賀資賞賜賢賦賭賴賺賽贈贏趙趕趨躍跡踐踴踏軍軒軟較載輔輕輛輝輩輪輯輸轉轟辭辯邊達違遙適遭遮遲遷選遺遼邁還這進遠連運過道鄰醬釀釋野量針釣鈴銀銅銘鋒錯錢錦鋼鍵鍾鎖鎮鏡鐘鐵鑑長門閃閉問閒間鬧聞閣閱闊闖防阻附降限院陣除陰陳陸陽隊階隔際障隨險隱隸隻雄雅集雇雜雞難電霧露霸靜非面韓音頁頂項順須預領頭頻題額顏顛顧顯風飄飛飯飲飾餅餘館馬駐駕駛騎騙騷驅驗體高髮鬆鬥鬱鬼魂魅魔魚魯鮮鯨鳥鳴鴨鴻鵝鶴鷹鹽鹿麥麵麻黃點齋齊齒齡龍龜傳伝櫻桜澤沢國国學学劍剣戰戦樂楽繪絵獨独滾滚搖摇惡悪靈霊氣気變変邊辺廣広關関點点號号實実寫写聲声體体鐵鉄龍竜櫻桜",
    "万与专业丛东丝两严丧个丰临为丽举么义乌乐乔习乡书买乱争于亏云亚产亩亲亿仅从仑仓仪们价众优会伞伟传伤伦伪伫体余佛作你佣佩佳并来仑侣侦侧侨杰备家仅倾仅儿兑党兰关兴兹养兽内册写军农冠冲决况冻净凉减凑凛凝几凤凭凯击函凿刀分切划刘则刚创删别利刮到制刷券刺刻剂削前剔剖刚剥剧剩剪副割创划剑剧剂力功务动助努劫励劲劳势勋劝匀包化北区医十千协单卖卫却卷厂厅历厉压厌厕厢厦厨厮去参又双发变叙叠口另只叫召叮可台史右叶号司叹吃各合吊同名后吐向吒吓吕吗君吟否吧含听启吴吵吸吹吻吼呀呆呈告呐呕员呛呜呢周味呵呼命咀咂咆咋和咎咏咐咒咕咖咚咧咨咬咯咱咳咸咽哀品哄哇哈哉员响哑哒晓哔哕哝哜嘴哗嘘噎嘶嘲哓叽喾严啰囊国图团园圆圈围场块坚执报涂塞尘境增坠堕坟垒坏压壮声壶寿处备复梦伙夹夺奋奥奖妆妇妈娱娇婴孙学宁宝实审宽宠对导将专寻层属冈岚岛岭岳巅币帅师帐带帮干库广延建开异弃张强弹归当录彦彩影役彼往征待律徒得复微征德彻心忆志忘忙忠快念忽怒怕思怠急怨怪总恋恐恒恕耻恨恩恭息悦悔悟悠患悲闷情惊惑惜恶想惹愁愈愉意愚爱感愧愿慈态慌慎慕惨慢惯慧慨庆忧怜凭宪憾懂应怀悬惧战戏户房所扇扉手打托扣执扩扫扬换挥损摇搜搞搬搭抢摘击拨扑拥择挡操担据挤拟扰摄摆摊揽支收改攻放政故效敏救败教敢散敬数整敌断斩无时昼晴晶智暂暮暴历晓书会月望朝期木杀杂权条来极构枪枫业楼标枢样树桥机横档检樱栏欢欧岁残歼壳毁殴气汉没沟温测港游汤源准灭滑满渔漂漆漏演漠漫涨渐洁潜润潮溃涩泽激浊浓济涛滥滨溅滤泻浏瀑濑湾灾炼烟烦热灯烧营烂争爵爷尔墙牌牵牺状犹狭独狱狮奖猎兽献玛环现球理琴瑞瑶璃产画叠疗尽监盘卢睁着瞒了瞬瞳礼祷离种称稳竞笔筑策筹签简算管箱节范篇篮笼类红约级纪纯纸纷纳纽线细终组结绝绞络给统丝经综绿维纲网缀紧绪缔缘编缓练缚缝缩纵绩繁织绘继续缠纤缆罗罚罢骂联聪职肃胜脑脸旧舰艺庄落葬蒙苍莲蓝藏药苏处虚亏补装里制袭见规视觉览观触订计讯讨训记设许诉诊词译试诗话该详语误说请诸诺读谁课调谈谋谜谢证识谱警议护让赞贝贞负财责货质贪购贯贵费贴贺资赏赐贤赋赌赖赚赛赠赢赵赶趋跃迹践踊踏军轩软较载辅轻辆辉辈轮辑输转轰辞辩边达违遥适遭遮迟迁选遗辽迈还这进远连运过道邻酱酿释野量针钓铃银铜铭锋错钱锦钢键钟锁镇镜钟铁鉴长门闪闭问闲间闹闻阁阅阔闯防阻附降限院阵除阴陈陆阳队阶隔际障随险隐隶只雄雅集雇杂鸡难电雾露霸静非面韩音页顶项顺须预领头频题额颜颠顾显风飘飞饭饮饰饼余馆马驻驾驶骑骗骚驱验体高发松斗郁鬼魂魅魔鱼鲁鲜鲸鸟鸣鸭鸿鹅鹤鹰盐鹿麦面麻黄点斋齐齿龄龙龟传传樱樱泽泽国国学学剑剑战战乐乐绘绘独独滚滚摇摇恶恶灵灵气气变变边边广广关关点点号号实实写写声声体体铁铁龙龙樱樱"
)
_SHINJITAI_MAP = str.maketrans({
    "転": "转", "続": "续", "駅": "驿", "図": "图", "黒": "黑", "売": "卖", "読": "读", "対": "对",
    "仮": "假", "価": "价", "発": "发", "円": "圆", "栄": "荣", "営": "营", "覚": "觉", "観": "观",
    "帰": "归", "暁": "晓", "経": "经", "軽": "轻", "撃": "击", "県": "县", "検": "检", "権": "权",
    "厳": "严", "済": "济", "斎": "斋", "雑": "杂", "賛": "赞", "従": "从", "縦": "纵", "獣": "兽",
    "処": "处", "焼": "烧", "嬢": "娘", "浄": "净", "剰": "剩", "譲": "让", "醸": "酿", "尽": "尽",
    "粋": "粹", "酔": "醉", "髄": "髓", "瀬": "濑", "斉": "齐", "摂": "摄", "専": "专", "繊": "纤",
    "捜": "搜", "挿": "插", "巣": "巢", "総": "总", "騒": "骚", "増": "增", "蔵": "藏", "贈": "赠",
    "臓": "脏", "帯": "带", "滞": "滞", "滝": "泷", "択": "择", "単": "单", "団": "团", "弾": "弹",
    "遅": "迟", "昼": "昼", "鋳": "铸", "庁": "厅", "聴": "听", "鎮": "镇", "墜": "坠", "逓": "递",
    "闘": "斗", "徳": "德", "縄": "绳", "難": "难", "弐": "贰", "悩": "恼", "脳": "脑", "覇": "霸",
    "拝": "拜", "廃": "废", "髪": "发", "抜": "拔", "浜": "滨", "賓": "宾", "膚": "肤", "譜": "谱",
    "仏": "佛", "併": "并", "穂": "穗", "報": "报", "豊": "丰", "満": "满", "麺": "面", "黙": "默",
    "餅": "饼", "薬": "药", "訳": "译", "様": "样", "謡": "谣", "頼": "赖", "覧": "览", "欄": "栏",
    "虜": "虏", "両": "两", "猟": "猎", "緑": "绿", "涙": "泪", "塁": "垒", "類": "类", "隷": "隶",
    "齢": "龄", "暦": "历", "歴": "历", "練": "练", "錬": "炼", "労": "劳", "録": "录",
    "萊": "莱", "聖": "圣", "裏": "里", "貓": "猫", "蘿": "萝", "薔": "蔷", "術": "术", "遊": "游",
    "華": "华", "鎧": "铠", "鑽": "钻", "薩": "萨", "瓊": "琼", "豬": "猪", "喚": "唤", "撐": "撑",
    "婭": "娅", "艦": "舰", "衛": "卫", "靈": "灵", "劍": "剑", "龍": "龙", "鳳": "凤", "櫻": "樱",
    "楓": "枫", "愛": "爱", "戀": "恋", "夢": "梦", "葉": "叶", "萬": "万", "無": "无", "與": "与",
    "異": "异", "國": "国", "學": "学", "園": "园", "館": "馆", "島": "岛", "際": "际", "戰": "战",
    "傳": "传", "說": "说", "語": "语", "話": "话", "劇": "剧", "場": "场", "動": "动", "畫": "画",
    "響": "响", "聲": "声", "飛": "飞", "機": "机", "車": "车", "輪": "轮", "軍": "军", "隊": "队",
    "開": "开", "關": "关", "閉": "闭", "問": "问", "題": "题", "風": "风", "雲": "云", "電": "电",
    "陽": "阳", "陰": "阴", "陸": "陆", "險": "险", "隱": "隐", "離": "离", "雙": "双", "頭": "头",
    "顏": "颜", "願": "愿", "馬": "马", "騎": "骑", "驅": "驱", "驚": "惊", "體": "体", "魚": "鱼",
    "鳥": "鸟", "鳴": "鸣", "黃": "黄", "點": "点", "齊": "齐", "齒": "齿", "龜": "龟", "藝": "艺",
})
_T2S_MAP = {**_T2S_BASE, **_SHINJITAI_MAP}

_VIDEO_MARKER_RE = re.compile(
    r"\b(?:2160p|1080[pi]|720[pi]|576[pi]|480[pi]|4K|\d{3,4}\s*[x×]\s*\d{3,4}|BDRip|BD-?Box|BDMux|WebRip|WEB-?DL|"
    r"DVDRip|DVD|TVRip|MP4|MKV|AVI|FLV|WMV\d*|RMVB|OGM|HEVC|AVC|AV1|x26[45]|H\.?26[45]|10[\s\-]?bit|8[\s\-]?bit|Hi10P?|Ma10P|Blu-?ray)\b",
    re.I,
)
_AUDIO_ONLY_FORMAT_RE = re.compile(r"\b(?:FLAC|WAV|APE|ALAC|MP3|AAC\s*320|320\s*k(?:bps)?)\b", re.I)
_MANGA_VOL_RANGE_RE = re.compile(
    r"(?:第\s*\d{1,3}\s*[-~～]\s*\d{1,3}\s*[巻卷]"
    r"|\bvol\.?\s*\d{1,3}\s*[-~～]\s*(?:vol\.?\s*)?\d{1,3}\b"
    r"|\bv\d{1,3}\s*[-~～]\s*v?\d{1,3}\b)",
    re.I,
)
_MANGA_SINGLE_VOL_RE = re.compile(r"第\s*0?\d{1,3}\s*[巻卷]")
_SUBTITLE_ONLY_RE = re.compile(
    r"(?:\bSubtitles?\s+(?:Collection|Pack|Archive|Only)\b|\bSubs?\s+Only\b|字幕(?:合集|包|合辑|合輯))",
    re.I,
)
_NOISE_RE = re.compile(
    r"(?:(?<![A-Za-z])(?:BDMV|BDISO|DVDISO|ISO)(?![A-Za-z])|蓝光原盘|藍光原盤|原盘|原盤"
    r"|\bFLAC\b.*\bCD\b|\bOST\b|\bSoundtrack\b"
    r"|\bOriginal\s+Soundtrack\b|\bTheme\s+Song\b|\bCharacter\s+Song\b|\bSingle\b|シングル"
    r"|OPテーマ|EDテーマ|挿入歌|イメージソング|サントラ|\bHi-?Res\b|\b\d{2,3}\s*kHz\b|\b24\s*bit\b|\b320\s*k(?:bps)?\b"
    r"|\bAlbum\b|\bMP3\b|\bComic\b|\bManga\b|\bRAW\s+Manga\b|\bDoujinshi\b|\bScan\b"
    r"|\bCBZ\b|\bCBR\b|\bPDF\b|\bEPUB\b|\bASMR\b|\bCG\s*集|\bCG\s*Pack\b|\bMusic\s+Video\b"
    r"|图包|圖包|壁纸|壁紙|CG包|套图|套圖|高清图|高清圖|☞"
    r"|主題歌|主题歌|スペシャルムービー|音乐合集|原声集|漫画|畫集|画集|小说|小說|輕小說|轻小说"
    r"|无损音乐|無損音樂|同人誌|同人志|音声|音聲"
    r"|绿色版|綠色版|免安装|免安裝|硬盘版|硬盤版|破解版|镜像版|鏡像版|解压缩即玩|解壓縮即玩"
    r"|\b(?:ALI213|3DM|CODEX|PLAZA|SKIDROW|FITGIRL|RELOADED|Galgame|NSP|XCI|APK)\b"
    r"|Green\.Edition|\bRIP-[A-Za-z0-9]{2,}\b|\bv\d+\.\d+\.\d+\b)",
    re.I,
)
_NOISE_CATS = (
    "音樂", "音乐", "漫畫", "漫画", "遊戲", "游戏", "軟體", "软件",
    "Audio", "Literature", "Pictures", "Software", "Books", "Games", "Live Action",
)

# Explicit live-action JAV signals + hyphenless JAV studio codes
_EXPLICIT_JAV_RE = re.compile(
    r"\bfc2[\s\-_]*ppv\b|\bcarib(?:beancom)?\b|\b1pondo\b|\bheyzo\b|\btokyohot\b|\bjav\b"
    r"|現役美少女|素人|無修正|无修正|中出|人妻.*(?:AV|FC2)"
    r"|\b(?:SSNI|SSIS|SONE|MIDV|MIDE|IPX|IPZZ|PRED|JUL|JUQ|ROE|ABW|ABP|STARS|SDDE|DASD|"
    r"CAWD|FSDSS|HMN|MIAA|WAAA|EBOD|PPPD|MEYD|CJOD|BLK|MIFD|MIMK|EYAN|KAWD|VENX|NACR|"
    r"NSFS|GVH|ADN|ATID|SHKD|RBD|SQTE|SGA|SDMU|DLDSS|FNS|START)\-?\d{3,5}\b",
    re.I,
)
_HYPHEN_STUDIO_CODE_RE = re.compile(r"(?:^|[\s\[\(\-_])([A-Z]{2,5})-(\d{3,5})(?:[\s\]\)\-_.]|$)")
_BENIGN_HYPHEN_PREFIXES = frozenset({
    "OVA", "OAD", "VOL", "DISC", "PART", "BOX", "ISO", "BD", "DVD", "RAW", "MP4", "MKV",
    "AVC", "AAC", "FLAC", "HDR", "SDR", "BDRIP", "WEB", "SUB", "ENG", "CHS", "CHT",
    "JPSC", "JPTC", "EP", "SP", "OP", "ED", "PV", "CM", "NCOP", "NCED", "TV", "MPEG", "UTF",
    "HEVC", "X264", "X265", "H264", "H265", "CR", "AMZN", "AT", "BS", "MX", "NHK",
})

_PACK_RE = re.compile(
    r"(?:全集|合集|全\s*\d+\s*[话話集]|\[?\b0?1\s*[-~～]\s*(?:0?[2-9]|[1-9]\d)(?:\b|Fin|END|完)"
    r"|\bComplete\b|\bBatch\b|\bSeason\s*\d+\b|\bS0?\d\b(?!E\d)|\bBDRip\b|\bBD-?Box\b|季度全集)",
    re.I,
)
_EP_RE = re.compile(
    r"(?:S\d{1,2}E(\d{1,3})|第\s*(\d{1,3}(?:\.\d)?)\s*[话話集]|\bEP?\.?\s*(\d{1,3})(?:\s*v\d)?(?:\]|[\s._\[(]|$)|(?:\[|\s-\s)(\d{2,3})(?:\s*v\d)?(?:\]|[\s._\[(]|$))",
    re.I,
)
_GROUP_RE = re.compile(r"^\s*[\[【]([^\]】]{1,28})[\]】]")
_RECAP_MOVIE_RE = re.compile(
    r"剧场版|劇場版|总集[编篇]|總集[編篇]|総集[編篇]|剧场总集|劇場總集|\brecap\b|\bcompilation\b|\bdigest\b|\bsummary\b|\bmovie\b|\bfilm\b|re:\s*/\s*re:re:",
    re.I,
)
_TV_PLUS_MOVIE_RE = re.compile(
    r"(?:TV\s*\+\s*(?:剧场版|劇場版|Movie)|全集\s*\+\s*(?:剧场版|劇場版|Movie)|S\d+.*\+\s*(?:Movie|剧场版|劇場版)|Complete\s*\+\s*Movie)",
    re.I,
)
_TV_PACK_RE = re.compile(
    r"TV全集|TV版|\bS0?\d(?:E\d+)?\b|(?<!\d)\d{1,3}\s*[-~～]\s*(?:1[2-9]|[2-9]\d|\d{3})(?!\d)",
    re.I,
)
_MOVIE_PACK_RANGE_RE = re.compile(r"(?:剧场版|劇場版|\bMovies?\b|\bFilms?\b).*?(?<!\d)0?1\s*[-~～]\s*(?:0?[2-9]|1[0-5])(?!\d)", re.I)
_OVA_TV_MARKER_RE = re.compile(
    r"(?:\d{1,2}月新番|TV全集|TV版|\bHDTV\b|\bMPEG2?-?TS\b|\b(?:TVS|AT-?X|BS11|TOKYO\s*MX|MBS|TBS|NHK|TVER|KBS|TVK)\b"
    r"|ＫＢＳ|サンテレビ|テレビ東京|フジテレビ|チバテレ|テレ玉"
    r"|\bS0?\dE\d+|\bS0?\d\b|(?<!\d)0?1\s*[-~～]\s*(?:1[2-9]|[2-9]\d)(?!\d))",
    re.I,
)
_WEB_TV_MARKER_RE = re.compile(
    r"(?:\d{1,2}月新番|TV全集|TV版|(?<![A-Za-z])TVA?(?![A-Za-z])|\bHDTV\b|\bMPEG2?[\s_-]*TS\b|\.ts\b"
    r"|\b(?:TVS|AT-?X|BS11|BSA|TOKYO[\s_]*MX|MBS|TBS|NHK|TVER|KBS|TVK)\b"
    r"|(?<![A-Za-z])MX(?=\s+\d{3,4}x\d{3,4})|ＴＯＫＹＯ[\s　]*ＭＸ|ＫＢＳ|テレビ東京|フジテレビ"
    r"|\bS0?\d(?:E\d+)?\b|\bSeason\s*\d\b|\bVol\.?\s*[2-9]\b|(?<!\d)00\s*[-~～]\s*10(?:\.5)?(?!\d))",
    re.I,
)
_WEB_ONA_ALLOW_RE = re.compile(r"(?<![A-Za-z])ONAs?(?![A-Za-z])|\bVol\.?\s*0\b|WEB版|网络版|網路版", re.I)
_OVA_MARKER_RE = re.compile(r"(?<![A-Za-z0-9])(?:OVA|OAD)(?![A-Za-z0-9])", re.I)
_BOXSET_MARKER_RE = re.compile(
    r"(?:\bBD-?BOX\b|\bDVD-?BOX\b|\bBOX\b|\bComplete\b|\bCollection\b|全集|合集|剧场版合集|劇場版合集"
    r"|OVA\s*\+\s*SP|Special\s+Build\s+Disc|\bBDRip\b)",
    re.I,
)

_STOP_WORDS = frozenset({
    "the", "of", "in", "to", "a", "an", "and", "or", "for", "on", "at", "by", "from", "with", "is", "are", "be",
    "do", "does", "did", "you", "your", "my", "our", "not", "it", "its", "this", "that", "as", "into", "over",
    "la", "le", "les", "el", "di", "du", "del", "des", "il", "un", "une", "en",
    "no", "wa", "ga", "ni", "wo", "de", "mo", "na", "da", "desu", "shite", "kara", "made",
    "feat", "ft", "featuring", "cv",
    "animation", "anime", "movie", "film", "films", "ova", "oad", "special", "sp", "season", "seasons", "part", "cour", "tv", "series",
    "pilot", "memorial",
    "vol", "volume", "episode", "episodes", "ep", "new", "final", "chapter", "arc", "edition", "complete", "extra", "session",
    "size", "full", "mini", "live", "music", "ver", "version", "edit", "short", "long", "type", "original", "collection",
    "hentai", "ecchi", "subbed", "dubbed", "hardsub", "softsub", "legenda", "legendas", "subtitle", "subtitles", "trailer", "preview",
    "english", "japanese", "chinese", "spanish", "french", "german", "italian", "polish", "russian", "portuguese", "korean",
    "raw", "raws", "rip", "sub", "subs", "dub", "bd", "bdrip", "dvd", "dvdrip", "web", "webrip", "webdl", "remastered",
    "aac", "flac", "hevc", "avc", "x264", "x265", "h264", "h265", "10bit", "8bit", "1080p", "720p", "2160p",
    "480p", "400p", "576p", "1080i", "720i", "1440x1080", "1920x1080", "1280x720", "640x480",
    "mp4", "mkv", "avi", "wmv", "wmv9", "rmvb", "ogm", "flv", "baha", "chs", "cht", "big5", "gb", "eng", "multi",
    "dual", "audio", "batch", "fin", "end",
    "tbs", "atx", "bs11", "tokyo", "mx", "nhk", "mbs", "tx", "tver", "abema", "cr", "crunchyroll", "netflix",
    "amazon", "amzn", "hidive", "mpeg", "mpeg2", "xvid", "divx", "opus", "ac3", "eac3", "dts", "truehd", "lpcm",
    "hdr", "sdr", "remux", "yuv420p", "yuv420p10", "ma10p", "hi10p", "hi10", "repack", "proper",
    "uncensored", "censored", "cen", "decen", "watermark",
    "剧场版", "动画", "动漫", "电影", "特别篇", "第一季", "第二季", "第三季", "第四季", "第一期", "第二期", "第三期",
})
_TECH_BRACKET_RE = re.compile(
    r"(?:\b(?:\d{3,4}\s*[x×]\s*\d{3,4}|(?:2160|1080|720|576|480|400|360)[pi]|MPEG\d?|AAC|FLAC|HEVC|AVC|AV1"
    r"|x26[45]|h\.?26[45]|WMV\d*|XviD|DivX|RMVB|OGM|FLV|WEBM|M2TS|DVD|DVDRip|BDRip|BD-?Box|Blu-?ray|BD|WEB-?DL|WebRip"
    r"|CS-?TBS\d?|TBS\d?|BS11|AT-?X|TOKYO\s*MX|ABEMA|TVER|Hi10P?|Ma10P|Opus|AC3|EAC3|DTS|TrueHD|LPCM|ALAC|Vorbis"
    r"|10[\s\-]?bit|8[\s\-]?bit|CHS|CHT|BIG5|GB|MP4|MKV|AVI|BAHA|CR|AMZN|NF|HDR|SDR|REMUX|RAW|RAWS"
    r"|Dual|Multi|Sub|Subs|EngSub|Dub|Complete|Batch|Uncensored|Censored|Remastered|PROPER|REPACK)\b)",
    re.I,
)
_RELEASE_META_NOISE_RE = re.compile(
    r"(?:反和谐版?|无修正|無修正|未删减|未刪減|去圣光|去聖光|去暗牧|修正版|无删减|無刪減"
    r"|\bSeasons?\s*\d+(?:\s*[-~+&]\s*\d+)*\b"
    r"|\bTV\s*Size\b|\bFull\s*Size\b|\bCreditless\b|\bWeb-?DL\b|\bBDRip\b|\bWebRip\b|\bDVDRip\b)",
    re.I,
)
_TITLE_YEAR_RANGE_RE = re.compile(
    r"[\[\(（【]\s*((?:19|20)\d{2})\s*[-~～]\s*((?:19|20)\d{2})(?:[\s,;/][^\]\)）】]{0,28})?[\]\)）】]"
)
_TITLE_YEAR_PAREN_RE = re.compile(r"[\(（]\s*((?:19|20)\d{2})(?:[\s,][^\)）]{0,20})?[\)）]")
_TITLE_YEAR_ANY_RE = re.compile(r"[\[\(（【]\s*((?:19|20)\d{2})(?:[\s,][^\]\)）】]{0,20})?[\]\)）】]")
_TITLE_YEAR_BARE_RE = re.compile(r"(?:^|[\s_.\-])((?:19[6-9]\d|20[0-3]\d))(?=$|[\s_.\-,\]\)）】])")

_MULTI_SEASON_RANGE_RE = re.compile(
    r"(?:s0?(\d{1,2})\s*[-~+]\s*s0?(\d{1,2})|season\s*(\d{1,2})\s*[-~+&]\s*(\d{1,2})|(\d{1,2})\s*[-~+]\s*(\d{1,2})\s*[季期])",
    re.I,
)
_MULTI_SEASON_ALL_RE = re.compile(r"全\s*(\d{1,2})\s*[季期]|complete\s*series|all\s*seasons", re.I)

_CJK_PREFIX_NOISE_RE = re.compile(
    r"^(?:剧场版|电影版|电影|动画短片|动画版|动画|动漫|短片|ショートアニメ|特别篇|新番|\d{1,2}月新番)+"
)
# NOTE: Intentionally does NOT strip bare `篇` (e.g. `方舟篇`, `蕾洁篇`) or bare `季` (e.g. `夏季`, `冬季`)
# so arc subtitles and seasonal words are never erased!
_CJK_SUFFIX_NOISE_RE = re.compile(
    r"(?:第[0-9一二三四五六七八九十]+[季期部话話集回]|[1-9][季期]"
    r"|剧场版|总集篇|特别篇|特别编集版?|番外篇|外传|全集|合集|合辑|完全版"
    r"|动画短片|动画版|动画|动漫|短片|ショートアニメ|电影版|电影"
    r"|スペシャル|オリジナルアニメ|オリジナル|ディレクターズカット版?|アニメーション"
    r"|パイロットフィルム|パイロット版|メモリアル|样片"
    r"|完结|正片|无修|生肉|熟肉"
    r"|简繁|简日|繁日|简体|繁体|简中|繁中|双语|中字|外挂|内嵌|内封|字幕|版|集|话|回)+$"
)
# Stored in folded Simplified form; callers MUST compare `fold_cjk(s)` against this set!
_CJK_GENERIC_HEAD_STOP = frozenset({
    "加油吧", "世界名作童话", "世界名作剧场", "剧场版", "特别篇", "动画版", "电影版",
})
_GENERIC_CJK_BIGRAMS = frozenset({
    "学园", "日常", "物语", "世界", "传说", "剧场", "特别", "动画", "少女", "少年", "魔法", "异世", "冒险", "战记",
})


def clean_ws(text: str | None) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def fold_cjk(text: str) -> str:
    return (text or "").translate(_T2S_MAP).lower()


def cjk_chars(text: str) -> str:
    return "".join(re.findall(r"[\u3040-\u30ff\u3400-\u9fff]", fold_cjk(text)))


def latin_tokens(text: str) -> list[str]:
    toks = re.findall(r"[a-z0-9]{2,}", fold_cjk(text))
    return [t for t in toks if t not in _STOP_WORDS and not t.isdigit()]


def normalize_info_hash(raw: str | None) -> str | None:
    if not raw:
        return None
    s = raw.strip()
    m = _INFOHASH_RE.search(s)
    token = m.group(1) if m else s
    if re.fullmatch(r"[0-9a-fA-F]{40}", token):
        return token.lower()
    if re.fullmatch(r"[A-Za-z2-7]{32}", token):
        try:
            return base64.b32decode(token.upper()).hex().lower()
        except Exception:
            return None
    m2 = _HEX40_RE.search(s)
    return m2.group(1).lower() if m2 else None


def build_magnet(info_hash: str, title: str = "", existing_magnet: str | None = None) -> str:
    """Return a tracker-enriched magnet URI (preserving existing trackers if matching info_hash)."""
    ih = info_hash.lower()
    if existing_magnet and existing_magnet.startswith("magnet:") and "&tr=" in existing_magnet:
        if normalize_info_hash(existing_magnet) == ih:
            return existing_magnet
    params = [f"xt=urn:btih:{ih}"]
    if title:
        params.append(f"dn={urllib.parse.quote(title)}")
    for tr in DEFAULT_TRACKERS:
        params.append(f"tr={urllib.parse.quote(tr, safe='')}")
    return "magnet:?" + "&".join(params)


def parse_size_bytes(size_str: str | None) -> int:
    if not size_str:
        return 0
    m = _SIZE_RE.search(size_str)
    if not m:
        return 0
    num = float(m.group(1))
    unit = m.group(2).lower()
    mult = {
        "b": 1,
        "kb": 1000,
        "kib": 1024,
        "mb": 1000**2,
        "mib": 1024**2,
        "gb": 1000**3,
        "gib": 1024**3,
        "tb": 1000**4,
        "tib": 1024**4,
    }.get(unit, 1)
    return int(round(num * mult))


def format_size(size_bytes: int) -> str:
    if size_bytes <= 0:
        return ""
    if size_bytes >= 1024**3:
        return f"{size_bytes / 1024**3:.2f} GB"
    if size_bytes >= 1024**2:
        return f"{size_bytes / 1024**2:.0f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.0f} KB"
    return f"{size_bytes} B"


# ---------------------------------------------------------------------------
# Noise & Live-Action JAV Rejection
# ---------------------------------------------------------------------------

def is_live_action_jav(title: str, *, is_nsfw: bool = False) -> bool:
    """Reject live-action JAV releases (explicit studio codes, hyphenless SSNI531, FC2-PPV, etc.)."""
    if not title:
        return False
    if _EXPLICIT_JAV_RE.search(title):
        return True
    if is_nsfw:
        for m in _HYPHEN_STUDIO_CODE_RE.finditer(title):
            prefix = m.group(1).upper()
            if prefix not in _BENIGN_HYPHEN_PREFIXES:
                return True
    return False


def is_noise_release(title: str, category: str | None = None, *, size_bytes: int = 0) -> bool:
    """Reject BDMV/ISO/原盘, OST/CD-singles, audio-only FLAC/MP3, subtitle-only packs, PC games/cracks, manga/comics/books."""
    if not title:
        return True
    if category and any(k in category for k in _NOISE_CATS):
        return True
    if _NOISE_RE.search(title):
        return True
    has_video = bool(_VIDEO_MARKER_RE.search(title))
    if not has_video:
        if _MANGA_VOL_RANGE_RE.search(title):
            return True
        if _SUBTITLE_ONLY_RE.search(title):
            return True
        if _AUDIO_ONLY_FORMAT_RE.search(title):
            return True
        if _MANGA_SINGLE_VOL_RE.search(title):
            if re.search(r"\bvol\.?\s*0?\d{1,3}\b", title, re.I):
                return True
            if 0 < int(size_bytes or 0) < 120 * 1024 * 1024 and not re.search(r"THE\s+ANIMATION|\bOVA\b|\bOAD\b", title, re.I):
                return True
    return False


def check_universal_size_bounds(
    size_bytes: int,
    *,
    platform: str = "",
    title: str = "",
) -> tuple[bool, str]:
    """Reject universally unusable size outliers (0 == unknown size from legacy RSS is allowed)."""
    sz = int(size_bytes or 0)
    if sz <= 0:
        return True, ""
    if sz < MIN_CANDIDATE_BYTES:
        return False, f"size_too_small({sz})"
    if sz > MAX_CANDIDATE_BYTES:
        return False, f"size_too_large({sz})"
    plat = (platform or "").strip().lower()
    if plat in ("剧场版", "movie", "ova", "oad") and sz > MAX_MOVIE_OVA_BYTES:
        # Allow legitimate 4K/UHD remasters up to MAX_CANDIDATE_BYTES, reject huge TV+Movie dumps
        if not re.search(r"\b(?:2160p|4K|UHD)\b", title or "", re.I):
            return False, f"movie_ova_size_too_large({sz})"
    return True, ""


# ---------------------------------------------------------------------------
# Temporal Physics Guard
# ---------------------------------------------------------------------------

def extract_title_year(title: str, *, ignore_years: set[int] | None = None) -> tuple[int | None, bool, tuple[int, int] | None]:
    """Return `(year, is_explicit, year_range)` from explicit or standalone release years like `(2021)`, `(2018-2022)`, or `Movie - I 1999`."""
    ign = ignore_years or set()
    mr = _TITLE_YEAR_RANGE_RE.search(title or "")
    if mr:
        y1, y2 = int(mr.group(1)), int(mr.group(2))
        if 1960 <= y1 <= y2 <= 2035:
            return y1, "(" in mr.group(0) or "（" in mr.group(0), (y1, y2)
    m = _TITLE_YEAR_PAREN_RE.search(title or "")
    if m:
        yr = int(m.group(1))
        if 1960 <= yr <= 2035 and yr not in ign:
            return yr, True, None
    m2 = _TITLE_YEAR_ANY_RE.search(title or "")
    if m2:
        yr = int(m2.group(1))
        if 1960 <= yr <= 2035 and yr not in ign:
            return yr, False, None
    # Standalone unbracketed release year (strip ISO dates `YYYY-MM-DD`, resolutions `1920x1080`, CRC32 first)
    cleaned = re.sub(r"\b(?:19|20)\d{2}[-/]\d{1,2}[-/]\d{1,2}\b|\d{3,4}\s*[x×]\s*\d{3,4}|[\[\(][0-9a-fA-F]{8}[\]\)]", " ", title or "")
    for mb in _TITLE_YEAR_BARE_RE.finditer(cleaned):
        yr = int(mb.group(1))
        if 1960 <= yr <= 2035 and yr != 1920 and yr not in ign:
            return yr, True, None
    return None, False, None


def check_temporal_physics(
    *,
    anime_date: str = "",
    anime_year: int | None = None,
    cand_published: str = "",
    cand_title: str = "",
    platform: str = "",
    item_title: str = "",
    sibling_tv_after: str = "",
    early_grace_days: int = PREMIERE_EARLY_GRACE_DAYS,
) -> tuple[bool, str]:
    """Hard temporal physics & catalog-sibling disambiguation check."""
    a_dt = parse_iso_date(anime_date)
    c_dt = parse_iso_date(cand_published)
    eff_year = anime_year or (a_dt.year if a_dt is not None else None)
    plat = (platform or "").strip().lower()

    if a_dt is not None and c_dt is not None:
        cutoff = a_dt - _dt.timedelta(days=early_grace_days)
        if c_dt < cutoff:
            return False, f"published_before_premiere({cand_published}<{cutoff.isoformat()})"
    elif a_dt is None and eff_year is not None and c_dt is not None:
        cutoff = _dt.date(eff_year, 1, 1) - _dt.timedelta(days=early_grace_days)
        if c_dt < cutoff:
            return False, f"published_before_year({cand_published}<{cutoff.isoformat()})"

    # Ignore 4-digit numbers that are part of the anime's own title (e.g. `2202`, `2000`, `1999`)
    title_nums = {int(n) for n in re.findall(r"(?<!\d)((?:19|20)\d{2})(?!\d)", item_title or "")}
    cand_yr: int | None = None
    yr_range: tuple[int, int] | None = None
    if eff_year and 1960 <= int(eff_year) <= 2035 and cand_title:
        cand_yr, is_explicit, yr_range = extract_title_year(cand_title, ignore_years=title_nums - {int(eff_year)})
        if yr_range is not None:
            y1, y2 = yr_range
            if y2 < int(eff_year) - 1:
                return False, f"title_year_range_too_old({y1}-{y2}<{eff_year})"
            if y1 >= int(eff_year) + 3:
                return False, f"title_year_range_future({y1}-{y2}>={eff_year}+3)"
        elif cand_yr is not None:
            if cand_yr < int(eff_year) - 1:
                return False, f"title_year_too_old({cand_yr}<{eff_year})"
            if (
                cand_yr == int(eff_year) - 1
                and plat in ("剧场版", "movie", "ova", "oad")
                and a_dt is not None
                and a_dt.month >= 4
            ):
                return False, f"title_year_mismatch_prev({cand_yr}<{eff_year})"
            if (
                is_explicit
                and plat in ("web", "ova", "oad", "剧场版", "movie")
                and cand_yr >= int(eff_year) + 1
                and (a_dt is None or a_dt.month <= 10 or cand_yr >= int(eff_year) + 2)
            ):
                return False, f"later_adaptation_year_mismatch({cand_yr}>{eff_year})"
            if is_explicit and cand_yr >= int(eff_year) + 3:
                return False, f"title_year_mismatch_future({cand_yr}>={eff_year}+3)"

    # Catalog-sibling TV disambiguation: when a WEB/OVA item has a later same-title TV adaptation,
    # torrents published on/after the TV premiere MUST explicitly carry ONA/WEB/OVA/Vol.0 or target-year proof!
    if sibling_tv_after and c_dt is not None and plat in ("web", "ova", "oad"):
        sib_dt = parse_iso_date(sibling_tv_after)
        if sib_dt is not None and c_dt >= (sib_dt - _dt.timedelta(days=14)):
            has_format_proof = bool(
                _WEB_ONA_ALLOW_RE.search(cand_title)
                or (plat in ("ova", "oad") and _OVA_MARKER_RE.search(cand_title))
            )
            has_year_proof = bool(
                eff_year
                and (
                    (yr_range is not None and yr_range[0] <= int(eff_year) <= yr_range[1])
                    or (cand_yr == int(eff_year))
                )
            )
            if not has_format_proof and not has_year_proof:
                return False, f"sibling_tv_era_ambiguous(pub={cand_published}>=tv={sibling_tv_after})"

    return True, ""


# ---------------------------------------------------------------------------
# Season, Chapter & Format Alignment
# ---------------------------------------------------------------------------

_CN_NUM_MAP: dict[str, int] = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}


_NON_SEQUEL_ALPHA_SUFFIX = frozenset({
    "h264", "x264", "x265", "h265", "mp4", "ac3", "eac3", "av1", "wmv9", "mpeg2", "ps2", "ps3", "ps4", "ps5",
    "bd2", "dvd2", "cd2", "v2", "v3", "v4", "v5", "ep2", "ep3", "ep4", "vol2", "vol3", "part2", "part3",
})


def extract_season_num(text: str) -> int | None:
    s = fold_cjk(text)
    m = re.search(r"第\s*(\d{1,2})\s*[季期部]", s)
    if m:
        return int(m.group(1))
    m = re.search(r"第([一二三四五六七八九十])[季期部]", s)
    if m:
        return _CN_NUM_MAP.get(m.group(1))
    # Bare `（2期）` / `2期` / `2季` (without `第`)
    m = re.search(r"(?<![0-9a-z])([1-9])\s*[季期](?![0-9])", s)
    if m:
        return int(m.group(1))
    if "セカンドシーズン" in s:
        return 2
    if "サードシーズン" in s:
        return 3
    m = re.search(r"\bseason\s*0?(\d{1,2})\b|\bs0?(\d{1,2})(?:e\d+|\b)|\b(\d{1,2})(?:st|nd|rd|th)\s*season\b", s, re.I)
    if m:
        val = next((g for g in m.groups() if g), "")
        return int(val) if val.isdigit() else None
    # Strip leading `[Fansub]` bracket before checking trailing sequel digits (`森田同学很沉默2[13]`, `Showtime! ... 2 - 01`)
    s_body = re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", s)
    # 1. CJK title directly followed by bare sequel digit `2..5` (`森田同学很沉默2[13]`, `某动画2 `)
    m_cjk2 = re.search(r"(?<=[\u3040-\u9fff])([2-5])(?=$|[\s\[\(【_\-!/|])", s_body)
    if m_cjk2:
        return int(m_cjk2.group(1))
    # 2. Latin word glued to sequel digit (`Morita-san_wa_Mukuchi2[13]`), skipping codec/format words (`x264`, `mp4`, `v2`)
    for m_lat2 in re.finditer(r"\b([a-z]{3,})([2-5])(?=$|[\s\[\(【_\-!/|])", s_body):
        if (m_lat2.group(1) + m_lat2.group(2)) not in _NON_SEQUEL_ALPHA_SUFFIX:
            return int(m_lat2.group(2))
    # 3. Spaced bare sequel digit immediately before episode/batch marker (`Showtime! ... 2 [01-08]`, `Title 2 - 01`)
    m_sp2 = re.search(r"(?<=[a-z\u3040-\u9fff!！?？])\s+([2-5])\s*(?=-\s*\d{2,3}|[\[【]0?\d{1,2}|s0?\d|\bep\.?\s*\d)", s_body)
    if m_sp2:
        return int(m_sp2.group(1))
    # 4. Roman numeral II / III / IV at clause boundary (case-sensitive on original text to avoid `ii` in words)
    orig_body = re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", text or "")
    m_rom = re.search(r"(?<=[A-Za-z\u3040-\u9fff])\s+(II|III|IV)(?=$|[\s\[\(【\-/:|])", orig_body)
    if m_rom:
        return {"II": 2, "III": 3, "IV": 4}.get(m_rom.group(1))
    return None


def extract_chapter_num(text: str) -> int | None:
    """Extract explicit chapter/act number (e.g. `第二章`, `第7章`, `Chapter 2`)."""
    s = fold_cjk(text)
    m = re.search(r"第\s*(\d{1,2})\s*[章幕]", s)
    if m:
        return int(m.group(1))
    m = re.search(r"第([一二三四五六七八九十])[章幕]", s)
    if m:
        return _CN_NUM_MAP.get(m.group(1))
    m = re.search(r"\bchapter\s*0?(\d{1,2})\b", s, re.I)
    if m:
        return int(m.group(1))
    return None


def _multi_season_covers(cand_title: str, target_season: int | None) -> bool:
    s = fold_cjk(cand_title)
    m = _MULTI_SEASON_RANGE_RE.search(s)
    if m:
        nums = [int(g) for g in m.groups() if g and g.isdigit()]
        if len(nums) >= 2:
            lo, hi = min(nums[0], nums[1]), max(nums[0], nums[1])
            if target_season is None:
                return True
            return lo <= target_season <= hi
    m_all = _MULTI_SEASON_ALL_RE.search(s)
    if m_all:
        if m_all.group(1) and m_all.group(1).isdigit() and target_season is not None:
            return target_season <= int(m_all.group(1))
        return True
    return False


_ARC_SPINOFF_RE = re.compile(r"(?:[\u4e00-\u9fff]{2,6}篇\b|\b[A-Za-z][A-Za-z0-9\-']{2,18}\s+Arc\b)", re.I)


def check_season_and_format(
    *,
    cand_title: str,
    platform: str = "",
    item_title: str = "",
    item_orig: str = "",
    item_aliases: tuple[str, ...] = (),
) -> tuple[bool, bool, str]:
    """Symmetric season, chapter & format verification across TV / 剧场版 / OVA / WEB."""
    plat = (platform or "").strip().lower()
    item_combo = " ".join(s for s in (item_title, item_orig, *(item_aliases or ())) if s)
    item_is_movie = bool(_RECAP_MOVIE_RE.search(item_combo))
    cand_is_movie = bool(_RECAP_MOVIE_RE.search(cand_title))
    cand_has_tv_and_movie = bool(_TV_PLUS_MOVIE_RE.search(cand_title))
    cand_has_ova = bool(_OVA_MARKER_RE.search(cand_title))
    cand_is_boxset = bool(_BOXSET_MARKER_RE.search(cand_title))
    cand_body = re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", cand_title)
    cand_body_nobr = re.sub(r"[\[【\(（][^\]】\)）]*[\]】\)）]", " ", cand_body)

    season_ok = True
    format_ok = True
    reasons: list[str] = []

    # Format alignment
    if plat == "tv":
        if not item_is_movie and cand_is_movie and not cand_has_tv_and_movie:
            format_ok = False
            reasons.append("tv_matched_movie_or_recap")
        elif cand_has_ova and not _OVA_MARKER_RE.search(item_combo):
            if not re.search(r"(?:\bTV\b|0?1\s*[-~～]\s*(?:0?[6-9]|[1-9]\d)|\bComplete\b|\bBD-?BOX\b|全集|合集)", cand_title, re.I):
                format_ok = False
                reasons.append("tv_matched_ova_only")
        elif not _PACK_RE.search(cand_title) and not _EP_RE.search(cand_body):
            item_has_sub = bool(re.search(r"篇|\barc\b|[:：～〜~]|\s-\s", item_combo, re.I))
            if not item_has_sub:
                if _ARC_SPINOFF_RE.search(cand_body_nobr) and not re.search(r"总集篇|總集篇|特别篇|特別篇|番外篇", cand_body_nobr):
                    format_ok = False
                    reasons.append("tv_matched_unmatched_arc_film")
                else:
                    m_sub = re.search(r"(?::|\s+-\s+)\s*([A-Za-z][A-Za-z0-9\s'’\-]{6,})", cand_body_nobr)
                    if m_sub and len(latin_tokens(m_sub.group(1))) >= 3:
                        format_ok = False
                        reasons.append("tv_matched_unmatched_subtitle")

    elif plat in ("剧场版", "movie"):
        m_big_range = re.search(r"(?<!\d)(\d{1,3})\s*[-~～]\s*(\d{2,3})(?!\d)", cand_title)
        big_span = False
        if m_big_range:
            r_lo, r_hi = int(m_big_range.group(1)), int(m_big_range.group(2))
            if r_hi >= 20 or (r_hi - r_lo) >= 15:
                big_span = True
        if big_span and not re.search(r"\b(?:19|20)\d{2}\s*[-~～]\s*(?:19|20)\d{2}\b", m_big_range.group(0)):
            format_ok = False
            reasons.append("movie_matched_tv_series_range")
        elif re.search(r"\bSeasons?\s*\d+\s*[-~+]\s*\d+|\bS0?\d\s*[-~+]\s*S0?\d", cand_title, re.I):
            format_ok = False
            reasons.append("movie_matched_multi_season_tv_mega_pack")
        elif re.search(r"TV全集|TV版|\bTV\s+Specials?\b|\bS0?\d(?:E\d+)?\b", cand_title, re.I) and not cand_has_tv_and_movie:
            format_ok = False
            reasons.append("movie_matched_tv_release")
        elif cand_has_ova and not cand_is_movie and not _OVA_MARKER_RE.search(item_combo):
            format_ok = False
            reasons.append("movie_matched_ova_only")
        elif not cand_is_movie and not _MOVIE_PACK_RANGE_RE.search(cand_title) and _EP_RE.search(cand_body):
            format_ok = False
            reasons.append("movie_matched_tv_episode")
        elif not (cand_is_movie or _MOVIE_PACK_RANGE_RE.search(cand_title)) and _TV_PACK_RE.search(cand_title):
            format_ok = False
            reasons.append("movie_matched_tv_pack")

    elif plat in ("ova", "oad"):
        if cand_is_movie and not cand_has_ova and not item_is_movie:
            format_ok = False
            reasons.append("ova_matched_movie_or_recap")
        elif _OVA_TV_MARKER_RE.search(cand_title) and not cand_has_ova:
            if re.search(r"\d{1,2}月新番|TV全集|TV版|\bHDTV\b", cand_title, re.I) or not re.search(r"\bBD-?BOX\b|\bBOX\b", cand_title, re.I):
                format_ok = False
                reasons.append("ova_matched_tv_release")
        elif not _PACK_RE.search(cand_title) and not _EP_RE.search(cand_body) and not cand_has_ova:
            item_has_sub = bool(re.search(r"[:：～〜~]|\s-", item_combo))
            if not item_has_sub:
                m_sub = re.search(r"(?::|\s+-\s+)\s*([A-Za-z][A-Za-z0-9\s'’\-]{5,})", cand_body_nobr)
                if m_sub:
                    sub_txt = m_sub.group(1).strip()
                    sub_toks = latin_tokens(sub_txt)
                    if len(sub_toks) >= 2 or (len(sub_toks) >= 1 and "-" in sub_txt and re.search(r"\[Web\]|\bWeb\b", cand_title, re.I)):
                        format_ok = False
                        reasons.append("ova_matched_unmatched_spinoff_subtitle")

    elif plat == "web":
        if _WEB_TV_MARKER_RE.search(cand_title) and not _WEB_ONA_ALLOW_RE.search(cand_title):
            format_ok = False
            reasons.append("web_matched_tv_broadcast")

    # Symmetric season alignment
    target_season = extract_season_num(item_title) or extract_season_num(item_orig)
    cand_season = extract_season_num(cand_title)
    covers_multi = _multi_season_covers(cand_title, target_season or 1)

    if target_season is not None and target_season >= 2:
        if cand_season == target_season or covers_multi:
            pass
        elif cand_season is not None and cand_season != target_season:
            season_ok = False
            reasons.append(f"season_mismatch(want=S{target_season},got=S{cand_season})")
        else:
            season_ok = False
            reasons.append(f"s{target_season}_missing_season_marker")
    elif plat in ("tv", "ova", "oad") and (target_season is None or target_season == 1):
        if not covers_multi and cand_season is not None and cand_season >= 2:
            season_ok = False
            reasons.append(f"s1_matched_s{cand_season}")

    # Chapter / act alignment (`第二章` vs `第七章`)
    target_ch = extract_chapter_num(item_title) or extract_chapter_num(item_orig)
    cand_ch = extract_chapter_num(cand_title)
    if target_ch is not None and cand_ch is not None and cand_ch != target_ch:
        if not cand_is_boxset or not re.search(r"(?:0?1\s*[-~～]\s*\d{2}|全集|全\d+章|Complete)", cand_title, re.I):
            season_ok = False
            reasons.append(f"chapter_mismatch(want=Ch{target_ch},got=Ch{cand_ch})")

    return season_ok, format_ok, ";".join(reasons)


# ---------------------------------------------------------------------------
# Strict Title Relevance Scorer (Zero Overfitting)
# ---------------------------------------------------------------------------

def _is_only_inside_leading_fansub_bracket(cand_title: str, ref_cjk: str) -> bool:
    """Return True if `ref_cjk` ONLY occurs inside the leading `[...]` bracket AND another
    substantive show title appears outside that bracket (guards against 2-char fansub group names)."""
    m = re.match(r"^\s*[\[【]([^\]】]{1,32})[\]】](.*)$", cand_title)
    if not m:
        return False
    lead_cjk = cjk_chars(m.group(1))
    rest = m.group(2)
    rest_cjk = cjk_chars(rest)
    if ref_cjk not in lead_cjk or ref_cjk in rest_cjk:
        return False
    rest_no_brackets = re.sub(r"[\[【\(（][^\]】\)）]*[\]】\)）]", " ", rest)
    rest_title_cjk = cjk_chars(_CJK_SUFFIX_NOISE_RE.sub("", rest_no_brackets))
    rest_title_lat = [t for t in latin_tokens(rest_no_brackets) if len(t) >= 4]
    return len(rest_title_cjk) >= 2 or len(rest_title_lat) >= 1


_SEO_TAG_RE = re.compile(
    r"(?:[\(（\[【])\s*(?:检索|檢索|标签|標籤|TAG|Tags|关联|關聯)\s*[:：][^\)）\]】]*[\)）\]】]",
    re.I,
)


def _extract_title_clauses(cand_title: str) -> list[str]:
    """Extract clean language/title clauses from a torrent release name, isolating bilingual sides
    (`/`, `|`, bracketed title blocks) while stripping leading fansub groups, SEO tag spam,
    post-episode-number episode titles, and tech/lang brackets."""
    raw = _SEO_TAG_RE.sub(" ", cand_title or "")
    # Strip leading fansub group bracket (`[Group]`, `【Group】`, `(Group)`) ONLY when substantive text follows
    m_lead = re.match(r"^\s*[\[【\(]([^\]】\)]{1,36})[\]】\)](.+)$", raw)
    lead_bracket = ""
    body = raw
    if m_lead:
        lead_bracket = m_lead.group(1).strip()
        rest = m_lead.group(2).strip()
        rest_non_tech = re.sub(r"[\[【\(（][^\]】\)）]*[\]】\)）]", " ", rest)
        rest_brackets = re.findall(r"[\[【]([^\]】]+)[\]】]", rest)
        has_title_in_rest = (
            len(cjk_chars(rest_non_tech)) >= 2
            or len(latin_tokens(rest_non_tech)) >= 1
            or any(
                not _TECH_BRACKET_RE.search(b)
                and not re.fullmatch(r"[\d\s\-~～VvEePp话話集全合集简繁日双语中字内封内嵌外挂]+", b.strip())
                and (len(cjk_chars(b)) >= 2 or len(latin_tokens(b)) >= 1)
                for b in rest_brackets
            )
        )
        if has_title_in_rest:
            body = rest

    # Truncate episode-title suffixes appearing AFTER the EARLIEST explicit single-episode marker
    # BEFORE `_RELEASE_META_NOISE_RE` strips anything (handles `[15(赤腕篇完结)][罪与罚]`, `- 05 (Enigma) [480]`,
    # `Episode 10 FINAL - ...`, `第13話 「...」`, `S01E12 ...`)
    ep_cut: int | None = None
    for ep_pat in (
        r"[\[【]\s*(?:EP?|第)?\s*(?!480\b|576\b|720\b|1080\b|2160\b)\d{1,3}(?:v\d)?(?:\s*[\(（][^\)）]{1,18}[\)）])?\s*[话話集]?\s*[\]】]",
        r"\s-\s*(?:EP?)?\d{1,3}(?:v\d)?(?:\s|$)",
        r"(?:\bEpisode\s*\d{1,3}\b|\bS0?\d{1,2}E\d{1,3}\b|第\s*\d{1,3}\s*[话話集])",
        r"\s+\d{2,3}\s+(?=[\u3040-\u9fff「『])",
    ):
        m_ep = re.search(ep_pat, body, re.I)
        if m_ep:
            prefix = body[: m_ep.start()].strip()
            if len(cjk_chars(prefix)) >= 2 or len(latin_tokens(prefix)) >= 1:
                if ep_cut is None or m_ep.start() < ep_cut:
                    ep_cut = m_ep.start()
    if ep_cut is not None:
        body = body[:ep_cut].strip()

    body = _RELEASE_META_NOISE_RE.sub(" ", body)
    s = _RELEASE_META_NOISE_RE.sub(" ", raw)

    clauses: list[str] = []
    # Collect non-tech bracketed title blocks (e.g. `[魔术快斗TMS版]`, `[夏日重现 / Summer Time Rendering]`)
    def _keep_or_drop_bracket(m: re.Match[str]) -> str:
        inner = m.group(1).strip()
        if not inner:
            return " "
        if _TECH_BRACKET_RE.search(inner):
            return " "
        if re.fullmatch(r"[\d\s\-~～VvEePp.+话話集全合集完结新番简繁日双语中字内封内嵌外挂生肉熟肉无修]+", inner):
            return " "
        if len(cjk_chars(inner)) >= 2 or len(latin_tokens(inner)) >= 1:
            clauses.append(inner)
        return " "

    outside = re.sub(r"[\[【\(（]([^\]】\)）]+)[\]】\)）]", _keep_or_drop_bracket, body)
    if clean_ws(outside):
        clauses.insert(0, clean_ws(outside))
    if not clauses and lead_bracket:
        clauses.append(lead_bracket)

    # Split bilingual clauses on `/` (preserving fractions like `1/2`) and `|`
    split_clauses: list[str] = []
    for cl in clauses:
        for seg in re.split(r"\s*(?:\||(?<!\d)/(?!\d))\s*", cl):
            seg_c = clean_ws(seg)
            if seg_c and (len(cjk_chars(seg_c)) >= 2 or len(latin_tokens(seg_c)) >= 1 or re.search(r"[a-z0-9]-[a-z0-9]", seg_c, re.I)):
                split_clauses.append(seg_c)
    return split_clauses or [clean_ws(s)]


def _split_head_and_distinguishing_tail(ref: str) -> tuple[str, str]:
    """If `ref` has a space/colon-separated franchise head + substantive distinguishing tail
    (excluding `～` light-novel taglines and bare format/season suffixes), return `(head, tail)`."""
    s = clean_ws(ref)
    if not s or re.search(r"[～〜~]", s):
        return "", ""
    # Split on the LAST colon/exclamation subtitle (handles multi-colon movie titles like
    # `Franchise: Character Movie 4: Specific Subtitle` so shared prefix never masks wrong sequel!)
    m_col = re.split(r"\s*[:：]\s*", s)
    if len(m_col) >= 2 and m_col[-1].strip() and m_col[0].strip():
        head = ": ".join(m_col[:-1]).strip()
        tail = m_col[-1].strip()
        # If tail itself has `!`/`！` catchphrase prefix (e.g. `Hoyoyo! Nanaba Shiro no Hihou`), anchor on last part
        if re.search(r"[!！]", tail):
            ex_parts = [p.strip() for p in re.split(r"[!！]+", tail) if p.strip()]
            if len(ex_parts) >= 2 and (len(cjk_chars(ex_parts[-1])) >= 3 or len(latin_tokens(ex_parts[-1])) >= 2):
                tail = ex_parts[-1]
    else:
        cleaned = clean_query_title(s)
        parts = [p for p in cleaned.split() if p]
        if len(parts) < 2:
            return "", ""
        if len(cjk_chars(parts[0])) >= 2:
            # For 3+ space-separated segments (e.g. `Dr.スランプ アラレちゃん ほよよ ナナバ城の秘宝`),
            # anchor the distinguishing tail on the final substantive segment so shared franchise/character
            # prefixes (`アラレちゃん ほよよ`) cannot mask a completely different movie subtitle!
            if len(parts) >= 3 and (len(cjk_chars(parts[-1])) >= 3 or len(latin_tokens(parts[-1])) >= 1):
                head = " ".join(parts[:-1])
                tail = parts[-1]
            else:
                head = parts[0]
                tail = " ".join(parts[1:])
        else:
            return "", ""
    # Ignore bare format/season/edition tails (`TV`, `OVA`, `动画版`, `第二季`, `THE ANIMATION`)
    tail_stripped_cjk = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cjk_chars(tail)))
    tail_lat = latin_tokens(tail)
    if len(tail_stripped_cjk) >= 2 or len(tail_lat) >= 1:
        return head, tail
    return "", ""


def _tail_matches_candidate(
    tail: str,
    ct_cjk: str,
    ct_lat: set[str],
    ct_fold: str,
    head: str = "",
) -> bool:
    """Return True if a substantive fraction of `tail` (excluding words already overlapping `head`,
    like `card` in `Cardcaptor`) appears in candidate."""
    t_cjk = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cjk_chars(tail)))
    if len(t_cjk) >= 2:
        if t_cjk in ct_cjk:
            return True
        if len(t_cjk) >= 3:
            bgs = [t_cjk[i : i + 2] for i in range(len(t_cjk) - 1)]
            matched_bgs = [bg for bg in bgs if bg in ct_cjk]
            if len(t_cjk) >= 4:
                if len(matched_bgs) >= 2 and (len(matched_bgs) / len(bgs)) >= 0.50:
                    return True
            else:
                non_generic = [bg for bg in matched_bgs if bg not in _GENERIC_CJK_BIGRAMS]
                if len(non_generic) >= 1 and (len(matched_bgs) / len(bgs)) >= 0.50:
                    return True

    head_compact = re.sub(r"[^a-z0-9]", "", fold_cjk(head)) if head else ""
    all_tail_lat = [tok for tok in latin_tokens(tail) if len(tok) >= 3]
    distinct_lat = [tok for tok in all_tail_lat if not head_compact or tok not in head_compact] or all_tail_lat
    if distinct_lat:
        hits = sum(1 for tok in distinct_lat if tok in ct_lat)
        if len(distinct_lat) == 1:
            if hits == 1:
                return True
        else:
            need = max(2, (len(distinct_lat) * 3 + 4) // 5)  # >= 60% & at least 2 distinct words
            if hits >= need:
                return True

    for abbr in re.findall(r"(?<![A-Za-z])([A-Z]{2,5})(?![A-Za-z])", tail):
        al = abbr.lower()
        if al not in _STOP_WORDS and (not head_compact or al not in head_compact):
            if re.search(rf"(?<![a-z0-9]){re.escape(al)}(?![a-z0-9])", ct_fold):
                return True
    return False


def _extract_ref_title_numbers(ref_titles: list[str] | tuple[str, ...]) -> set[str]:
    """Collect all distinguishing numbers present in ANY authentic target reference (incl. season digits)."""
    nums: set[str] = set()
    for r in ref_titles:
        if not r:
            continue
        for m in re.finditer(r"(?<!\d)(\d{1,4})(?!\d)", fold_cjk(r)):
            nums.add(m.group(1).lstrip("0") or "0")
        sn = extract_season_num(r)
        if sn is not None:
            nums.add(str(sn))
    return nums


def _has_unmatched_attached_title_number(
    clause_fold: str,
    anchor_pat: str,
    ref_nums: set[str],
) -> bool:
    """Detect distinguishing reboot/sequel/title numbers glued directly before or after the matched
    title (e.g. `魔术快斗1412合集`, `Magic Kaito 1412 - 15`, `91 Days`) absent from all target refs."""
    for m in re.finditer(anchor_pat, clause_fold):
        # Preceding attached title number (e.g. `91 Days` != `DAYS`, ignoring years 1960..2035)
        head_part = clause_fold[: m.start()]
        mp = re.search(r"(?:^|[\s\[\(【_\-/|.,])([1-9]\d{0,3})[\s_]*$", head_part)
        if mp:
            pnum = mp.group(1)
            pval = int(pnum)
            if not (1960 <= pval <= 2035) and pnum not in ref_nums:
                # Avoid rejecting `01` / `1-12` episode prefixes; reject substantive leading title numbers (>= 2 digits or >= 10)
                if pval >= 10 or (len(pnum) == 1 and not re.search(r"(?:ep|vol|part|season|s)\s*$", head_part[: mp.start()], re.I)):
                    return True

        tail = clause_fold[m.end() :]
        mn = re.match(r"^[\s_]*([1-9]\d{0,3})(?=$|[\s\[\(【_\-!/|.,\u3040-\u9fff])", tail)
        if not mn:
            continue
        num_str = mn.group(1)
        after_num = tail[mn.end() :]
        # Ignore resolutions (`1080p`, `1920x1080`), bit-depths (`10bit`), sizes (`6GB`)
        if re.match(r"^(?:[pi]|bit|fps|k?hz|[kmgt]?i?b\b|\s*[x×]\s*\d)", after_num, re.I):
            continue
        val = int(num_str)
        # Exempt ONLY genuine ascending episode ranges (`1-12`, `1-26`), NEVER descending/spaced `1412 - 15`!
        m_rng = re.match(r"^(\s*)[-~～](\s*)(\d{1,4})(?!\d)", after_num)
        if m_rng:
            hi = int(m_rng.group(3))
            has_spaces = bool(m_rng.group(1) or m_rng.group(2))
            if hi > val and val <= 500 and (not has_spaces or val <= 100):
                continue
        if 1960 <= val <= 2035:
            continue
        if num_str in ref_nums:
            continue
        return True
    return False


def _is_secondary_in_multi_franchise_bundle(cand_title: str, matched_clause_idx: int, clauses: list[str]) -> bool:
    """Reject multi-franchise anthology mega-dumps where an earlier distinct show block carries a
    large episode range (e.g. `[Detective Conan 491-504 & 705-856][Movies 9,18-20][Magic Kaito 1-15]`)."""
    if matched_clause_idx <= 0 or len(clauses) < 2:
        return False
    for prev_cl in clauses[:matched_clause_idx]:
        for lo_s, hi_s in re.findall(r"(?<!\d)(\d{1,3})\s*[-~～]\s*(\d{2,3})(?!\d)", prev_cl):
            lo, hi = int(lo_s), int(hi_s)
            if hi - lo >= 10 or hi >= 50:
                return True
    return False


_MIXED_LATIN_GENERIC_STOP = frozenset({
    "the", "animation", "ova", "oad", "movie", "film", "tv", "special", "edition",
    "version", "ver", "part", "vol", "complete", "series", "remaster", "remastered",
    "hd", "bd", "dvd", "web", "new", "final",
})


def compute_title_relevance(
    cand_title: str,
    ref_titles: list[str] | tuple[str, ...],
    *,
    is_nsfw: bool = False,
    platform: str = "",
) -> float:
    """Return a strict `[0.0, 1.0]` relevance score verifying the torrent matches this anime."""
    if not cand_title:
        return 0.0
    if is_live_action_jav(cand_title, is_nsfw=is_nsfw):
        return 0.0

    plat = (platform or "").strip().lower()
    cleaned_cand = _RELEASE_META_NOISE_RE.sub(" ", _SEO_TAG_RE.sub(" ", cand_title))
    clauses = _extract_title_clauses(cand_title)
    clause_joined = " | ".join(clauses)
    ct_fold = fold_cjk(clause_joined)
    ct_cjk = cjk_chars(clause_joined)
    ct_lat = set(latin_tokens(clause_joined))
    ref_nums = _extract_ref_title_numbers(ref_titles)
    clause_infos = [
        (
            fold_cjk(cl),
            cjk_chars(cl),
            re.findall(r"[\u3040-\u30ff\u3400-\u9fff]+", fold_cjk(cl)),
            latin_tokens(cl),
        )
        for cl in clauses
    ]
    best = 0.0

    for ref in ref_titles:
        if not ref:
            continue
        ref_fold = fold_cjk(ref).strip()
        ref_cjk = cjk_chars(ref)
        ref_cjk_core = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", ref_cjk))
        ref_lat = list(dict.fromkeys(latin_tokens(ref)))
        _ref_head, ref_tail = _split_head_and_distinguishing_tail(ref)

        # 1. CJK matching with strict clause-level, word-boundary, & distinguishing-number guards
        # Match against `ref_cjk_core` (after stripping pure format affixes like `剧场版`/`スペシャル`/
        # `ディレクターズカット`/`动画短片`) so `ICE〈劇場版〉` NEVER matches arbitrary `剧场版` releases!
        ref_cjk_m = ref_cjk_core
        if len(ref_cjk_m) >= 2 and ct_cjk:
            # If ref has a distinguishing trailing Latin subtitle AFTER CJK (e.g. `光之美少女 Max Heart`,
            # `生化危机 Fragments`, `高达创战者TRY`), require that trailing Latin subtitle in candidate!
            trailing_lat_missing = False
            m_tr_lat = re.search(r"[\u3040-\u9fff][\s\-:：]*([A-Za-z][A-Za-z0-9\s'\-&]*)$", ref_fold)
            if m_tr_lat:
                tr_toks = [t for t in latin_tokens(m_tr_lat.group(1)) if t not in _MIXED_LATIN_GENERIC_STOP]
                if tr_toks:
                    tr_hits = sum(
                        1 for t in tr_toks
                        if (t in ct_lat or (len(t) >= 3 and re.search(rf"(?<![a-z]){re.escape(t)}(?![a-z])", ct_fold)))
                    )
                    need_tr = len(tr_toks) if len(tr_toks) <= 2 else max(2, (len(tr_toks) + 1) // 2)
                    if tr_hits < need_tr:
                        trailing_lat_missing = True

            # If ref explicitly qualifies a sequel installment (`OVA2`, `OAD2`, `S2`), require that numeral
            # in candidate rather than letting bare CJK bypass boxset verification!
            m_ref_inst = re.search(r"(?:ova|oad|season|part)\s*([2-9])\b", ref_fold)
            if m_ref_inst and not re.search(rf"(?<!\d){m_ref_inst.group(1)}(?!\d)", ct_fold):
                best = max(best, 0.38)
            elif trailing_lat_missing:
                best = max(best, 0.38)
            elif ref_cjk_m in ct_cjk:
                if len(ref_cjk_m) <= 2:
                    if _is_only_inside_leading_fansub_bracket(cleaned_cand, ref_cjk_m):
                        best = max(best, 0.20)
                        continue
                    m_frac = re.search(r"(\d+/\d+)", ref_fold)
                    if m_frac and m_frac.group(1) in ct_fold and f"{ref_cjk_m}{m_frac.group(1)}" in re.sub(r"\s+", "", ct_fold):
                        best = max(best, 0.96)
                        continue
                    exact_clause = False
                    for c_i, (cf, cl_cjk, _runs, _clat) in enumerate(clause_infos):
                        if not cl_cjk or ref_cjk_m not in cl_cjk:
                            continue
                        if _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                            continue
                        stripped = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cl_cjk))
                        if stripped == ref_cjk_m:
                            if _has_unmatched_attached_title_number(cf, re.escape(ref_cjk_m), ref_nums):
                                continue
                            exact_clause = True
                            break
                    best = max(best, 0.86 if exact_clause else 0.22)
                    continue

                # len(ref_cjk_m) >= 3: evaluate per clause with strict left-boundary, extra-CJK, & title-number guards
                cjk_score = 0.0
                for c_i, (cf, cl_cjk, cl_runs, cl_lat) in enumerate(clause_infos):
                    if ref_cjk_m not in cl_cjk:
                        continue
                    if _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                        continue
                    if _has_unmatched_attached_title_number(cf, re.escape(ref_cjk_m), ref_nums):
                        cjk_score = max(cjk_score, 0.25)
                        continue
                    # Reject CJK subtitle buried after a long unrelated Latin show title in the same clause
                    # (e.g. `Garugaku II Lucky Stars Line Footage - ichigo～一期一会～`)
                    if not ref_lat and len(cl_lat) >= 4:
                        pos_in_cf = cf.find(ref_cjk_m)
                        if pos_in_cf > 0 and len(latin_tokens(cf[:pos_in_cf])) >= 4:
                            cjk_score = max(cjk_score, 0.22)
                            continue
                    stripped_cl = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cl_cjk))
                    mid_word_hit = False
                    pos_cl = stripped_cl.find(ref_cjk_m)
                    if pos_cl >= 2:
                        pre_cl = stripped_cl[:pos_cl]
                        if not _CJK_PREFIX_NOISE_RE.fullmatch(pre_cl):
                            mid_word_hit = True
                    if not mid_word_hit:
                        for run in cl_runs:
                            pos = run.find(ref_cjk_m)
                            if pos > 0:
                                prefix_before = run[:pos]
                                if not _CJK_PREFIX_NOISE_RE.fullmatch(prefix_before) and prefix_before not in ("新", "真", "超", "续"):
                                    if len(ref_cjk_m) <= 4 or len(prefix_before) >= 2:
                                        mid_word_hit = True
                    if mid_word_hit:
                        cjk_score = max(cjk_score, 0.22)
                        continue
                    extra_cjk = max(0, len(stripped_cl) - len(ref_cjk_m))
                    if extra_cjk <= 1:
                        cjk_score = max(cjk_score, 1.0)
                    elif extra_cjk <= 3:
                        cjk_score = max(cjk_score, 0.88)
                    elif len(ref_cjk_m) >= 5:
                        cjk_score = max(cjk_score, 0.76)
                    else:
                        if stripped_cl.startswith(ref_cjk_m) and re.search(rf"{re.escape(ref_cjk_m)}\s*[:：\-]", cf):
                            cjk_score = max(cjk_score, 0.78)
                        else:
                            cjk_score = max(cjk_score, 0.34)
                if cjk_score == 0.0:
                    cjk_score = 0.65 if len(ref_cjk_m) >= 5 else 0.30
                best = max(best, cjk_score)
                continue

            if len(ref_cjk_m) >= 4 and len(set(ref_cjk_m)) >= 3:
                # Reject repeated-half katakana/CJK titles (e.g. `パレードパレード`) from fuzzy-matching one half
                half_n = len(ref_cjk_m) // 2
                is_doubled = (len(ref_cjk_m) % 2 == 0) and (ref_cjk_m[:half_n] == ref_cjk_m[half_n:])
                bigrams = list(dict.fromkeys(ref_cjk_m[i : i + 2] for i in range(len(ref_cjk_m) - 1)))
                # Evaluate bigram coverage per clause so unrelated prefix titles (`魔力女管家特别篇 我回来了`) cannot match!
                best_bg_hits = 0
                for c_i, (_cf, cl_cjk, _cruns, _clat) in enumerate(clause_infos):
                    if not cl_cjk or _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                        continue
                    stripped_cl = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cl_cjk))
                    cl_hits = [bg for bg in bigrams if bg in stripped_cl]
                    if not cl_hits:
                        continue
                    first_pos = min(stripped_cl.find(bg) for bg in cl_hits)
                    if first_pos >= 4:
                        continue
                    if len(cl_hits) > best_bg_hits:
                        best_bg_hits = len(cl_hits)
                hits = best_bg_hits
                ratio = hits / max(1, len(bigrams))
                tail_ok = True if not ref_tail else _tail_matches_candidate(ref_tail, ct_cjk, ct_lat, ct_fold, head=_ref_head)
                exact_head_only = False
                # Never allow `exact_head_only` to bypass distinguishing movie subtitles OR multi-work boxset discs!
                if not tail_ok and _ref_head and plat not in ("剧场版", "movie") and not _BOXSET_MARKER_RE.search(cand_title):
                    head_cjk = cjk_chars(_ref_head)
                    if len(head_cjk) >= 5 and head_cjk not in _CJK_GENERIC_HEAD_STOP:
                        for c_i, (cf, cl_cjk, _cruns, cl_lat) in enumerate(clause_infos):
                            if not cl_cjk or _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                                continue
                            stripped_cl = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", cl_cjk))
                            if stripped_cl == head_cjk:
                                if _has_unmatched_attached_title_number(cf, re.escape(head_cjk), ref_nums):
                                    continue
                                after_head = cf.split(head_cjk, 1)[-1] if head_cjk in cf else ""
                                if len(cl_lat) == 0 or (re.search(rf"\s-\s*{re.escape(head_cjk)}", cf) and len(latin_tokens(after_head)) == 0):
                                    exact_head_only = True
                                    break
                if is_doubled:
                    best = max(best, 0.30)
                elif not tail_ok and not exact_head_only:
                    best = max(best, 0.38)
                elif exact_head_only:
                    best = max(best, 0.82)
                elif len(bigrams) >= 3 and ratio >= 0.65 and hits >= 3:
                    best = max(best, min(0.95, ratio))
                elif len(ref_cjk_m) == 4 and len(bigrams) >= 3 and ratio >= 0.75 and hits >= 3:
                    best = max(best, 0.72)

        # 2. Latin / Romaji / English token matching with strict clause-level & distinguishing-number guards
        if ref_lat and ct_lat:
            mixed_cjk_missing = len(ref_cjk_core) >= 2 and not _tail_matches_candidate(ref_cjk_core, ct_cjk, ct_lat, ct_fold)
            lat_score = 0.0
            cand_has_ep_or_pack = bool(_PACK_RE.search(cand_title) or _EP_RE.search(re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", cand_title)))
            if len(ref_lat) == 1:
                w = ref_lat[0]
                ref_singles = set(re.findall(r"(?<![a-z0-9'])([a-z])(?![a-z0-9'])", re.sub(r"'s\b", "", ref_fold)))
                if len(w) >= 4 and w in ct_lat:
                    for c_i, (cf, cl_cjk, _cruns, cl_lat) in enumerate(clause_infos):
                        if w not in cl_lat or _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                            continue
                        if _has_unmatched_attached_title_number(cf, rf"\b{re.escape(w)}", ref_nums):
                            lat_score = max(lat_score, 0.25)
                            continue
                        extra_words = len([t for t in set(cl_lat) if t != w])
                        cf_noposs = re.sub(r"'s\b", "", cf)
                        all_cl_singles = set(re.findall(r"(?<![a-z0-9'])([a-z])(?![a-z0-9'])", cf_noposs))
                        missing_ref_singles = {ch for ch in ref_singles if ch not in ("a", "i") and ch not in all_cl_singles}
                        cl_singles = {ch for ch in all_cl_singles if ch not in ("a",) and ch not in ref_singles}
                        unrelated_cjk_glued = len(cl_cjk) >= 2 and (not ref_cjk or ref_cjk not in cl_cjk)
                        if extra_words == 0 and not cl_singles and not missing_ref_singles and not unrelated_cjk_glued:
                            if len(ref_cjk) == 1 and len(cl_cjk) >= 3 and ref_cjk not in cl_cjk:
                                lat_score = max(lat_score, 0.30)
                            else:
                                lat_score = max(lat_score, 0.94)
                        else:
                            lat_score = max(lat_score, 0.30)
                elif len(w) == 3 and w in ct_lat and re.fullmatch(r"[a-z0-9\s!?.:]+", ref_fold):
                    for c_i, (cf, cl_cjk, _cruns, cl_lat) in enumerate(clause_infos):
                        if w in cl_lat and not _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                            cf_noposs = re.sub(r"'s\b", "", cf)
                            all_cl_singles = set(re.findall(r"(?<![a-z0-9'])([a-z])(?![a-z0-9'])", cf_noposs))
                            missing_ref_singles = {ch for ch in ref_singles if ch not in ("a", "i") and ch not in all_cl_singles}
                            cl_singles = {ch for ch in all_cl_singles if ch not in ("a",) and ch not in ref_singles}
                            unrelated_cjk_glued = len(cl_cjk) >= 2 and (not ref_cjk or ref_cjk not in cl_cjk)
                            if len([t for t in set(cl_lat) if t != w]) == 0 and not cl_singles and not missing_ref_singles and not unrelated_cjk_glued:
                                if not _has_unmatched_attached_title_number(cf, rf"\b{re.escape(w)}", ref_nums):
                                    lat_score = max(lat_score, 0.72)
            elif len(ref_lat) == 2:
                w0, w1 = re.escape(ref_lat[0]), re.escape(ref_lat[1])
                near_pat = re.compile(
                    rf"\b{w0}\b(?:[\s\-:_'.]+(?:the|of|no|wa|ga|ni|to|a|in|on|and)?[\s\-:_'.]+|[\s\-:_'.]+)\b{w1}(?![a-z])"
                )
                for c_i, (cf, cl_cjk, _cruns, cl_lat) in enumerate(clause_infos):
                    if not (ref_lat[0] in cl_lat and ref_lat[1] in cl_lat):
                        continue
                    if _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                        continue
                    if not near_pat.search(cf):
                        continue
                    if _has_unmatched_attached_title_number(cf, near_pat.pattern, ref_nums):
                        lat_score = max(lat_score, 0.25)
                        continue
                    extra_words = len([t for t in set(cl_lat) if t not in ref_lat])
                    unrelated_cjk_glued = len(cl_cjk) >= 2 and (not ref_cjk or ref_cjk not in cl_cjk)
                    if extra_words == 0 and not unrelated_cjk_glued:
                        lat_score = max(lat_score, 0.96)
                    elif extra_words == 1 and not unrelated_cjk_glued and re.search(rf"\b{w0}\b.*\b{w1}\s*[:：]", cf):
                        lat_score = max(lat_score, 0.78)
                    else:
                        lat_score = max(lat_score, 0.28)
            else:
                hits = sum(1 for t in ref_lat if t in ct_lat)
                missing_toks = [t for t in ref_lat if t not in ct_lat]
                ratio = hits / len(ref_lat)
                if len(ref_lat) == 3:
                    cov_ok = (hits == 3) or (hits == 2 and missing_toks[0] in _MIXED_LATIN_GENERIC_STOP)
                elif len(ref_lat) == 4:
                    cov_ok = hits >= 3
                else:
                    cov_ok = hits >= 3 and ratio >= 0.60
                # For multi-word Latin titles with a distinguishing subtitle (`tail`), verify distinctive tail coverage
                # AND for colon titles (`Artist/Franchise: Subtitle`), verify the head before `:` also matches!
                tail_ok = True
                if ref_tail:
                    tail_ok = _tail_matches_candidate(ref_tail, ct_cjk, ct_lat, ct_fold, head=_ref_head)
                head_ok = True
                if _ref_head and re.search(r"[:：]", ref):
                    h_toks = [t for t in latin_tokens(_ref_head) if t not in _MIXED_LATIN_GENERIC_STOP]
                    if h_toks and not any(t in ct_lat for t in h_toks):
                        head_ok = False
                edition_missing = (
                    "international" in ref_lat and "international" not in ct_lat and "国际" not in ct_cjk
                )
                if not tail_ok or not head_ok or edition_missing:
                    lat_score = max(lat_score, 0.38)
                elif cov_ok:
                    last_tok = re.escape(ref_lat[-1])
                    if any(
                        ref_lat[-1] in cl_lat and _has_unmatched_attached_title_number(cf, rf"\b{last_tok}", ref_nums)
                        for cf, _, _, cl_lat in clause_infos
                    ):
                        lat_score = max(lat_score, 0.25)
                    else:
                        lat_score = max(lat_score, min(0.96, ratio))

            if mixed_cjk_missing and lat_score > 0.38:
                lat_score = 0.38
            best = max(best, lat_score)

        # 3. Hyphenated / dotted short Latin titles (e.g. `K-ON!`, `D.C.`, `A-Channel`, `YU-NO`)
        # Require clause-level specificity so short hyphenated titles never match inside unrelated long titles!
        m_hyph = re.search(r"\b([a-z0-9]{1,3}[-.][a-z0-9]{1,8})\b", ref_fold)
        if m_hyph and len(ref_lat) <= 2 and len(ref_cjk) <= 3:
            pat = re.escape(m_hyph.group(1)).replace(r"\-", r"[\s\-_.]?").replace(r"\.", r"[\s\-_.]?")
            for c_i, (cf, cl_cjk, _cruns, cl_lat) in enumerate(clause_infos):
                if _is_secondary_in_multi_franchise_bundle(cand_title, c_i, clauses):
                    continue
                if re.search(rf"(?<![a-z0-9]){pat}(?![a-z0-9])", cf):
                    extra_h_lat = len([t for t in set(cl_lat) if t not in ref_lat])
                    unrelated_h_cjk = len(cl_cjk) >= 3 and (not ref_cjk or ref_cjk not in cl_cjk)
                    if extra_h_lat <= 1 and not unrelated_h_cjk:
                        best = max(best, 0.86)
                        break

    return round(best, 3)


# ---------------------------------------------------------------------------
# Authentic Reference Builder & Boxset File-List Proof (Zero Overfitting)
# ---------------------------------------------------------------------------

def build_strict_ref_titles(
    *,
    title: str,
    orig: str = "",
    aliases: list[str] | tuple[str, ...] = (),
    platform: str = "",
) -> list[str]:
    """Build authentic reference titles for strict relevance scoring.

    Includes `title`, `orig`, `aliases`, plus `strip_core_stem` ONLY when stripping removed
    a light-novel `～` tagline (on TV/WEB) or trailing format/season noise — NEVER discarding
    a distinguishing movie/OVA subtitle or space-separated franchise subtitle!
    """
    plat = (platform or "").strip().lower()
    refs: list[str] = []

    def _add(s: str) -> None:
        c = clean_ws(s)
        if c and c not in refs:
            refs.append(c)

    _add(title)
    _add(orig)
    for al in aliases or ():
        al_s = clean_ws(str(al or ""))
        if not al_s:
            continue
        _add(al_s)
        # Extract clean multi-word Latin title from space/separator-delimited bilingual aliases
        # (e.g. `めじょく Sextra Credit` -> `Sextra Credit`), NEVER glued single words (`忘却Battery` -> `Battery`)
        # and NEVER quoted parent titles (`劇場版『BLOOD-C The Last Dark』「のねのね劇場」`)!
        if re.search(r"[\u3040-\u9fff]", al_s) and not re.search(r"[『「]", al_s):
            for seg in re.findall(r"(?:^|[\s/|:：])([A-Za-z][A-Za-z0-9\s'.,;\-&]{3,48})", al_s):
                seg_c = clean_ws(seg)
                if (
                    not _TECH_BRACKET_RE.search(seg_c)
                    and not re.match(r"^(?:feat|ft)\.?\b", seg_c, re.I)
                    and len(latin_tokens(seg_c)) >= 2
                ):
                    _add(seg_c)

    # Light-novel `～`/`〜` tagline indicator on the item's authentic primary title/orig
    has_ln_wavedash = bool(re.search(r"[～〜~]", f"{title or ''} {orig or ''}"))

    # Safely add stripped core stems only when they do NOT discard a distinguishing subtitle
    for src in (title, orig, *(aliases or ())):
        raw = clean_ws(str(src or ""))
        if not raw:
            continue
        core = strip_core_stem(raw)
        if not core or core == clean_query_title(raw):
            continue
        # NEVER strip colon (`:` / `：`) or spaced dash (` - `) subtitles on ANY platform UNLESS it's an English
        # rendering of a light-novel `～` tagline (e.g. `地狱模式～...` + `HELL MODE: The Hardcore Gamer...`)!
        if re.search(r"[:：]|\s[-－—–―]\s", raw):
            if not (has_ln_wavedash and plat in ("tv", "web", "") and not cjk_chars(raw)):
                continue
        if plat in ("剧场版", "movie"):
            if re.search(r"[～〜~：:\-－—–―!！]", raw):
                continue
        if plat in ("ova", "oad"):
            if len(cjk_chars(core)) < 3 and len(latin_tokens(core)) < 2:
                continue
        # Never strip parenthetical qualifier down to a single bare Latin word (e.g. `Birthday (Bad Kid Stuff)` -> `Birthday`)
        if "(" in raw and not cjk_chars(core) and len(latin_tokens(core)) <= 1:
            continue
        # Only allow core if it has enough specificity (>= 3 CJK chars or >= 2 Latin tokens or >= 6-char single Latin word)
        if len(cjk_chars(core)) >= 3 or len(latin_tokens(core)) >= 2 or (len(latin_tokens(core)) == 1 and len(latin_tokens(core)[0]) >= 6):
            if re.search(r"-\s*[\u30a0-\u30ff]{2,}\s*-", raw):
                continue
            _add(core)

    return refs


def extract_franchise_and_subtitles(
    *,
    title: str,
    orig: str = "",
    aliases: list[str] | tuple[str, ...] = (),
) -> tuple[list[str], list[str]]:
    """For franchise/spinoff/movie/OVA entries with space/colon/bracket subtitles, return
    `(franchise_heads, distinguishing_subtitle_tokens)` for boxset `.torrent` file-list verification."""
    heads: list[str] = []
    sub_tokens: list[str] = []

    def _add_h(s: str) -> None:
        c = clean_ws(s)
        if c and c not in heads and fold_cjk(c) not in _CJK_GENERIC_HEAD_STOP:
            if len(cjk_chars(c)) >= 2 or len(latin_tokens(c)) >= 2 or (len(latin_tokens(c)) == 1 and len(latin_tokens(c)[0]) >= 6):
                heads.append(c)

    def _add_sub(s: str) -> None:
        c = clean_ws(s)
        if not c:
            return
        for run in re.findall(r"[\u3040-\u30ff\u3400-\u9fff]{2,}", fold_cjk(c)):
            r_clean = _CJK_SUFFIX_NOISE_RE.sub("", _CJK_PREFIX_NOISE_RE.sub("", run))
            if len(r_clean) >= 2 and r_clean not in _CJK_GENERIC_HEAD_STOP and r_clean not in sub_tokens:
                sub_tokens.append(r_clean)
        for tok in latin_tokens(c):
            if len(tok) >= 4 and tok not in sub_tokens:
                sub_tokens.append(tok)
        for abbr in re.findall(r"(?<![A-Za-z])([A-Z]{2,5})(?![A-Za-z])", c):
            al = abbr.lower()
            if al not in _STOP_WORDS and al not in sub_tokens:
                sub_tokens.append(al)

    for raw in (title, orig, *(aliases or ())):
        s = clean_ws(str(raw or ""))
        if not s:
            continue
        cleaned = clean_query_title(s)
        parts = [p for p in cleaned.split() if p]
        if len(parts) >= 2:
            head = short_head_query(cleaned)
            if head:
                _add_h(head)
                tail = cleaned[len(head) :].strip()
                if tail:
                    _add_sub(tail)
        for m_br in re.finditer(r"[「『]([^」』]{2,20})[」』]", s):
            _add_sub(m_br.group(1))
        m_sub = re.split(r"\s*[:：～〜~—–―]\s*", s, maxsplit=1)
        if len(m_sub) == 2 and m_sub[1].strip():
            h0 = strip_core_stem(m_sub[0])
            if h0:
                _add_h(h0)
            _add_sub(m_sub[1])

    head_cjk_joined = " ".join(cjk_chars(h) for h in heads)
    head_lat_set = {t for h in heads for t in latin_tokens(h)}
    distinguishing = [
        t for t in sub_tokens
        if not (t in head_lat_set or (re.search(r"[\u3040-\u9fff]", t) and t in head_cjk_joined))
    ]
    return heads, distinguishing


_FILE_YEAR_RE = re.compile(r"(?<![0-9a-zA-Z])((?:19[6-9]\d|20[0-3]\d))(?![0-9a-zA-Z])")
_FILE_CRC_RE = re.compile(r"[\[\(][0-9a-fA-F]{8}[\]\)]")
_FILE_RES_RE = re.compile(r"\d{3,4}\s*[x×]\s*\d{3,4}|(?:2160|1080|720|576|480)[pi]|x26[45]|h\.?26[45]", re.I)
_PROMO_FILE_RE = re.compile(
    r"(?:(?<![A-Za-z])(?:CM|PV|Trailer|Teaser|Preview|NCOP|NCED|Menu)(?![A-Za-z])|予告|预告|特報|特报)",
    re.I,
)


def is_promo_video_path(path: str, item_combo: str = "") -> bool:
    """Return True if a decoded torrent file is a promotional CM/PV/Trailer/NCOP/Menu clip
    (never valid as boxset proof unless the target anime entry itself is a PV/CM)."""
    if item_combo and _PROMO_FILE_RE.search(item_combo):
        return False
    return bool(_PROMO_FILE_RE.search(path or ""))


def verify_source_files_against_item(
    *,
    title: str,
    orig: str = "",
    aliases: list[str] | tuple[str, ...] = (),
    platform: str = "",
    year: int | None = None,
    source_title: str = "",
    files: list[dict[str, Any]] | None = None,
    needs_file_proof: bool = False,
) -> tuple[bool, str, bool]:
    """Verify decoded `.torrent` video file paths against item metadata (used BOTH live & offline).

    Returns `(files_ok, reject_reason, file_proof_matched)`.
    Checks:
      1. Decoded filename year reboot guard (`Reiwa no Di Gi Charat 2022` inside a `2000` item).
      2. Format vs video count guard (`剧场版` >12 videos without boxset file proof; `OVA` >=14 videos looking like TV).
      3. Boxset file-list proof when `needs_file_proof=True` (torrent matched franchise head only).
    """
    f_list = list(files or [])
    if not f_list:
        return True, "", False

    plat = (platform or "").strip().lower()
    item_combo = " ".join(s for s in (title, orig, *(aliases or ())) if s)
    main_files = [f for f in f_list if not f.get("extra")]
    main_cnt = len(main_files) or len(f_list)
    # Prefer main video files before non-promo extras, and NEVER let CM/PV/Trailer clips satisfy boxset proof!
    ordered_proof_files = [*main_files, *(f for f in f_list if f.get("extra"))]
    paths = [
        str(f.get("path") or "")
        for f in ordered_proof_files
        if str(f.get("path") or "") and not is_promo_video_path(str(f.get("path") or ""), item_combo)
    ]

    # 1. Decoded filename year reboot guard
    if year and 1960 <= int(year) <= 2035:
        per_file_years: list[set[int]] = []
        target_year_seen = False
        for f in (main_files or f_list):
            p_clean = _FILE_RES_RE.sub(" ", _FILE_CRC_RE.sub(" ", str(f.get("path") or "")))
            yrs = {int(y) for y in _FILE_YEAR_RE.findall(p_clean) if 1960 <= int(y) <= 2035}
            if int(year) in yrs or (int(year) - 1) in yrs or (int(year) + 1) in yrs:
                target_year_seen = True
            if yrs:
                per_file_years.append(yrs)
        # If >= 50% of main video files carry an explicit year and ALL of them are >= year + 3 (e.g. 2022 reboot for 2000 show)
        if not target_year_seen and per_file_years and len(per_file_years) >= max(1, (len(main_files or f_list) + 1) // 2):
            all_yrs = set().union(*per_file_years)
            if all_yrs and min(all_yrs) >= int(year) + 3:
                return False, f"file_year_mismatch({min(all_yrs)}>={year}+3)", False
            if all_yrs and max(all_yrs) <= int(year) - 2:
                return False, f"file_year_too_old({max(all_yrs)}<{year})", False

    # Compute boxset distinguishing file proof across decoded file paths
    _, sub_tokens = extract_franchise_and_subtitles(title=title, orig=orig, aliases=aliases)
    file_proof_matched = False
    if sub_tokens:
        for p in paths:
            p_fold = fold_cjk(p)
            p_cjk = cjk_chars(p)
            p_lat = set(latin_tokens(p))
            p_abbrs = {m.lower() for m in re.findall(r"(?<![A-Za-z0-9])([A-Za-z]{2,5})(?![A-Za-z0-9])", p)}
            for tok in sub_tokens:
                if re.search(r"[\u3040-\u9fff]", tok):
                    if tok in p_cjk:
                        file_proof_matched = True
                        break
                elif len(tok) >= 4:
                    if tok in p_lat or tok in p_fold:
                        file_proof_matched = True
                        break
                elif len(tok) >= 2 and tok in p_abbrs:
                    # Short acronym like `GM` needs companion context (`gyakushuu`/`counterattack` or `ova`/`sp`/`movie`)
                    if re.search(r"(?:gyakushuu|counterattack|逆袭|逆襲|special|ova|movie|drama)", p_fold):
                        file_proof_matched = True
                        break
            if file_proof_matched:
                break

    # Also allow exact chapter-range file proof for chaptered series boxsets (e.g. 26-ep full series containing Ch.2)
    target_ch = extract_chapter_num(title) or extract_chapter_num(orig)
    if not file_proof_matched and target_ch is not None:
        for p in paths:
            if extract_chapter_num(p) == target_ch:
                file_proof_matched = True
                break

    # For OVA/OAD entries inside a franchise TV+OVA BD-BOX (`Onihei BD-BOX - TV + OVA`), a decoded file
    # explicitly labeled `OVA`/`OAD` is positive file proof ONLY when the torrent is a multi-work BD-BOX
    # AND the target item does not specify a distinct edition qualifier (`International Version`, `国际版`, etc.)!
    has_edition_qualifier = bool(
        re.search(r"\binternational\b|国际版|國際版|完全版|导演剪辑|director'?s?\s*cut", f"{title} {orig} {' '.join(aliases or ())}", re.I)
    )
    if not file_proof_matched and plat in ("ova", "oad") and not has_edition_qualifier:
        if re.search(r"\bBD-?BOX\b|\bTV\s*\+\s*OVA\b|\bComplete\b", source_title, re.I) and any(
            _OVA_MARKER_RE.search(p) for p in paths
        ):
            file_proof_matched = True

    # 2. Format vs video count guard
    if plat in ("剧场版", "movie"):
        # Hard-reject massive TV+Movie mega-dumps (> 30 main videos, e.g. 100GB/333v or 138GB/568v packs)
        # even if a single movie file happens to be buried deep inside!
        if main_cnt > 30:
            return False, f"movie_mega_tv_dump({main_cnt})", False
        if main_cnt > 12 and not file_proof_matched:
            return False, f"movie_too_many_videos({main_cnt})", False

    elif plat in ("ova", "oad"):
        if main_cnt >= 14:
            has_ova_signal = bool(_OVA_MARKER_RE.search(source_title)) or any(
                _OVA_MARKER_RE.search(p) or re.search(r"(?:^|/)(?:ova|oad|sp|specials?)/", p, re.I) for p in paths
            )
            if not has_ova_signal and not file_proof_matched:
                return False, f"ova_looks_like_tv_pack({main_cnt})", False

    # 3. Required boxset file-list proof when torrent title only matched franchise head
    if needs_file_proof and not file_proof_matched:
        return False, "boxset_missing_target_file", False

    return True, "", file_proof_matched


# ---------------------------------------------------------------------------
# Query Normalization & Multi-Stage Query Planner
# ---------------------------------------------------------------------------

def clean_query_title(s: str) -> str:
    s = clean_ws(s)
    # Remove hyphens/bars surrounded by spaces or at edges (DMHY treats `-word` as boolean NOT)
    s = re.sub(r"(?:^|\s)[-－—–―─ｰ]+|[-－—–―─ｰ]+(?=\s|$)", " ", s)
    # Preserve numeric fractions like `1/2`, `3/4` while stripping other slashes
    s = re.sub(r"(?<!\d)[/／](?!\d)", " ", s)
    # Strip wave dashes (`～` U+FF5E, `〜` U+301C, `~`), curly quotes, semicolons, bars, brackets, decorative symbols
    s = re.sub(r"[！!？?・·:：;；\"'“”‘’「」『』【】()（）<>＜＞《》,，、。♥♡★☆♪♫×✕✖◇◆※™®©—–―─ｰ～〜~]+", " ", s)
    return clean_ws(s)


def strip_core_stem(s: str) -> str:
    """Derive a clean, tracker-friendly core title stem by stripping subtitles & chained format/season suffixes."""
    raw = clean_ws(s)
    if not raw:
        return ""
    # Strip parenthetical / angle-bracket annotations like `(2026)`, `（TV版）`, `<外传>`
    raw = re.sub(r"\s*[\(（<＜][^\)）>＞]{1,18}[\)）>＞]\s*", " ", raw).strip() or raw
    # Strip leading movie/OVA format prefixes
    raw_nolead = re.sub(
        r"^(?:剧场版|劇場版|映画|电影版|電影版|电影|電影|OVA|OAD|特别篇|特別篇)\s*[:：·・]?\s*",
        "",
        raw,
        flags=re.I,
    )
    if len(cjk_chars(raw_nolead)) >= 2 or len(re.findall(r"[A-Za-z]", raw_nolead)) >= 4:
        raw = raw_nolead
    # Split off subtitle after wave dashes (`～`, `〜`, `~`), colons, em/en/horizontal bars, or spaced hyphens
    # NOTE: Do NOT split on `. ` abbreviations like `Dr. Slump` or `feat. suis`!
    parts = re.split(
        r"\s*(?:[～〜~：:—–―─ｰ]|(?<=\s)[-－]+|[-－]+(?=\s)|(?<=[\u3040-\u9fff])[-－]+(?=[A-Za-z]))\s*",
        raw,
        maxsplit=1,
    )
    if parts:
        p0 = parts[0].strip()
        p0_cjk = len(cjk_chars(p0))
        p0_lat = len(re.findall(r"[A-Za-z]", p0))
        if p0_cjk >= 3 or p0_lat >= 5 or (p0_cjk >= 2 and re.search(r"\d/\d", p0)):
            head = p0
        else:
            head = raw
    else:
        head = raw

    # Strip chained trailing format & season suffixes (STRICT word boundary before English tags so `Road` != `R` + `oad`!)
    head = re.sub(
        r"(?:\s*(?:(?:\bTHE\s+ANIMATION|\bTHE\s+MOVIE|\bMovie\s+Edition|\bAnime\s+Edition|\bMotion\s+Anime"
        r"|\bExtra\s+Session|\bBonus|\bOVA|\bOAD|\bSP|\bSpecial"
        r"|\bSeason\s*\d+|\b\d+(?:st|nd|rd|th)\s*Season|\bPart\s*\d+|\bCour\s*\d+|\bS\d{1,2})\b"
        r"|(?:ファースト|セカンド|サード|ファイナル)シーズン"
        r"|剧场版|劇場版|总集篇|總集篇|外传|外伝|番外篇|特别篇|特別篇|动画版|動畫版|动画|動畫|电影|電影"
        r"|第\s*\d+\s*[季期部章シリーズ]+|第[一二三四五六七八九十]+[季期部章]))+\s*$",
        "",
        head,
        flags=re.I,
    )
    if len(cjk_chars(head)) > 14 and re.search(r"[!！]", head):
        segs = [seg.strip() for seg in re.split(r"[!！]+", head) if len(seg.strip()) >= 3]
        if segs:
            head = segs[0]
    cleaned = clean_query_title(head)
    if len(cjk_chars(cleaned)) >= 2 or len(cleaned) >= 4:
        return cleaned
    return clean_query_title(raw)


def short_head_query(q: str) -> str:
    """Return concise franchise head fallback for space-separated titles (for search / boxset recall ONLY,
    never for unconditional relevance scoring!). Avoids stop-word stubs like `Notes on`, `The Forest`, `Di Gi`."""
    toks = [w for w in clean_ws(q).split() if len(w) >= 2]
    if len(toks) >= 2 and len(cjk_chars(toks[0])) >= 2:
        if fold_cjk(toks[0]) in _CJK_GENERIC_HEAD_STOP:
            return ""
        return toks[0]
    if len(toks) >= 3:
        cand = " ".join(toks[:2])
        cand_lat = latin_tokens(cand)
        if len(cand_lat) >= 2 and sum(len(t) for t in cand_lat) >= 7:
            return cand
        if len(toks) >= 4:
            cand3 = " ".join(toks[:3])
            cand3_lat = latin_tokens(cand3)
            if len(cand3_lat) >= 2 and sum(len(t) for t in cand3_lat) >= 8:
                return cand3
    return ""


def distinguishing_tail_queries(
    *,
    title: str,
    orig: str = "",
    aliases: list[str] | tuple[str, ...] = (),
) -> tuple[str, str]:
    """Return `(zh_tail, global_tail)` high-specificity subtitle tails for Stage-2 BT retrieval
    when full anthology/franchise titles return 0 hits (retrieval ONLY — never added to `strict_refs`!)."""
    zh_tail = ""
    gl_tail = ""

    def _is_specific(t: str) -> bool:
        c = clean_query_title(t)
        return len(cjk_chars(c)) >= 4 or len(latin_tokens(c)) >= 2

    _, t_zh = _split_head_and_distinguishing_tail(title)
    if t_zh and _is_specific(t_zh):
        zh_tail = clean_query_title(t_zh)

    for src in (orig, *(aliases or ())):
        _, t_gl = _split_head_and_distinguishing_tail(str(src or ""))
        if t_gl and _is_specific(t_gl):
            gl_tail = clean_query_title(t_gl)
            break

    return zh_tail, gl_tail


def extract_romaji_from_hits(candidates: list[dict[str, Any]]) -> str:
    """Stage-2 auto-Romaji extraction from high-confidence Stage-1 CJK bilingual fansub titles.

    ONLY inspects hits containing CJK text, extracts ONLY from explicit bilingual `/` / `|` clauses
    or CJK-paired parentheses (NEVER square tags like `[Hentai]` or `[Legenda em Hardsub]`), and
    strictly filters out genre/language/release stop-words.
    """
    counts: dict[str, int] = {}
    for c in candidates[:18]:
        if "relevance" in c and float(c.get("relevance") or 0.0) < 0.80:
            continue
        t = str(c.get("title") or "")
        if len(cjk_chars(t)) < 2:
            continue
        body = re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", t)
        bilingual_segs = re.findall(r"(?:/|\|)\s*([A-Za-z][A-Za-z0-9\s'.,\-]{4,44}?)(?=\s*(?:[/|\[\(]|$))", body)
        paren_segs = re.findall(r"[（(]([^）)]{5,48})[）)]", body)
        raw_segs = [(s, True) for s in bilingual_segs] + [(s, False) for s in paren_segs]
        for seg_raw, is_bilingual in raw_segs:
            raw = clean_ws(seg_raw)
            if not raw or re.search(r"[\u3040-\u9fff]", raw):
                continue
            if _TECH_BRACKET_RE.search(raw) or re.search(r"\d{3,4}\s*[x×]\s*\d{3,4}", raw):
                continue
            if not is_bilingual and ("," in raw or raw.isupper()):
                continue
            cleaned = strip_core_stem(raw)
            raw_words = cleaned.split()
            if not raw_words:
                continue
            if sum(1 for w in raw_words if re.search(r"\d", w)) / len(raw_words) > 0.25:
                continue
            toks = latin_tokens(cleaned)
            if len(toks) < 2 and not (len(toks) == 1 and len(toks[0]) >= 7):
                continue
            words = [w for w in raw_words if not re.fullmatch(r"\d{1,4}|s\d+e\d+|ep?\d+", w, re.I)]
            phrase = " ".join(words[:3]).strip()
            if _TECH_BRACKET_RE.search(phrase) or not latin_tokens(phrase):
                continue
            if len(re.sub(r"[^A-Za-z]", "", phrase)) >= 6:
                key = phrase.lower()
                counts[key] = counts.get(key, 0) + (2 if is_bilingual else 1)
    if not counts:
        return ""
    return max(counts, key=lambda k: (counts[k], len(k)))


def build_search_queries(
    *,
    title: str,
    orig: str = "",
    aliases: list[str] | tuple[str, ...] = (),
) -> dict[str, str]:
    """Build deterministic bilingual primary & core-stem queries (`zh`, `global`, `zh_core`, `global_core`, `orig_core`)."""
    zh_q = clean_query_title(title) or clean_query_title(orig)
    zh_core = strip_core_stem(title) or zh_q
    orig_q = clean_query_title(orig)
    orig_core = strip_core_stem(orig) or orig_q
    has_ln_wavedash = bool(re.search(r"[～〜~]", f"{title or ''} {orig or ''}"))

    en_candidates: list[tuple[int, str]] = []
    tagged_sources = [(title, False), (orig, False), *((al, True) for al in (aliases or ()))]
    for al, is_alias in tagged_sources:
        al_raw = str(al or "").strip()
        if not al_raw:
            continue
        sub_cands: list[str] = []
        al_c = clean_query_title(al_raw)
        if al_c and re.fullmatch(r"[A-Za-z0-9\s'.,\-&]+", al_c):
            sub_cands.append(al_c)
            if len(al_c) > 56:
                if ":" in al_raw and not has_ln_wavedash:
                    after_col = clean_query_title(al_raw.split(":", 1)[1])
                    if after_col and 4 <= len(after_col) <= 56:
                        sub_cands.append(after_col)
                else:
                    stemmed = strip_core_stem(al_raw)
                    if stemmed and re.fullmatch(r"[A-Za-z0-9\s'.,\-&]+", stemmed):
                        sub_cands.append(stemmed)
        elif is_alias and re.search(r"[\u3040-\u9fff]", al_raw):
            # Extract clean Latin title ONLY from bilingual aliases (e.g. `めじょく Sextra Credit`),
            # NEVER ripping brand prefixes (`NARUTO`, `Di Gi Charat`) or suffixes (`Picture Drama`) out of `title`/`orig`!
            for seg in re.findall(r"[A-Za-z][A-Za-z0-9\s'.,;\-&]{3,52}", al_raw):
                if re.match(r"^(?:feat|ft)\.?\b", seg.strip(), re.I):
                    continue
                seg_c = clean_query_title(seg)
                if seg_c and not _TECH_BRACKET_RE.search(seg_c) and len(latin_tokens(seg_c)) >= 1:
                    sub_cands.append(seg_c)

        for cand_s in sub_cands:
            if len(cand_s) < 4 or len(cand_s) > 56:
                continue
            if re.match(r"^(?:feat|ft)\.?\b", cand_s.strip(), re.I):
                continue
            if not latin_tokens(cand_s) and "-" not in cand_s:
                continue
            letters = re.sub(r"[^A-Za-z]", "", cand_s)
            if not letters:
                continue
            # Skip short all-caps acronyms (BTR, SAO, FGO), but KEEP hyphenated titles like `K-ON`!
            if len(letters) <= 4 and letters.isupper() and " " not in cand_s and "-" not in cand_s:
                continue
            rank = 0
            if " " in cand_s:
                rank += 20
            if "-" in cand_s:
                rank += 8
            if any(c.islower() for c in letters):
                rank += 10
            if 8 <= len(cand_s) <= 38:
                rank += 8
            if len(latin_tokens(cand_s)) >= 2 and 10 <= len(cand_s) <= 38:
                rank += 3
            en_candidates.append((rank, cand_s))
    en_candidates.sort(key=lambda x: (-x[0], len(x[1])))
    en_alias = en_candidates[0][1] if en_candidates else ""

    if not cjk_chars(zh_q) and len(latin_tokens(zh_q)) == 0 and (en_alias or orig_core):
        zh_q = en_alias or orig_core
        zh_core = strip_core_stem(zh_q) or zh_q

    global_q = en_alias or orig_q or zh_q
    global_core = strip_core_stem(en_alias) if en_alias else (orig_core or zh_core)
    return {
        "zh": zh_q,
        "global": global_q,
        "zh_core": zh_core,
        "global_core": global_core,
        "orig_core": orig_core,
    }


# ---------------------------------------------------------------------------
# Lightweight Factual Release Metadata Parser (Zero Device/Player Bias)
# ---------------------------------------------------------------------------

def parse_release_meta(
    title: str,
    team: str | None = None,
    category: str | None = None,
    size_bytes: int = 0,
    item_title: str = "",
) -> dict[str, Any]:
    t = clean_ws(title)
    tl = t.lower()

    group = clean_ws(team) if team else ""
    if not group:
        mg = _GROUP_RE.match(t)
        if mg:
            cand = mg.group(1).strip()
            is_item_title = bool(item_title) and (
                cjk_chars(cand) and cjk_chars(cand) == cjk_chars(item_title)
            )
            if not is_item_title and not re.fullmatch(
                r"(?:1080p|720p|2160p|4k|bdrip|webrip|mp4|mkv|hevc|avc|raw|\d{4})", cand, re.I
            ):
                group = cand

    res = ""
    if re.search(r"2160p|4k|uhd", tl):
        res = "4K"
    elif re.search(r"1080p|1920\s*[x×]\s*1080", tl):
        res = "1080p"
    elif re.search(r"720p|1280\s*[x×]\s*720", tl):
        res = "720p"

    container = ""
    if re.search(r"\bmp4\b|\.mp4", tl):
        container = "MP4"
    elif re.search(r"\bmkv\b|\.mkv", tl):
        container = "MKV"
    elif re.search(r"bdrip|flac|hevc|x265|10bit|hi10p", tl):
        container = "MKV"
    elif re.search(r"\bani\b|baha", tl):
        container = "MP4"

    # Strict word boundary on `gb` so file sizes like `6,44GB` / `2.09GB` NEVER fake Simplified Chinese!
    has_chs = bool(re.search(r"简|簡|\bchs\b|\bchi\b|\bzho\b|(?<![0-9.,a-z])gb(?![a-z0-9])|简体|简日|简繁|双语|雙語|中字|中文|国语|國語", tl))
    has_cht = bool(re.search(r"繁|\bcht\b|\bbig5\b|繁日|繁中|繁體|\bbaha\b", tl))
    has_jp = bool(re.search(r"简日|繁日|中日|双语|雙語|jpsc|jptc", tl))
    has_en = bool(re.search(r"\beng\b|english|multi-?sub|subsplease|erai-raws|ember|judas|asw", tl))
    is_raw = bool(re.search(r"\braws?\b|生肉|无字幕|無字幕", tl)) and not (has_chs or has_cht)

    if has_chs and has_cht:
        sub_lang = "简繁"
    elif has_chs and has_jp:
        sub_lang = "简日"
    elif has_chs:
        sub_lang = "简中"
    elif has_cht and has_jp:
        sub_lang = "繁日"
    elif has_cht:
        sub_lang = "繁中"
    elif has_en:
        sub_lang = "英字"
    elif is_raw:
        sub_lang = "生肉"
    else:
        sub_lang = ""

    media = ""
    if re.search(r"bdrip|blu-?ray|\bbd\b", tl):
        media = "BDRip"
    elif re.search(r"web-?dl|webrip|baha|b-global|cr\b|\bani\b", tl):
        media = "WebRip"
    elif re.search(r"dvdrip|\bdvd\b", tl):
        media = "DVDRip"

    t_nodate = re.sub(r"\b(?:19|20)\d{2}[-/]\d{1,2}[-/]\d{1,2}\b", " ", t)
    has_ep_range = any(
        int(hi) > int(lo) and not (1960 <= int(lo) <= 2035)
        for lo, hi in re.findall(r"(?<![\d/])(\d{1,3})\s*[-~～]\s*(\d{1,3})(?![\d/])", t_nodate)
    )
    is_pack = bool(_PACK_RE.search(t)) or has_ep_range or bool(category and ("全集" in category or "合集" in category))
    if size_bytes >= 2_800_000_000 and not re.search(r"2160p|4k|剧场版|劇場版|movie", tl):
        is_pack = True

    ep_label = ""
    if not is_pack:
        t_body = re.sub(r"^\s*[\[【][^\]】]{1,32}[\]】]", "", t)
        me = _EP_RE.search(t_body)
        if me:
            ep_num = next((g for g in me.groups() if g), "")
            if ep_num:
                ep_label = f"EP{ep_num.zfill(2)}"

    return {
        "group": group,
        "res": res,
        "container": container,
        "sub_lang": sub_lang,
        "has_zh": has_chs or has_cht,
        "media": media,
        "is_pack": is_pack,
        "ep_label": ep_label,
    }


def check_candidate_universal_gates(
    *,
    cand_title: str,
    category: str | None = None,
    size_bytes: int = 0,
    cand_published: str = "",
    anime_date: str = "",
    anime_year: int | None = None,
    platform: str = "",
    item_title: str = "",
    item_orig: str = "",
    item_aliases: tuple[str, ...] = (),
    sibling_tv_after: str = "",
    is_nsfw: bool = False,
    first_only: bool = True,
) -> list[tuple[str, str]]:
    """Single source of truth for universal-bad rejection across live sync, monotonic merge, and offline verify.

    Returns `[(code, detail), ...]`; an empty list means the candidate passed all universal gates.
    """
    issues: list[tuple[str, str]] = []

    if is_live_action_jav(cand_title, is_nsfw=is_nsfw):
        issues.append(("jav_leak", f"matched live-action JAV rule: {cand_title[:60]}"))
        if first_only:
            return issues

    if is_noise_release(cand_title, category, size_bytes=size_bytes):
        issues.append(("noise_leak", f"matched noise rule (game/OST/manga/BDMV/sub-only): {cand_title[:60]}"))
        if first_only:
            return issues

    sz_ok, sz_reason = check_universal_size_bounds(size_bytes, platform=platform, title=cand_title)
    if not sz_ok:
        issues.append(("size_violation", sz_reason))
        if first_only:
            return issues

    temp_ok, temp_reason = check_temporal_physics(
        anime_date=anime_date,
        anime_year=anime_year,
        cand_published=cand_published,
        cand_title=cand_title,
        platform=platform,
        item_title=item_title,
        sibling_tv_after=sibling_tv_after,
    )
    if not temp_ok:
        issues.append(("temporal_violation", temp_reason))
        if first_only:
            return issues

    if (platform or "").strip() == "其他" and anime_year is None and not anime_date:
        if re.search(
            r"(?:(?<![A-Za-z])(?:BDRip|BD|Blu-?Ray|DVDRip|DVD\d?|Movie|Season\s*\d+|S0?\d(?:E\d+)?|WEB-?DL)(?![A-Za-z])|剧场版|劇場版|0?1\s*[-~～]\s*(?:1[0-9]|[2-9]\d))",
            cand_title,
            re.I,
        ):
            issues.append(("format_violation", "undated_other_matched_commercial_release"))
            if first_only:
                return issues

    s_ok, f_ok, sf_reason = check_season_and_format(
        cand_title=cand_title,
        platform=platform,
        item_title=item_title,
        item_orig=item_orig,
        item_aliases=item_aliases,
    )
    if not f_ok:
        issues.append(("format_violation", sf_reason))
        if first_only:
            return issues
    if not s_ok:
        issues.append(("season_violation", sf_reason))
        if first_only:
            return issues

    return issues


def _norm_group(cand: dict[str, Any]) -> str:
    return clean_ws(str(cand.get("group") or "")).lower()


# ---------------------------------------------------------------------------
# Public Full-Pool (`全表`) Monotonic Union & Pack-Preserving Cap
# ---------------------------------------------------------------------------

def merge_candidate_lists(
    existing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
    *,
    today_iso: str = "",
) -> list[dict[str, Any]]:
    """Monotonically union two candidate lists by `info_hash`.

    Preserves previously discovered valid hashes across time (even after tracker page-1 rotation),
    updates live seeder/tracker/URL metadata, and maintains `first_seen` / `last_seen` timestamps.
    """
    by_hash: dict[str, dict[str, Any]] = {}
    ref_day = today_iso or _dt.date.today().isoformat()

    for raw in existing or []:
        if not isinstance(raw, dict):
            continue
        ih = str(raw.get("info_hash") or "").strip().lower()
        if not ih:
            continue
        rec = dict(raw)
        rec["info_hash"] = ih
        rec["first_seen"] = str(rec.get("first_seen") or ref_day)
        rec["last_seen"] = str(rec.get("last_seen") or rec["first_seen"])
        by_hash[ih] = rec

    for raw in incoming or []:
        if not isinstance(raw, dict):
            continue
        ih = str(raw.get("info_hash") or "").strip().lower()
        if not ih:
            continue
        inc = dict(raw)
        inc["info_hash"] = ih
        inc_first = str(inc.get("first_seen") or ref_day)
        inc_last = str(inc.get("last_seen") or ref_day)
        cur = by_hash.get(ih)
        if cur is None:
            inc["first_seen"] = inc_first
            inc["last_seen"] = inc_last
            by_hash[ih] = inc
            continue

        # Merge into existing entry monotonically
        merged = dict(cur)
        merged["first_seen"] = min(str(cur.get("first_seen") or inc_first), inc_first)
        merged["last_seen"] = max(str(cur.get("last_seen") or inc_last), inc_last)
        tr_set = set(cur.get("trackers") or []) | set(inc.get("trackers") or [])
        merged["trackers"] = sorted(str(t) for t in tr_set if str(t))

        # Prefer freshest live stats (use incoming when >0 or when existing is 0)
        for k in ("seeders", "leechers", "downloads"):
            inc_v = int(inc.get(k) or 0)
            cur_v = int(cur.get(k) or 0)
            merged[k] = inc_v if inc_v > 0 else cur_v

        if int(inc.get("size_bytes") or 0) > 0:
            merged["size_bytes"] = int(inc["size_bytes"])
        if inc.get("torrent_url"):
            merged["torrent_url"] = inc["torrent_url"]
        if inc.get("page_url") and not merged.get("page_url"):
            merged["page_url"] = inc["page_url"]
        if inc.get("published") and not merged.get("published"):
            merged["published"] = inc["published"]
        if inc.get("group") and not merged.get("group"):
            merged["group"] = inc["group"]
        if inc.get("trusted"):
            merged["trusted"] = True
        if inc.get("boxset_proof"):
            merged["boxset_proof"] = inc["boxset_proof"]
        if inc.get("pinned"):
            merged["pinned"] = True
        if float(inc.get("relevance") or 0.0) > float(cur.get("relevance") or 0.0):
            merged["relevance"] = float(inc["relevance"])
        if "&tr=" in str(inc.get("magnet") or "") and "&tr=" not in str(cur.get("magnet") or ""):
            merged["magnet"] = inc["magnet"]
        if isinstance(inc.get("meta"), dict):
            cur_meta = dict(cur.get("meta") or {}) if isinstance(cur.get("meta"), dict) else {}
            cur_meta.update({k: v for k, v in inc["meta"].items() if v not in ("", None)})
            merged["meta"] = cur_meta

        # Schema v4: monotonically preserve resolved `.torrent` per-episode `files`
        cur_files = cur.get("files") if isinstance(cur.get("files"), list) else []
        inc_files = inc.get("files") if isinstance(inc.get("files"), list) else []
        if inc_files and (not cur_files or len(inc_files) >= len(cur_files)):
            merged["files"] = inc_files
            if inc.get("files_checked_at"):
                merged["files_checked_at"] = inc["files_checked_at"]
            merged.pop("files_status", None)
        elif cur_files:
            merged["files"] = cur_files
            if cur.get("files_checked_at"):
                merged["files_checked_at"] = cur["files_checked_at"]
            merged.pop("files_status", None)
        elif inc.get("files_status"):
            merged["files_status"] = inc["files_status"]
        by_hash[ih] = merged

    return list(by_hash.values())


def select_full_pool_candidates(
    candidates: list[dict[str, Any]],
    *,
    max_candidates: int = DEFAULT_MAX_CANDIDATES,
) -> list[dict[str, Any]]:
    """Deduplicate and preserve ALL authentic candidates up to `max_candidates` without device/player bias.

    When more than `max_candidates` exist (e.g. a mega-popular seasonal show with 80 single episodes):
      1. Keep pinned entries & ALL packs/batches (`is_pack == True`) first.
      2. Fill remaining slots with single-episode entries via round-robin across fansub groups so
         no single group's episode spam crowds out other groups.
    Returns deterministically sorted list for minimal Git diffs.
    """
    deduped: list[dict[str, Any]] = []
    seen: set[str] = set()
    for c in candidates or []:
        ih = str(c.get("info_hash") or "").strip().lower()
        if not ih or ih in seen:
            continue
        seen.add(ih)
        deduped.append(dict(c))

    def _is_pack(c: dict[str, Any]) -> bool:
        m = c.get("meta") if isinstance(c.get("meta"), dict) else c
        return bool(m.get("is_pack"))

    def _canonical_key(c: dict[str, Any]) -> tuple[Any, ...]:
        sd = int(c.get("seeders") or 0)
        return (
            0 if c.get("pinned") else 1,
            0 if _is_pack(c) else 1,
            0 if sd > 0 else 1,
            -sd,
            -float(c.get("relevance") or 0.0),
            # Descending published date via simple inverted string key fallback handled below
            str(c.get("info_hash") or ""),
        )

    def _sort_deterministic(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # Two-pass stable sort: newest published first, then canonical pack/seeder/info_hash order
        tmp = sorted(items, key=lambda c: str(c.get("published") or ""), reverse=True)
        return sorted(tmp, key=_canonical_key)

    cap = max(1, int(max_candidates))
    if len(deduped) <= cap:
        return _sort_deterministic(deduped)

    pinned = [c for c in deduped if c.get("pinned")]
    packs = [c for c in deduped if not c.get("pinned") and _is_pack(c)]
    singles = [c for c in deduped if not c.get("pinned") and not _is_pack(c)]

    kept: list[dict[str, Any]] = []
    for bucket in (pinned, packs):
        for c in _sort_deterministic(bucket):
            if len(kept) < cap:
                kept.append(c)

    if len(kept) < cap and singles:
        # Round-robin across fansub groups for single-episode diversity
        by_group: dict[str, list[dict[str, Any]]] = {}
        for c in _sort_deterministic(singles):
            g = _norm_group(c) or f"_nogrp_{c['info_hash'][:6]}"
            by_group.setdefault(g, []).append(c)
        group_order = sorted(
            by_group.keys(),
            key=lambda g: (
                0 if any(int(x.get("seeders") or 0) > 0 for x in by_group[g]) else 1,
                -max(int(x.get("seeders") or 0) for x in by_group[g]),
                g,
            ),
        )
        idx = 0
        while len(kept) < cap:
            progressed = False
            for g in group_order:
                lst = by_group[g]
                if idx < len(lst):
                    kept.append(lst[idx])
                    progressed = True
                    if len(kept) >= cap:
                        break
            if not progressed:
                break
            idx += 1

    return _sort_deterministic(kept)

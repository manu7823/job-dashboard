SKILLS = {
 # brand
 "brand_strategy":   {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]strateg\w*", r"\bmarkenstrateg\w*"]},
 "brand_management": {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]management\b", r"\bmarkenf(?:ü|ue)hrung\b",
     r"\bmarkenmanagement\b"]},
 "brand_positioning": {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]positioning\b", r"\bmarkenpositionierung\b"]},
 "brand_identity":   {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]identity\b", r"\bmarkenidentit(?:ä|ae)t\b",
     r"\bcorporate[\s\-](?:identity|design)\b"]},
 "brand_awareness":  {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]awareness\b", r"\bmarkenbekanntheit\b"]},
 "brand_activation": {"cat": "brand", "aliases": [
     r"\bbrand[\s\-](?:activation|experience)s?\b",
     r"\bmarkenaktivierung\w*", r"\bmarkenerlebnis\w*"]},
 "brand_comms":      {"cat": "brand", "aliases": [
     r"\bbrand[\s\-]communications?\b", r"\bmarkenkommunikation\b"]},
 "storytelling":     {"cat": "brand", "aliases": [
     r"\bstorytelling\b"]},

 # strategy and research
 "campaigns":        {"cat": "strategy", "aliases": [
     r"\bcampaign[\s\-](?:management|planning)\b",
     r"\bmarketingkampagnen?\b",
     r"\bkampagnen(?:management|planung|steuerung)\b",
     r"\b(?:marketing|360[\s°\-]*(?:grad)?)[\s\-](?:campaigns?|kampagnen?)\b"]},
 "go_to_market":     {"cat": "strategy", "aliases": [
     r"\bgo[\s\-]to[\s\-]market\b", r"\bgtm[\s\-]strateg\w*",
     r"\bproduct launch(?:es)?\b", r"\bprodukteinf(?:ü|ue)hrung\w*"]},
 "market_research":  {"cat": "strategy", "aliases": [
     r"\bmarket research\b", r"\bmarktforschung\w*",
     r"\bmarktanalysen?\b"]},
 "consumer_insights": {"cat": "strategy", "aliases": [
     r"\b(?:consumer|customer|shopper)[\s\-]insights?\b"]},
 "budgeting":        {"cat": "strategy", "aliases": [
     r"\bbudgetverantwortung\b", r"\bbudget(?:planung|steuerung)\b",
     r"\b(?:marketing[\s\-])?budget (?:management|responsibility)\b"]},

 # channels
 "social_media":     {"cat": "channel", "aliases": [
     r"\bsocial[\s\-]?media\b"]},
 "influencer":       {"cat": "channel", "aliases": [
     r"\binfluencer\w*"]},
 "content_marketing": {"cat": "channel", "aliases": [
     r"\bcontent[\s\-]?marketing\b",
     r"\bcontent[\s\-]?(?:creation|strateg\w*|erstellung)\b"]},
 "email_marketing":  {"cat": "channel", "aliases": [
     r"\be-?mail[\s\-]?marketing\b", r"\bnewsletter\w*"]},
 "seo":              {"cat": "channel", "aliases": [r"\bseo\b"]},
 # bare "sea" is also the ocean
 "sea":              {"cat": "channel", "aliases": [
     r"(?<=seo/)sea\b", r"(?<=seo / )sea\b", r"(?<=seo & )sea\b",
     r"(?<=seo, )sea\b", r"(?<=seo und )sea\b",
     r"(?<=seo and )sea\b",
     r"\bsea[\s\-](?:manager|kampagnen?|campaigns?)\b",
     r"\bsearch engine advertising\b",
     r"\bsuchmaschinenwerbung\b"]},
 "performance":      {"cat": "channel", "aliases": [
     r"\bperformance[\s\-]?marketing\b",
     r"\bpaid[\s\-](?:media|social|search)\b"]},
 "pr":               {"cat": "channel", "aliases": [
     r"\bpublic relations\b", r"\bpressearbeit\b",
     r"(?<![\w.])pr(?=[\s\-](?:arbeit|manager|agentur|strateg))"]},
 "events":           {"cat": "channel", "aliases": [
     r"\bevent[\s\-]?(?:marketing|management|planung)\b",
     r"\bmessen und events\b", r"\btrade shows?\b"]},
 "trade_marketing":  {"cat": "channel", "aliases": [
     r"\b(?:trade|shopper)[\s\-]?marketing\b",
     r"\bhandelsmarketing\b", r"\bpoint of sale\b"]},
 "retail_media":     {"cat": "channel", "aliases": [
     r"\bretail[\s\-]media\b"]},
 "ecommerce":        {"cat": "channel", "aliases": [
     r"\be-?commerce\b"]},
 "instagram":        {"cat": "channel", "aliases": [r"\binstagram\b"]},
 "tiktok":           {"cat": "channel", "aliases": [r"\btik[\s\-]?tok\b"]},

 # tools
 "crm":              {"cat": "tool", "aliases": [r"\bcrm\b"]},
 "marketing_automation": {"cat": "tool", "aliases": [
     r"\bmarketing[\s\-]?automation\b",
     r"\bmarketing[\s\-]?automatisierung\b"]},
 "hubspot":          {"cat": "tool", "aliases": [r"\bhubspot\b"]},
 "salesforce":       {"cat": "tool", "aliases": [r"\bsalesforce\b"]},
 "mailchimp":        {"cat": "tool", "aliases": [
     r"\bmailchimp\b", r"\bklaviyo\b", r"\bbrevo\b"]},
 "google_ads":       {"cat": "tool", "aliases": [
     r"\bgoogle[\s\-]?ad(?:s|words)\b"]},
 "meta_ads":         {"cat": "tool", "aliases": [
     r"\b(?:meta|facebook)[\s\-](?:ads|business)\b"]},
 "google_analytics": {"cat": "tool", "aliases": [
     r"\bgoogle[\s\-]analytics\b", r"\bga4\b"]},
 "adobe_cc":         {"cat": "tool", "aliases": [
     r"\badobe (?:creative|cc|photoshop|indesign|illustrator)\b",
     r"\bcreative (?:cloud|suite)\b",
     r"\bphotoshop\b", r"\bindesign\b"]},
 "canva":            {"cat": "tool", "aliases": [r"\bcanva\b"]},
 "figma":            {"cat": "tool", "aliases": [r"\bfigma\b"]},
 "cms":              {"cat": "tool", "aliases": [
     r"\bcms\b", r"\bwordpress\b", r"\btypo3\b",
     r"\bcontent[\s\-]management[\s\-]system\w*"]},
 "shopify":          {"cat": "tool", "aliases": [
     r"\bshopify\b", r"\bshopware\b"]},
 "nielsen":          {"cat": "tool", "aliases": [
     r"\bnielsen(?:iq)?\b", r"\bcircana\b"]},
 # bare "excel" is also an English verb
 "excel":            {"cat": "tool", "aliases": [
     r"\b(?:ms|microsoft)[\s\-]excel\b",
     r"\bexcel[\s\-]?(?:kenntnisse|skills)\b"]},
 "powerpoint":       {"cat": "tool", "aliases": [r"\bpowerpoint\b"]},

 # ai
 "genai":            {"cat": "ai", "aliases": [
     r"\bgen[\s\-]?ai\b", r"\bgenerative[rn]? (?:ai|ki)\b",
     r"\bchatgpt\b", r"\bmidjourney\b",
     r"\b(?:ai|ki)[\s\-]tools?\b"]},
}


CATEGORY = {k: v["cat"] for k, v in SKILLS.items()}

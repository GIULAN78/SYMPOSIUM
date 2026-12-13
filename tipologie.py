_ELENCO = [
    ("Serate e compagnia", [
        ("convivio-estia", "Convivio di Estia", "🔥", "Cena tra amici, semplice e senza pretese.", False),
        ("xenia", "Xenia", "🏺", "Per chi è da poco in città: l'ospitalità prima di tutto.", False),
        ("baccanale", "Baccanale", "🍇", "Serata scatenata: musica, brindisi e feste goliardiche.", False),
        ("consesso-afrodite", "Consesso di Afrodite", "🌹", "Per single in cerca di nuovi incontri.", False),
        ("sissizio", "Sissizio", "🛡️", "Cena tra compagni, colleghi o squadra: ognuno contribuisce.", False),
    ]),
    ("Muse e cultura", [
        ("calliope", "Invitato di Calliope", "✒️", "Letteratura, poesia e libri.", False),
        ("talia", "Invitato di Talia", "🎭", "Teatro, cinema e cabaret.", False),
        ("euterpe", "Coro di Euterpe", "🎶", "Musica e karaoke.", False),
        ("clio", "Invitato di Clio", "🏛️", "Storia e geopolitica.", False),
        ("urania", "Invitato di Urania", "🔭", "Scienza, stelle e divulgazione.", False),
    ]),
    ("Sfide e giochi", [
        ("agone", "Agone", "⚔️", "Sfide e competizioni amichevoli.", False),
        ("palamede", "Tavola di Palamede", "🎲", "Giochi da tavolo e di strategia.", False),
        ("delfi", "Oracolo di Delfi", "🔮", "Quiz, enigmi e cene con delitto.", False),
        ("eracle", "Fatiche di Eracle", "💪", "Sport, natura, trekking e partite da guardare insieme.", False),
    ]),
    ("Mensa e territorio", [
        ("dioniso", "Libagione di Dioniso", "🍷", "Vino e degustazioni.", False),
        ("demetra", "Mensa di Demetra", "🌾", "Cucina tipica e regionale.", False),
        ("eos", "Aurora di Eos", "🌅", "Colazioni, brunch e aperitivi.", False),
        ("agora", "Agorà", "🗣️", "Networking e incontri di lavoro.", False),
        ("ermes-lingua", "Lingua di Ermes", "🌍", "Scambio linguistico.", False),
    ]),
    ("Banchetti degli dei ⭐", [
        ("olimpo", "Banchetto sull'Olimpo", "⛰️", "Il banchetto degli dei, riservato ai Premium.", True),
    ]),
]

# Tipi non più proposti nella scelta, ma mantenuti per i banchetti già creati.
_NASCOSTE = [
    ("saturnali", "Saturnali", "🎁", "Festa goliardica con allegria e piccoli doni.", False, "Serate e compagnia"),
    ("convito-olimpia", "Convito ad Olimpia", "🏅", "Cena tra compagni di squadra.", False, "Serate e compagnia"),
    ("parnaso", "Banchetto sul Parnaso", "📚", "Libri, arte e dibattiti.", False, "Muse e cultura"),
    ("melpomene", "Invitato di Melpomene", "🎬", "Teatro e cinema.", False, "Muse e cultura"),
    ("atena", "Sfida di Atena", "🦉", "Giochi di strategia.", False, "Sfide e giochi"),
    ("edipo", "Indagine di Edipo", "🧩", "Cena con delitto e giochi di mistero.", False, "Sfide e giochi"),
    ("ermes-tregua", "Tregua di Ermes", "📵", "Serata senza telefoni: si parla guardandosi negli occhi.", False, "Sfide e giochi"),
    ("pandora", "Dono di Pandora", "🎀", "Scambio di un piccolo dono.", False, "Sfide e giochi"),
    ("ambrosia", "Ambrosia e Nettare", "🍯", "Brunch e aperitivi.", False, "Mensa e territorio"),
    ("artemide", "Convivio di Artemide", "🏹", "Natura, trekking e animali.", False, "Mensa e territorio"),
    ("ade", "Banchetto di Ade", "🕯️", "Cena al buio.", False, "Mensa e territorio"),
    ("immortali", "Simposio degli Immortali", "👑", "Cene di gala per pochi.", True, "Banchetti degli dei ⭐"),
    ("zeus", "Convito di Zeus", "⚡", "Serate di alto livello.", True, "Banchetti degli dei ⭐"),
]

GRUPPI = []
TIPOLOGIE = []
for _gruppo, _voci in _ELENCO:
    _lista = []
    for _slug, _nome, _emoji, _descr, _esclusiva in _voci:
        _t = {"slug": _slug, "nome": _nome, "emoji": _emoji, "descrizione": _descr,
              "esclusiva": _esclusiva, "gruppo": _gruppo}
        _lista.append(_t)
        TIPOLOGIE.append(_t)
    GRUPPI.append((_gruppo, _lista))
for _slug, _nome, _emoji, _descr, _esclusiva, _gruppo in _NASCOSTE:
    TIPOLOGIE.append({"slug": _slug, "nome": _nome, "emoji": _emoji, "descrizione": _descr,
                      "esclusiva": _esclusiva, "gruppo": _gruppo, "nascosta": True})
TIPOLOGIE_PER_SLUG = {_t["slug"]: _t for _t in TIPOLOGIE}

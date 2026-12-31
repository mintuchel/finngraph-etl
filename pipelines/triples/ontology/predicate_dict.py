PREDICATE_DICT: dict = {
    "OWNS_STAKE_IN": {
        "description": "Subject holds an equity stake (shares) in the object company, stated explicitly in the text — a minority stake, a stake bought in a capital increase, or a stake held as a parent/affiliate. Funding, loans or cooperation without equity are NOT this relation. If the subject obtains ownership or control, use ACQUIRES instead. A sentence that only reports selling or disposing of a stake (지분 매각, 처분, 블록딜) is NOT evidence of holding it — use a sentence that says the subject holds the stake, or still holds one after the sale.",
        "irreflexive": True,
        "arguments": {
            "holder": {
                "types": ["COMPANY"],
                "description": "Holder of the stake",
                "required": True,
            },
            "company_held": {
                "types": ["COMPANY"],
                "description": "Company whose shares are held",
                "required": True,
            },
        },
    },
    "ACQUIRES": {
        "description": "Subject obtains ownership or control of the object company. This also covers a merger (합병) in which the subject absorbs the object, and the object becoming the subject's subsidiary or affiliate (자회사·계열사 편입) as a result of the deal. For a stake without control, use OWNS_STAKE_IN instead.",
        "irreflexive": True,
        "arguments": {
            "acquirer": {
                "types": ["COMPANY"],
                "description": "Acquirer",
                "required": True,
            },
            "company_being_acquired": {
                "types": ["COMPANY"],
                "description": "Company being acquired",
                "required": True,
            },
        },
    },
    "SUPPLIES_TO": {
        "description": "Supplier provides goods or performs a service that the recipient uses in its own operations or products: products, materials, parts, equipment, energy, software or solutions delivered for use, or contracted work (construction, contract manufacturing, logistics). This also covers signing a supply contract or winning a supply order/bid (수주) to provide the item — treat those as SUPPLIES_TO as well. NOT a supply: transferring or licensing technology, patents or know-how (기술이전, 라이선스, 기술수출) — the recipient receives a right or capability and the supplier delivers nothing afterwards; selling an asset or a business unit; lending or investing money; joint development (use PARTNERS_WITH).",
        "irreflexive": True,
        "arguments": {
            "supplier": {
                "types": ["COMPANY"],
                "description": "Supplier",
                "required": True,
            },
            "recipient": {
                "types": ["COMPANY"],
                "description": "Recipient of the supply",
                "required": True,
            },
            "item": {
                "types": ["PRODUCT"],
                "description": "Product, material or service supplied, copied verbatim from the article. A technology, patent, license or other right being transferred is not an item",
                "required": True,
            },
        },
    },
    "COMPETES_WITH": {
        "description": "The two companies actually compete for the same product, market, customer or order (수주), as stated in the text — e.g. rival bidders, market-share rivalry. Comparing stock prices, margins or earnings is NOT competition.",
        "irreflexive": True,
        "symmetric": True,
        "arguments": {
            "company_a": {
                "types": ["COMPANY"],
                "description": "One competitor",
                "required": True,
            },
            "company_b": {
                "types": ["COMPANY"],
                "description": "The other competitor",
                "required": True,
            },
        },
    },
    "PARTNERS_WITH": {
        "description": "The two companies carry out a joint activity: a joint venture, an MOU, joint development, a consortium or a business alliance. A plain buyer–supplier deal is SUPPLIES_TO, not a partnership; appearing in the same article, or both joining a government council, is NOT a partnership.",
        "irreflexive": True,
        "symmetric": True,
        "arguments": {
            "company_a": {
                "types": ["COMPANY"],
                "description": "One partner",
                "required": True,
            },
            "company_b": {
                "types": ["COMPANY"],
                "description": "The other partner",
                "required": True,
            },
        },
    },
}

REGISTERED_PREDICATES: set[str] = set(PREDICATE_DICT.keys())
SYMMETRIC_PREDICATES: frozenset[str] = frozenset(
    p for p, e in PREDICATE_DICT.items() if e.get("symmetric")
)

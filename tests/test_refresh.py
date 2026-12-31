"""Price refresh and stale retirement against a temporary database.

Offers are stored through the real ingest path, then aged. Only the network is
stubbed: eBay product pages come from the PAGES table below. All data is invented.
"""

from __future__ import annotations

import datetime as dt
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_TMP = Path(tempfile.mkdtemp(prefix="buildhub_refresh_"))
os.environ["BUILDHUB_DB_URL"] = f"sqlite:///{(_TMP / 't.db').as_posix()}"
os.environ["BUILDHUB_MEDIA_DIR"] = str(_TMP / "media")
os.environ["TRANSLATE_PROVIDER"] = "none"

from sqlalchemy import delete, func, select  # noqa: E402

from buildhub.db.models import CanonicalProduct, Offer, PriceHistory, Site  # noqa: E402
from buildhub.db.session import init_db, session_scope  # noqa: E402
from buildhub.pipeline.ingest import (  # noqa: E402
    IngestContext,
    deactivate_stale,
    ingest_offer,
    refresh_prices,
)
from buildhub.scrapers.base import RawOffer  # noqa: E402
from buildhub.scrapers.ebay import EbayAdapter  # noqa: E402

FAILS: list[str] = []
PAGES: dict[str, str] = {}


def _fake_page(self, url, **kw):
    if url not in PAGES:
        raise RuntimeError("page not reachable (stub)")
    return PAGES[url]


EbayAdapter.fetch_html = _fake_page


def check(label, got, want):
    ok = got == want
    print(f"  {'ok  ' if ok else 'FAIL'}  {label}" + ("" if ok else f"  (got {got!r}, want {want!r})"))
    if not ok:
        FAILS.append(label)


def url_of(site: str, pid: str) -> str:
    return f"https://example.com/{site}/{pid}"


def priced_page(price: str) -> str:
    return (
        '<html><script type="application/ld+json">{"@type": "Product", "name": "x", '
        '"offers": {"price": "' + price + '", "priceCurrency": "USD"}}</script></html>'
    )


def store(site: str, pid: str, *, price: float, moq: int = 1, days_old: float = 1,
          **extra) -> None:
    """Ingest one offer, then make it look ``days_old`` days old."""
    with session_scope() as session:
        ctx = IngestContext(session)
        try:
            offer = ingest_offer(ctx, RawOffer(
                site_key=site, site_product_id=pid, url=url_of(site, pid),
                title=f"Invented part {site} {pid}", price_min=price, moq=moq, **extra,
            ), fetch_images=False)
        finally:
            ctx.close()
        offer.last_seen = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days_old)


def state(site: str, pid: str) -> dict:
    with session_scope() as session:
        offer = session.scalar(
            select(Offer).join(Site, Site.id == Offer.site_id)
            .where(Site.key == site, Offer.site_product_id == pid)
        )
        product = session.get(CanonicalProduct, offer.canonical_id)
        return {
            "price": offer.price_min, "usd": offer.price_usd, "moq": offer.moq,
            "last_seen": offer.last_seen, "active": offer.is_active,
            "product_active": product.is_active,
            "history": session.scalar(select(func.count(PriceHistory.id))
                                      .where(PriceHistory.offer_id == offer.id)),
        }


def reset() -> None:
    PAGES.clear()
    with session_scope() as session:
        session.execute(delete(PriceHistory))
        session.execute(delete(Offer))


def test_refresh_without_a_price_keeps_the_stored_offer():
    print("\na refresh that finds no price changes nothing")
    reset()
    store("ebay", "unreachable", price=12.5, moq=5)
    store("ebay", "nopriceonpage", price=8.0, moq=3)
    store("lcsc", "nodetail", price=0.42, moq=100)
    PAGES[url_of("ebay", "nopriceonpage")] = "<html><p>Please wait</p></html>"
    keys = [("ebay", "unreachable"), ("ebay", "nopriceonpage"), ("lcsc", "nodetail")]
    before = {k: state(*k) for k in keys}

    stats = refresh_prices(older_than_hours=6)

    for k in keys:
        check(f"{k[0]} {k[1]} unchanged", state(*k), before[k])
    check("none counted as updated", stats.updated, 0)


def test_refresh_with_a_price_updates_the_offer():
    print("\na refresh that finds a price stores it")
    reset()
    store("ebay", "good", price=12.5)
    before = state("ebay", "good")
    PAGES[url_of("ebay", "good")] = priced_page("1099.00")

    stats = refresh_prices(older_than_hours=6)

    after = state("ebay", "good")
    check("new price stored", (after["price"], after["usd"]), (1099.0, 1099.0))
    check("marked as seen", after["last_seen"] > before["last_seen"], True)
    check("price history grew", after["history"], before["history"] + 1)
    check("counted as updated", stats.updated, 1)


KEPT = dict(
    moq_unit="set", seller_name="Invented Parts Shop",
    seller_url="https://example.com/shop", seller_years=4, is_verified_supplier=True,
    brand="Inventor", model="INV-200X", mpn="INV-200X-B", gtin="00012345678905",
    rating=4.5, review_count=120, orders_count=900, lead_time_days=7,
    shipping_free=True, shipping_from="Testland",
)


def fields(pid: str, names) -> dict:
    with session_scope() as session:
        offer = session.scalar(select(Offer).where(Offer.site_product_id == pid))
        return {n: getattr(offer, n) for n in names}


def test_refresh_keeps_what_the_page_leaves_out():
    print("\na refresh with a price keeps the fields the page does not give")
    reset()
    names = [*KEPT, "moq", "supplier_id", "shipping_note_raw", "fees_note_raw"]
    store("ebay", "sparse", price=12.5, moq=10, shipping_note="Ships in a box",
          fees_note="Import fees extra", **KEPT)
    before = fields("sparse", names)
    PAGES[url_of("ebay", "sparse")] = priced_page("13.50")
    refresh_prices(older_than_hours=6)
    check("new price stored", state("ebay", "sparse")["price"], 13.5)
    after = fields("sparse", names)
    for n in names:
        check(f"{n} kept", after[n], before[n])
    check("landed cost uses the kept MOQ",
          fields("sparse", ["landed_cost_usd"])["landed_cost_usd"] >= 135.0, True)

    print("\nvalues the page does give replace the stored ones")
    reset()
    store("ebay", "full", price=12.5, moq=10, **KEPT)

    def page(self, offer):
        offer.price_min, offer.moq, offer.moq_unit = 9.0, 1, "piece"
        offer.seller_name, offer.rating, offer.brand = "Other Shop", 3.0, "Newbrand"
        offer.shipping_cost, offer.shipping_currency = 4.0, "USD"
        return offer

    original, EbayAdapter.fetch_detail = EbayAdapter.fetch_detail, page
    try:
        refresh_prices(older_than_hours=6)
    finally:
        EbayAdapter.fetch_detail = original
    want = dict(moq=1, moq_unit="piece", seller_name="Other Shop", rating=3.0,
                brand="Newbrand", shipping_free=False, shipping_cost_usd=4.0)
    check("page values win", fields("full", want), want)


def test_sites_that_cannot_be_refreshed_do_not_stop_the_others():
    print("\nsites without a product page to read are left out of the refresh")
    reset()
    store("custom", "imported", price=3.0, moq=2, days_old=9)
    store("ebay", "good", price=12.5)
    PAGES[url_of("ebay", "good")] = priced_page("13.50")
    before = state("custom", "imported")
    try:
        refresh_prices(older_than_hours=6)
        crashed = None
    except KeyError as e:
        crashed = str(e)[:60]
    check("custom catalog does not stop the job", crashed, None)
    check("ebay still refreshed", state("ebay", "good")["price"], 13.5)
    check("custom part unchanged", state("custom", "imported"), before)

    # Asking for the custom site by name is a no-op, not a crash.
    try:
        check("custom only", refresh_prices(["custom"], older_than_hours=6).seen, 0)
    except KeyError as e:
        check("custom only", str(e)[:60], 0)

    reset()
    store("lcsc", "nodetail", price=0.42, days_old=9)
    store("ebay", "good", price=12.5)
    PAGES[url_of("ebay", "good")] = priced_page("13.50")
    refresh_prices(older_than_hours=6, limit=1)
    check("older lcsc offer does not use up the limit", state("ebay", "good")["price"], 13.5)


def test_stale_retirement_spares_the_custom_catalog():
    print("\nimported parts are not retired for age")
    reset()
    store("custom", "imported", price=3.0, days_old=45)
    store("ebay", "gone", price=12.5, days_old=45)

    retired = deactivate_stale(days=30)

    custom, ebay = state("custom", "imported"), state("ebay", "gone")
    check("custom part stays active", (custom["active"], custom["product_active"]), (True, True))
    check("old ebay offer is retired", (ebay["active"], ebay["product_active"]), (False, False))
    check("only the ebay offer is counted", retired, 1)


def run() -> int:
    init_db()
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()

    print()
    print("=" * 62)
    if FAILS:
        print(f"{len(FAILS)} FAILURES")
        for f in FAILS:
            print("  - " + f)
        return 1
    print("price refresh OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(run())

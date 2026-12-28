"""
Pobieranie tabel odsetkowych ze strony https://www.obligacjeskarbowe.pl/

Strona została przebudowana (Next.js/MUI zamiast choices.js), więc dawne
selektory Playwrighta przestały istnieć. Nowy frontend pobiera dane
z publicznego JSON API tej samej strony i to z niego korzystamy:

  GET /api/modules/treasury-bond-table-filter-options?archive=false
      -> [{"id": "edo1236", "name": "EDO1236", "category": "edo",
           "tables": [{"id": 979, "label": "2026-12-01 -> 2027-12-01"}]}]
  GET /api/modules/treasury-bond-table-search?table_id=979
      -> {"issue_name": "EDO1236", "file_url": "/api/public/<uuid>.pdf", ...}
  GET /api/modules/interest-bond-table-category-choices
      -> [{"value": "edo", "label": "Obligacje 10-letnie EDO"}, ...]

Dzięki temu nie potrzebujemy przeglądarki ani Playwrighta – wystarczą
zwykłe zapytania HTTP (httpx).
"""
import logging
import re
from datetime import date
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import urljoin

import httpx

from .config import AppConfig
from .database import Database
from .parser import parse_interest_pdf

logger = logging.getLogger(__name__)

BASE_URL = "https://www.obligacjeskarbowe.pl"
FILTER_OPTIONS_URL = f"{BASE_URL}/api/modules/treasury-bond-table-filter-options"
CATEGORY_CHOICES_URL = f"{BASE_URL}/api/modules/interest-bond-table-category-choices"
TABLE_SEARCH_URL = f"{BASE_URL}/api/modules/treasury-bond-table-search"

HEADERS = {
    "User-Agent": "obligacje-api (+https://github.com/konjas/obligacje-api)",
    "Accept": "application/json, application/pdf;q=0.9, */*;q=0.8",
}


# ── Parsowanie tickera ───────────────────────────────────────────────────────

def parse_ticker_maturity(ticker: str) -> Optional[date]:
    """Format MMYY: EDO0336 → MM=03, YY=36 → marzec 2036"""
    if len(ticker) < 7:
        return None
    suffix = ticker[3:7]
    try:
        mm, yy = int(suffix[:2]), int(suffix[2:])
        if 1 <= mm <= 12 and 20 <= yy <= 99:
            return date(2000 + yy, mm, 1)
    except ValueError:
        pass
    logger.warning(f"Nie udało się rozpoznać daty wykupu tickera: {ticker}")
    return None


def is_matured(ticker: str) -> bool:
    maturity = parse_ticker_maturity(ticker)
    if maturity is None:
        return False
    return date.today() >= maturity


# ── Główne funkcje scrapera ──────────────────────────────────────────────────

def _make_client(config: AppConfig) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=config.scraper_timeout / 1000,
        follow_redirects=True,
        headers=HEADERS,
    )


async def scrape_all_tickers(config: AppConfig, db: Database):
    async with _make_client(config) as client:
        issuances = await _fetch_issuances(client, archive=False)
        product_labels = await _fetch_product_labels(client)
        archive_issuances: Optional[Dict[str, dict]] = None

        for ticker in config.tickers:
            if is_matured(ticker):
                logger.info(f"Ticker {ticker} wykupiony – pomijam")
                continue
            try:
                issuance = issuances.get(ticker)
                if issuance is None:
                    # Emisja mogła trafić do archiwum – sprawdź tam, zanim
                    # uznamy, że jej nie ma.
                    if archive_issuances is None:
                        archive_issuances = await _fetch_issuances(client, archive=True)
                    issuance = archive_issuances.get(ticker)
                if issuance is None:
                    logger.error(f"Nie znaleziono emisji {ticker} w API strony")
                    continue
                await scrape_ticker(
                    ticker, issuance, product_labels, client, db, Path(config.data_dir)
                )
            except Exception as e:
                logger.error(f"Błąd scrapowania {ticker}: {e}", exc_info=True)


async def scrape_one_ticker(config: AppConfig, db: Database, ticker: str):
    async with _make_client(config) as client:
        issuances = await _fetch_issuances(client, archive=False)
        issuance = issuances.get(ticker)
        if issuance is None:
            archive_issuances = await _fetch_issuances(client, archive=True)
            issuance = archive_issuances.get(ticker)
        if issuance is None:
            logger.error(f"Nie znaleziono emisji {ticker} w API strony")
            return
        product_labels = await _fetch_product_labels(client)
        await scrape_ticker(
            ticker, issuance, product_labels, client, db, Path(config.data_dir)
        )


async def scrape_ticker(
    ticker: str,
    issuance: dict,
    product_labels: Dict[str, str],
    client: httpx.AsyncClient,
    db: Database,
    data_dir: Path,
):
    logger.info(f"Scrapuję ticker: {ticker}")

    periods = _sorted_periods(issuance)
    if not periods:
        logger.warning(f"Brak dostępnych okresów dla {ticker}")
        return
    logger.info(f"Znaleziono {len(periods)} okres(ów) dla {ticker}")

    category = str(issuance.get("category") or ticker[:3]).lower()
    product_label = product_labels.get(category, category.upper())
    existing = set(db.get_existing_period_labels(ticker))
    maturity = parse_ticker_maturity(ticker)
    db.upsert_bond(ticker, product_label, str(maturity) if maturity else None)

    # Dla każdego nowego okresu: pobierz PDF i sparsuj.
    # Zatrzymujemy się przy pierwszym błędzie – wolimy mieć ciągłe dane
    # bez dziur niż kompletne dane z luką w środku.
    for period_idx, period in enumerate(periods, start=1):
        label = period["label"]
        if label in existing:
            logger.info(f"  Okres '{label}' już pobrany – pomijam")
            continue

        logger.info(f"  Pobieram okres {period_idx}/{len(periods)}: '{label}'")
        try:
            pdf_path = await _download_period_pdf(
                client, period, period_idx, ticker, data_dir
            )
        except Exception as e:
            logger.error(
                f"  Nie udało się pobrać PDF dla '{label}': {e} "
                "– przerywam dalsze pobieranie"
            )
            break

        parsed = parse_interest_pdf(str(pdf_path))
        if not parsed or not parsed.get("entries"):
            logger.error(f"  Nie udało się sparsować '{label}' – przerywam dalsze pobieranie")
            break
        if parsed.get("ticker") not in (None, ticker):
            logger.error(
                f"  PDF dla '{label}' dotyczy {parsed.get('ticker')}, nie {ticker} "
                "– przerywam dalsze pobieranie"
            )
            break

        db.save_period_with_entries(
            ticker=ticker,
            period_index=period_idx,
            period_label=label,
            period_start_date=parsed.get("sale_start") or parsed.get("period_start"),
            rate_pct=parsed.get("rate_pct"),
            pdf_path=str(pdf_path),
            entries=parsed["entries"],
        )
        logger.info(f"  Zapisano {len(parsed['entries'])} wpisów dla okresu '{label}'")


# ── API strony ───────────────────────────────────────────────────────────────

async def _fetch_issuances(
    client: httpx.AsyncClient, archive: bool
) -> Dict[str, dict]:
    """Zwraca {nazwa_emisji: emisja} z endpointu opcji filtra."""
    response = await client.get(
        FILTER_OPTIONS_URL, params={"archive": str(archive).lower()}
    )
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise ValueError(f"Nieoczekiwany format odpowiedzi {FILTER_OPTIONS_URL}")

    issuances = {}
    for item in data:
        if isinstance(item, dict) and item.get("name"):
            issuances[str(item["name"]).upper()] = item
    return issuances


async def _fetch_product_labels(client: httpx.AsyncClient) -> Dict[str, str]:
    """Zwraca {kategoria: etykieta produktu}; brak etykiet nie jest krytyczny."""
    try:
        response = await client.get(CATEGORY_CHOICES_URL)
        response.raise_for_status()
        data = response.json()
        return {
            str(item["value"]).lower(): str(item["label"])
            for item in data
            if isinstance(item, dict) and item.get("value") and item.get("label")
        }
    except Exception as e:
        logger.warning(f"Nie udało się pobrać etykiet produktów: {e}")
        return {}


def _sorted_periods(issuance: dict) -> List[dict]:
    """Okresy emisji posortowane chronologicznie po dacie początkowej etykiety."""
    tables = issuance.get("tables") or []
    periods = [
        table
        for table in tables
        if isinstance(table, dict) and table.get("id") is not None and table.get("label")
    ]

    def sort_key(table: dict):
        label = str(table["label"])
        try:
            return (date.fromisoformat(label[:10]), label)
        except ValueError:
            return (date.max, label)

    return sorted(periods, key=sort_key)


async def _download_period_pdf(
    client: httpx.AsyncClient,
    period: dict,
    period_idx: int,
    ticker: str,
    data_dir: Path,
) -> Path:
    pdf_dir = data_dir / "pdfs" / ticker
    pdf_dir.mkdir(parents=True, exist_ok=True)
    pdf_path = pdf_dir / f"period_{period_idx:02d}_{_safe_name(str(period['label']))}.pdf"

    if pdf_path.exists() and pdf_path.read_bytes()[:4] == b"%PDF":
        logger.debug(f"PDF już istnieje: {pdf_path}")
        return pdf_path

    # Endpoint wyszukiwania zwraca adres pliku PDF dla danego okresu.
    response = await client.get(TABLE_SEARCH_URL, params={"table_id": period["id"]})
    response.raise_for_status()
    info = response.json()
    if not isinstance(info, dict) or not info.get("file_url"):
        raise ValueError(f"Brak file_url dla table_id={period['id']}")
    if str(info.get("issue_name", "")).upper() != ticker:
        raise ValueError(
            f"table_id={period['id']} dotyczy {info.get('issue_name')}, nie {ticker}"
        )

    pdf_url = urljoin(BASE_URL, str(info["file_url"]))
    pdf_response = await client.get(pdf_url)
    pdf_response.raise_for_status()
    content = pdf_response.content
    if not content.startswith(b"%PDF"):
        raise ValueError(f"Pobrany plik z {pdf_url} nie jest PDF-em")

    # Zapis atomowy – przerwane pobieranie nie zostawia uszkodzonego pliku,
    # który przy kolejnym przebiegu udawałby kompletny PDF.
    tmp_path = pdf_path.with_suffix(".pdf.tmp")
    tmp_path.write_bytes(content)
    tmp_path.replace(pdf_path)
    logger.info(f"  Pobrano: {pdf_path.name}")
    return pdf_path


def _safe_name(text: str) -> str:
    return re.sub(r'[^\w\-]', '_', text)[:50]

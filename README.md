# obligacje-api

API do wyceny detalicznych obligacji skarbowych na podstawie tabel
odsetkowych ze strony [obligacjeskarbowe.pl](https://www.obligacjeskarbowe.pl/tabela-odsetkowa).

Scraper korzysta z publicznego JSON API tej strony
(`/api/modules/treasury-bond-table-filter-options` oraz
`/api/modules/treasury-bond-table-search`), pobiera PDF-y z tabelami
odsetkowymi, parsuje je i zapisuje do SQLite. Przeglądarka/Playwright
nie są potrzebne.

## Uruchomienie (docker compose)

```yaml
services:
  obligacje-api:
    build: obligacje-api
    container_name: obligacje-api
    restart: unless-stopped
    ports:
      - "8000:8000"
    volumes:
      # Trwałe dane: baza SQLite i pobrane PDF-y
      - ./obligacje-api/data:/data
      # Konfiguracja (edytuj config.yaml przed startem)
      - ./obligacje-api/config.yaml:/config/config.yaml:ro
    environment:
      - CONFIG_PATH=/config/config.yaml
      - PYTHONUNBUFFERED=1
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://localhost:8000/status"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 15s
```

Listę śledzonych tickerów i termin automatycznego odświeżania
ustawia się w `config.yaml`. Nowe okresy odsetkowe pobierane są
automatycznie raz w miesiącu (domyślnie 1. dnia miesiąca o 6:00 UTC);
już pobrane okresy są pomijane.

## Endpointy

- `GET /status` – stan bazy i śledzonych tickerów
- `GET /bonds` – lista obligacji z pobranymi okresami
- `GET /prices/{ticker}?purchase_date=YYYY-MM-DD` – dzienne wyceny
  (opcjonalnie `date_from` / `date_to`). Tabela odsetkowa zakłada zakup
  w pierwszym dniu sprzedaży serii (1. dzień miesiąca); dla późniejszej
  daty zakupu cała tabela jest przesuwana o różnicę dni. Pole
  `sale_start` (dawniej `period_start`) w `/bonds` to właśnie ten
  pierwszy dzień sprzedaży – taki sam dla każdego okresu odsetkowego.
- `POST /refresh` – ręczne odświeżenie wszystkich tickerów (w tle)
- `POST /refresh/{ticker}` – ręczne odświeżenie jednego tickera (w tle)

Przykład:

```bash
curl -X POST "http://localhost:8000/refresh/EDO1236"
curl "http://localhost:8000/status"
```

## Testy

```bash
python -m unittest discover -s tests -v
```

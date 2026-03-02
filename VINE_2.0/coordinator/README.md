# Vine Coordinator (mod) - Target ASIN + Pushover

## Cosa aggiunge
- Lista **Target ASIN** gestibile da UI (aggiungi/rimuovi).
- Stato ASIN: "uscito" (presente in `seen_items`) e date.
- **Pushover** inviato solo per gli ASIN in lista target.

## Configurazione
Apri la UI, vai su **Impostazioni** e inserisci:
- `pushover_app_token`
- `pushover_user_key`
- `pushover_emergency` (1=Emergency con suono siren e ripetizione)

## Avvio
```bash
docker compose up -d --build
```

## Note DB
La tabella `target_asins` viene creata automaticamente allo startup.
